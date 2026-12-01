package myce

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"
)

// Real helpers are ready, Started is authorized, then the final main exec gate
// receives an actual queue 409. Authorization is not payload execution proof.
func TestStartAuthorizationRefusalAfterStarted(t *testing.T) {
	q, clock := fixture(t)
	workerClock := &workerFakeClock{now: clock.Now()}
	s := nativeSpec(t)
	s.Priority, s.SubmissionKey = "production", "start-refusal"
	s.Run.Env["NATIVE_TEST_BLOCK"] = "0"
	deadline := clock.Now().Add(5 * time.Minute)
	s.StartBy = &deadline
	m := machine("worker", "fake", "host")
	m.HostMemoryMeasured, m.HostAvailableMemoryGB = true, 64
	submit(t, q, s)
	a := check(t, q, m, nil).Job
	handler := API{Queue: q, Token: "test"}.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		handler.ServeHTTP(rw, r)
		if r.URL.Path == "/api/workers/started" {
			if err := q.update(func() error { q.touchMachine(m.ID).Leaving = true; return nil }); err != nil {
				t.Error(err)
			}
		}
	}))
	defer server.Close()
	w := recoveryWorker(t)
	w.Clock, w.Machine, w.Client = workerClock, m, Client{URL: server.URL, Token: "test"}
	w.HostMemorySource = func(context.Context) (float64, error) { return 64, nil }
	w.nativeListenerProbe = func(string, int) error { return nil }
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.state.Session = m.Session
	p, err := startAfterFixtureInputs(t, w, store, *a)
	if err != nil || p == nil {
		t.Fatal("native start", err)
	}
	var r Result
	finished := false
	defer func() {
		if !finished {
			p.stop(workerClock.Now(), 0, true)
		}
	}()
	await(t, func() bool {
		select {
		case f := <-p.done:
			finished = true
			if f.err != nil {
				t.Fatal(f.err)
			}
			r = f.result
			return true
		default:
		}
		// Leave the clock frozen through authorization. Once cleanup records
		// its deadline, expire that grace without waiting on wall time.
		p.mu.Lock()
		grace := waitTimestamp(p.stopAt)
		p.mu.Unlock()
		if grace != nil {
			if remaining := grace.Sub(workerClock.Now()); remaining > 0 {
				workerClock.Advance(remaining)
			}
		}
		return false
	})
	c := r.ExecutionCause
	if c == nil || c.Operation != "start_authorization" || c.Class != "admission_changed" || c.Predicate != "launch_authorization" || r.Success || !r.Interrupted {
		t.Fatalf("wrong refusal: %+v", r)
	}
	if e := r.ExecutionEvidence; e == nil || e.Attempt != a.Attempt || e.Main != executionNotStarted || e.Sidecars != executionMayHaveRun {
		t.Fatalf("wrong boundaries: %+v", e)
	}
	if job(t, q, a.ID).StartedAt == nil {
		t.Fatal("Started authorization race not exercised")
	}
	if _, err := os.Stat(filepath.Join(p.job.Spec.Run.Workdir, "main.json")); !os.IsNotExist(err) {
		t.Fatal("refused main executed", err)
	}
	if _, err := os.Stat(filepath.Join(p.job.Spec.Run.Workdir, "side.json")); err != nil {
		t.Fatal("helper did not execute", err)
	}
	nativeNoSurvivors(t, &nativeTestRun{p: p, dir: p.job.Spec.Run.Workdir})
	clock.Advance(time.Second)
	r.ReleasePending = true // Delay the final exact release acknowledgement.
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	got := job(t, q, a.ID)
	// #1299: the refused span (assignment to refusal) is returned to the
	// caller's cutoff; the remainder at assignment applies from the requeue.
	if got.State != "queued" || got.Losses != 0 || got.InfrastructureRetries != 0 || !got.Spec.StartBy.Equal(deadline.Add(clock.Now().Sub(*a.AssignedAt))) {
		t.Fatalf("refusal charged or caller cutoff not restored: %+v", got)
	}
	if err := q.update(func() error { q.touchMachine(m.ID).Leaving = false; return nil }); err != nil {
		t.Fatal(err)
	}
	if next := check(t, q, m, nil).Job; next != nil {
		t.Fatal("unreleased helper custody reused", next)
	}
	release := r
	release.ReleaseOnly, release.ReleasePending = true, false
	stale := release
	stale.Attempt++
	_ = q.Complete(stale) // An idempotent stale acknowledgement grants no release.
	if next := check(t, q, m, nil).Job; next != nil {
		t.Fatal("wrong attempt release cleared custody", next)
	}
	if err := q.Complete(release); err != nil {
		t.Fatal(err)
	}
	next := check(t, q, m, nil).Job
	if next == nil || next.ID != a.ID || next.Attempt != a.Attempt+1 || next.Spec.SubmissionKey != s.SubmissionKey {
		t.Fatal("logical retry lost", next)
	}
}

// Positive proof must belong to this exact attempt. Unknown execution and real
// failures retain normal accounting even when a start refusal was also recorded.
func TestStartAuthorizationRefusalAccountingGuards(t *testing.T) {
	for _, name := range []string{"unknown", "may-have-run", "missing", "wrong-attempt", "timeout", "payload-failure", "no-refusal"} {
		t.Run(name, func(t *testing.T) {
			q, _ := fixture(t)
			m := machine("worker", "fake")
			submit(t, q, spec("production"))
			a := check(t, q, m, nil).Job
			if err := q.Started(result(a, false)); err != nil {
				t.Fatal(err)
			}
			if name != "no-refusal" {
				if err := q.update(func() error { q.touchMachine(m.ID).Leaving = true; return nil }); err != nil {
					t.Fatal(err)
				}
				if err := q.AuthorizeLaunch(HostLaunch{Machine: a.Machine, Session: a.Session, Kind: "batch", Key: a.ID, Attempt: strconv.Itoa(a.Attempt)}); !errors.Is(err, ErrStale) {
					t.Fatal("missing queue refusal", err)
				}
			}
			r := result(a, false)
			r.Interrupted = true
			r.ExecutionCause = &RuntimeCause{Operation: "start_authorization", Class: "admission_changed", Predicate: "launch_authorization"}
			r.ExecutionEvidence = unstartedExecution(a.Attempt)
			switch name {
			case "unknown":
				r.ExecutionEvidence.Main = executionUnknown
			case "may-have-run":
				r.ExecutionEvidence.Main = executionMayHaveRun
			case "missing":
				r.ExecutionEvidence = nil
			case "wrong-attempt":
				r.ExecutionEvidence.Attempt++
			case "timeout":
				r.ExecutionCause.Class = "timeout"
			case "payload-failure":
				r.ExecutionEvidence.Main = executionMayHaveRun
				r.Interrupted = false
				r.ExecutionCause = &RuntimeCause{Operation: "command", Class: "stage_failed"}
			}
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			got := job(t, q, a.ID)
			if name == "payload-failure" {
				if got.State != "failed" {
					t.Fatalf("payload failure forgiven: %+v", got)
				}
			} else if got.Losses != 1 || got.InfrastructureRetries != 1 {
				t.Fatalf("real/unknown execution forgiven: %+v", got)
			}
		})
	}
}

func TestStartedEndpointRecordsAdmissionRefusal(t *testing.T) {
	q, clock := fixture(t)
	m := machine("worker", "fake")
	submit(t, q, spec("production"))
	a := check(t, q, m, nil).Job
	if err := q.update(func() error { q.touchMachine(m.ID).Leaving = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := q.Started(result(a, false)); !errors.Is(err, ErrStale) {
		t.Fatal("missing Started refusal", err)
	}
	q = reopenQueue(t, q, clock)
	if reason := recordedStartRefusal(q.s.Jobs[a.ID]); reason != "host_launch" {
		t.Fatal("Started refusal not durable", reason)
	}
	if err := q.update(func() error { q.touchMachine(m.ID).Leaving = false; return nil }); err != nil {
		t.Fatal(err)
	}
	r := result(a, false)
	r.Interrupted = true
	r.ExecutionCause = &RuntimeCause{Operation: "start_handoff", Class: "admission_changed"}
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	got := job(t, q, a.ID)
	if got.Losses != 0 || got.InfrastructureRetries != 0 || got.State != "queued" {
		t.Fatalf("cleared Started refusal charged: %+v", got)
	}
}

// Relative recovery windows follow current startup policy; only an absolute
// caller cutoff must remain fixed after a never-executed main is requeued.
func TestStartAuthorizationRefusalRestoresRelativeWindow(t *testing.T) {
	q, clock := fixture(t)
	m := machine("worker", "fake")
	s := spec("production")
	s.StartWindow = "600s"
	submit(t, q, s)
	a := check(t, q, m, nil).Job
	if err := q.Started(result(a, false)); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	if err := q.update(func() error { q.touchMachine(m.ID).Leaving = true; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := q.AuthorizeLaunch(HostLaunch{Machine: a.Machine, Session: a.Session, Kind: "batch", Key: a.ID, Attempt: strconv.Itoa(a.Attempt)}); !errors.Is(err, ErrStale) {
		t.Fatal("missing refusal", err)
	}
	r := result(a, false)
	r.Interrupted = true
	r.ExecutionCause = &RuntimeCause{Operation: "start_authorization", Class: "admission_changed", Predicate: "launch_authorization"}
	r.ExecutionEvidence = unstartedExecution(a.Attempt)
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	got := job(t, q, a.ID)
	if got.State != "queued" || got.Losses != 0 || got.InfrastructureRetries != 0 || got.Spec.StartBy.Sub(clock.Now()) != 600*time.Second {
		t.Fatalf("relative recovery budget lost: state=%s losses=%d retries=%d cutoff=%v", got.State, got.Losses, got.InfrastructureRetries, got.Spec.StartBy)
	}
}

// #1842: a dial refusal during a 17s queue restart never authorized execution.
// Exact no-execution evidence permits retry without spending a loss budget;
// uncertainty or any work that may have run must keep normal accounting.
func TestStartControlUnreachableAccounting(t *testing.T) {
	for _, name := range []string{"prelaunch", "started-reply", "main", "sidecars", "environment", "unknown", "missing", "wrong-attempt", "timeout", "other-operation", "absolute-expired", "outside-grace"} {
		t.Run(name, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("worker", "fake")
			s := spec("production")
			s.Resumable = false
			s.StartWindow = "10m"
			cutoff := clock.Now().Add(10 * time.Second)
			if name == "absolute-expired" {
				s.StartBy = &cutoff
			}
			submit(t, q, s)
			a := check(t, q, m, nil).Job
			if name == "started-reply" {
				if err := q.Started(result(a, false)); err != nil {
					t.Fatal(err)
				}
			}
			calls := 0
			w := Worker{Clock: clock, Machine: m, Client: Client{URL: "http://queue.invalid", Token: "test", Pause: func(context.Context, time.Duration) error { clock.Advance(RestartGrace); return nil }, HTTP: &http.Client{Transport: clientTestTransport(func(*http.Request) (*http.Response, error) {
				calls++
				return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
			})}}}
			err := w.authorizeLaunch(HostLaunch{Machine: a.Machine, Session: a.Session, Kind: "batch", Key: a.ID, Attempt: strconv.Itoa(a.Attempt)})
			if name == "started-reply" {
				err = w.authorizeStart(*a, a.Session)
			}
			if err == nil || !errors.Is(err, errWorkerControlUnreachable) {
				t.Fatal("outage authorized launch", err)
			}
			wantCalls := 1
			if name == "started-reply" {
				wantCalls = 2
			}
			if calls != wantCalls {
				t.Fatal("unexpected authorization retries", calls)
			}
			r := result(a, false)
			r.Interrupted, r.ExecutionEvidence = true, unstartedExecution(a.Attempt)
			r.ExecutionCause = runtimeDiagnostic(runtimeErrorFor("command", err))
			wantLoss := 1
			switch name {
			case "prelaunch", "started-reply", "absolute-expired":
				wantLoss = 0
			case "main":
				r.ExecutionEvidence.Main = executionMayHaveRun
			case "sidecars":
				r.ExecutionEvidence.Sidecars = executionMayHaveRun
			case "environment":
				r.ExecutionEvidence.EnvironmentPreparation = executionMayHaveRun
			case "unknown":
				r.ExecutionEvidence.Main = executionUnknown
			case "missing":
				r.ExecutionEvidence = nil
			case "wrong-attempt":
				r.ExecutionEvidence.Attempt++
			case "timeout":
				r.ExecutionCause.Class = "timeout"
			case "other-operation":
				r.ExecutionCause.Operation = "launch"
			}
			clock.Advance(17 * time.Second)
			q = reopenQueue(t, q, clock)
			if recordedStartRefusal(q.s.Jobs[a.ID]) != "" {
				t.Fatal("outage invented an admission refusal")
			}
			if name == "outside-grace" {
				clock.Advance(RestartGrace)
			}
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			got := job(t, q, a.ID)
			if got.Losses != wantLoss || got.InfrastructureRetries != wantLoss || got.Copies[0].LossCharged != (wantLoss != 0) || !got.Copies[0].ReleaseConfirmed {
				t.Fatalf("wrong outage accounting: state=%s losses=%d retries=%d copy=%+v", got.State, got.Losses, got.InfrastructureRetries, got.Copies[0])
			}
			if name == "absolute-expired" {
				if got.State != "failed" || !got.Spec.StartBy.Equal(cutoff) {
					t.Fatalf("absolute cutoff changed: %+v", got)
				}
				return
			}
			if got.State != "queued" {
				t.Fatal("outage did not requeue", got.State)
			}
			next := check(t, q, m, nil).Job
			if next == nil || next.ID != a.ID || next.Attempt != a.Attempt+1 {
				t.Fatal("same logical job not reassigned", next)
			}
			if err := q.Complete(r); !errors.Is(err, ErrStale) {
				t.Fatal("old attempt accepted", err)
			}
		})
	}
}

// The same flaky host may retry during restart recovery, but the existing
// restart window ends that exemption; ordinary infrastructure limits then bind.
func TestStartControlUnreachableRecoveryIsBounded(t *testing.T) {
	q, clock := fixture(t)
	m := machine("worker", "fake")
	s := spec("production")
	s.Resumable = false
	s.StartWindow = "10m"
	submit(t, q, s)
	a := check(t, q, m, nil).Job
	clock.Advance(17 * time.Second)
	q = reopenQueue(t, q, clock)
	recovered := clock.Now()
	for i := 0; i < 6; i++ {
		r := result(a, false)
		r.Interrupted = true
		r.ExecutionCause = &RuntimeCause{Operation: "start_authorization", Class: "control_unreachable", Predicate: "launch_authorization"}
		r.ExecutionEvidence = unstartedExecution(a.Attempt)
		if err := q.Complete(r); err != nil {
			t.Fatal(err)
		}
		got := job(t, q, a.ID)
		if i < 3 {
			if got.Losses != 0 || got.InfrastructureRetries != 0 || got.State != "queued" {
				t.Fatalf("restart gap charged: %+v", got)
			}
		} else if got.Losses != i-2 {
			t.Fatalf("persistent outage forgiven: losses=%d iteration=%d", got.Losses, i)
		}
		if i == 5 {
			if got.State != "failed" || got.InfrastructureRetries != q.productionInfrastructureRetries {
				t.Fatalf("flaky host loop did not terminate: %+v", got)
			}
			return
		}
		clock.Advance(RestartGrace / 3)
		a = check(t, q, m, nil).Job
		if a == nil {
			t.Fatal("missing reassignment", i, clock.Now().Sub(recovered))
		}
	}
}
