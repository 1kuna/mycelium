package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"
)

// #225: exercise the production worker's complete gate/exec receipt path
// against the HTTP Started handler delayed behind the real queue mutex.
// #1011: a final local capacity check can refuse after queue Started commits,
// while the native supervisor still holds main behind its exec gate.
func TestWorkerStartHandoffCapacity(t *testing.T) {
	const requiredGB, refusedAvailableGB = 85.2073, 67.6324
	q, clock := fixture(t)
	m := machine("worker", "fake")
	m.CapabilityProfile.SystemMemoryBytes = 128 << 30
	m.HostMemoryMeasured, m.HostAvailableMemoryGB = true, 96
	s := spec("production")
	s.Needs.HostMemoryGB, s.Needs.MinHostMemoryGB = requiredGB, requiredGB
	s.Run.Command = []string{"sh", "-c", `printf x > "$MARKER"`}
	s.Run.Env = map[string]string{"MARKER": "{work}/main-ran"}
	submit(t, q, s)
	a := check(t, q, m, nil).Job
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	w := recoveryWorker(t)
	w.Clock, w.Machine, w.Client = clock, m, Client{URL: server.URL, Token: "test"}
	w.HostMemorySource = func(context.Context) (float64, error) { return 96, nil }
	w.batchAdmission = func(context.Context, HostLaunch) error {
		if job(t, q, a.ID).StartedAt != nil {
			return checkMemoryPool(requiredGB, refusedAvailableGB, 0, 0, true)
		}
		return nil
	}
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.state.Session = a.Session
	p, err := startAfterFixtureInputs(t, w, store, *a)
	if err != nil || p == nil {
		t.Fatalf("missing gated supervisor: %v", err)
	}
	var r Result
	select {
	case f := <-p.done:
		if f.err != nil {
			t.Fatal(f.err)
		}
		r = f.result
	case <-time.After(testWaitTimeout):
		p.stop(clock.Now(), 0, true)
		t.Fatal("refused supervisor did not finish")
	}
	if job(t, q, a.ID).StartedAt == nil || r.ExecutionEvidence == nil || r.ExecutionEvidence.Main != executionNotStarted {
		t.Fatalf("did not exercise authorized but unexecuted main: %+v", r)
	}
	if _, err := os.Stat(filepath.Join(p.job.Spec.Run.Workdir, "main-ran")); !os.IsNotExist(err) {
		t.Fatal("refused main executed", err)
	}
	if !launchCapacityRefusal(r) || r.ExecutionCause.Class != "resource_limit" || r.ExecutionCause.Admission == nil || r.ExecutionCause.Admission.Subcheck != memoryWaitReason || r.ExecutionCause.PrelaunchRefused {
		t.Fatalf("late refusal lost type or supervisor custody: %+v", r.ExecutionCause)
	}
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Second)
	got := job(t, q, a.ID)
	if got.State != "queued" || got.Losses != 0 || got.InfrastructureRetries != 0 || got.Copies[0].LossCharged {
		t.Fatalf("capacity refusal charged: %+v", got)
	}
	m.HostAvailableMemoryGB = refusedAvailableGB
	if next := check(t, q, m, nil).Job; next != nil {
		t.Fatal("unchanged capacity reoffered", next)
	}
	m.HostAvailableMemoryGB++
	if next := check(t, q, m, nil).Job; next != nil {
		t.Fatal("insufficient recovery reoffered", next)
	}
	m.HostAvailableMemoryGB += requiredGB - refusedAvailableGB
	if next := check(t, q, m, nil).Job; next == nil || next.ID != a.ID || next.Attempt != 2 {
		t.Fatal("sufficient recovery did not retry same logical job", next)
	}
}

func TestWorkerStartHandoffQueueWait(t *testing.T) {
	for _, state := range []string{"current", "cancelled", "lost-reply", "cancel-after-commit", "outage-after-commit", "queue-restart"} {
		// "current" replays the incident on wall time over real HTTP: the
		// exec-receipt pipe deadline re-armed after Started is OS-poller time,
		// which synctest cannot advance. The other states run the same handler,
		// queue mutex and exec path in a synctest bubble over an in-memory
		// transport, so their 3.3s hold is virtual.
		virtual := state != "current"
		run := func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("one", "fake")
			s := spec("production")
			s.Resumable = false
			if state == "queue-restart" {
				s.StartWindow = "5m"
			}
			s.Run.Command = []string{"sh", "-c", `printf x >> "$MARKER"`}
			s.Run.Env = map[string]string{"MARKER": "{work}/executions"}
			submit(t, q, s)
			a := check(t, q, m, nil).Job
			handler := (API{Queue: q, Token: "test"}).Handler()
			var calls atomic.Int32
			server := http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/workers/started" && calls.Add(1) == 1 && (state == "current" || state == "cancelled") {
					q.mu.Lock()
					select {
					case <-time.After(3300 * time.Millisecond):
						clock.Advance(3300 * time.Millisecond)
					case <-r.Context().Done():
					}
					q.mu.Unlock()
					if state == "cancelled" {
						if err := q.Cancel(a.ID); err != nil {
							t.Error(err)
						}
					}
				}
				handler.ServeHTTP(rw, r)
			})
			w := Worker{control: &processControl{clock: clock}, StateDir: newTestStateRoot(t), Machine: m, Clock: clock, Client: Client{URL: "http://queue.invalid", Token: "test", HTTP: &http.Client{Transport: handlerTestTransport(server)}}}
			w.compactNativeLaunch = true
			w.HostMemorySource = func(context.Context) (float64, error) { return 64, nil }
			w.MemorySource = func(context.Context) (float64, error) { return 8, nil }
			if !virtual {
				live := httptest.NewServer(server)
				defer live.Close()
				w.Client = Client{URL: live.URL, Token: "test"}
			}
			if state == "lost-reply" || state == "cancel-after-commit" || state == "outage-after-commit" {
				var dropped atomic.Bool
				w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
					if state == "outage-after-commit" && r.URL.Path == "/api/workers/started" && dropped.Load() {
						return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
					}
					response, err := handlerTestTransport(server).RoundTrip(r)
					if err == nil && r.URL.Path == "/api/workers/started" && !dropped.Swap(true) {
						if state == "lost-reply" {
							// A replayable acknowledgement must not admit another native
							// process for this attempt while the first still owns custody.
							replacement := NativeCustodyReport{Execution: Execution{ID: a.ID, Attempt: a.Attempt}, Machine: a.Machine, Session: a.Session, ProcessID: "duplicate-process", CustodyID: "duplicate-group", Phase: "reserved"}
							if err := q.NativeCustody(replacement); !errors.Is(err, ErrStale) {
								t.Error("durable Started admitted duplicate process", err)
							}
						}
						if state == "cancel-after-commit" {
							if err := q.Cancel(a.ID); err != nil {
								t.Error(err)
							}
							// Ordinary check-ins continue to identify this same attempt while
							// the positive Started reply is held. Control cancels before p.mu.
							if _, err := q.Checkin(Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{{Execution: Execution{ID: a.ID, Attempt: a.Attempt}, Session: a.Session}}}); err != nil {
								t.Error(err)
							}
							w.control.mu.Lock()
							proc := w.control.processes[jobKey(*a)]
							w.control.mu.Unlock()
							if proc == nil {
								t.Fatal("missing exact gated execution")
							}
							proc.stopDirective(clock.Now(), 0, true, true)
							return response, nil
						}
						io.Copy(io.Discard, response.Body)
						response.Body.Close()
						return nil, io.ErrUnexpectedEOF
					}
					return response, err
				})}
				w.Client.Pause = func(context.Context, time.Duration) error {
					if state == "outage-after-commit" && dropped.Load() {
						clock.Advance(RestartGrace)
					}
					return nil
				}
			}
			if state == "queue-restart" {
				var dialFailed bool
				w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
					if r.URL.Path == "/api/workers/started" && !dialFailed {
						dialFailed = true
						return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
					}
					return handlerTestTransport(server).RoundTrip(r)
				})}
				w.Client.Pause = func(context.Context, time.Duration) error {
					if calls.Load() == 0 {
						clock.Advance(RestartGrace - time.Second)
						q = reopenQueue(t, q, clock)
						handler = (API{Queue: q, Token: "test"}).Handler()
						return nil
					}
					if got := job(t, q, a.ID); got.StartedAt != nil || got.State != "running" {
						t.Fatalf("handoff was settled before worker reconciliation: state=%s started=%v", got.State, got.StartedAt)
					}
					report := AttemptReport{Execution: Execution{ID: a.ID, Attempt: a.Attempt}, Session: a.Session}
					reply, err := q.Checkin(Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{report}})
					if err != nil || len(reply.Attempts) != 1 || reply.Attempts[0].Stop || reply.Attempts[0].Attempt != a.Attempt {
						t.Fatalf("restarted queue did not recognize gated custody: %+v %v", reply.Attempts, err)
					}
					return nil
				}
			}
			store, err := w.openStore()
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			store.state.Session = a.Session
			p, err := startAfterFixtureInputs(t, w, store, *a)
			if err != nil || p == nil {
				t.Fatalf("delayed %s start: process=%v err=%v", state, p, err)
			}
			select {
			case f := <-p.done:
				if f.result.Success != (state == "current" || state == "lost-reply" || state == "queue-restart") {
					t.Fatalf("delayed %s execution: %+v", state, f.result)
				}
				if state == "cancel-after-commit" {
					if err := q.Complete(f.result); err != nil {
						t.Fatal(err)
					}
				}
				if state == "outage-after-commit" {
					if f.result.ExecutionCause == nil || f.result.ExecutionCause.Class != "control_unreachable" || f.result.ReleasePending {
						t.Fatalf("outage lost typed cause or exact cleanup: %+v", f.result)
					}
					// Local empty-group proof is not a queue release. Retain
					// the committed attempt until its exact result reconciles.
					before := job(t, q, a.ID)
					if before.ReleaseConfirmed || before.StartedAt == nil || before.Copies[0].ReleaseConfirmed {
						t.Fatal("outage invented queue release", before)
					}
					if err := q.Complete(f.result); err != nil {
						t.Fatal(err)
					}
					if !job(t, q, a.ID).Copies[0].ReleaseConfirmed {
						t.Fatal("outage did not release exact custody")
					}
					if got := job(t, q, a.ID); got.Losses != 1 || got.InfrastructureRetries != 1 {
						t.Fatal("outage outside queue restart grace bypassed accounting", got)
					}
				}
			case <-time.After(testWaitTimeout):
				p.stop(clock.Now(), 0, true)
				t.Fatal("delayed start did not finish")
			}
			got := job(t, q, a.ID)
			wantCalls := int32(1)
			if state == "lost-reply" || state == "queue-restart" {
				wantCalls = 2
			}
			if calls.Load() != wantCalls || got.Starts != 1 || state != "outage-after-commit" && (got.Attempt != a.Attempt || got.Session != a.Session || got.Losses != 0 || got.InfrastructureRetries != 0 || (got.StartedAt != nil) != (state != "cancelled")) {
				t.Fatalf("handoff duplicated or escaped its fence: calls=%d job=%+v", calls.Load(), got)
			}
			data, err := os.ReadFile(filepath.Join(p.job.Spec.Run.Workdir, "executions"))
			if (state == "current" || state == "lost-reply" || state == "queue-restart") && (err != nil || string(data) != "x") || (state == "cancelled" || state == "cancel-after-commit" || state == "outage-after-commit") && !os.IsNotExist(err) {
				t.Fatalf("wrong payload execution count: state=%s marker=%q err=%v", state, data, err)
			}
			// An old session cannot obtain an additional positive hand-off.
			if err := w.authorizeStart(*a, a.Session+"-old"); err == nil {
				t.Fatal("stale session authorized")
			}
		}
		t.Run(state, func(t *testing.T) {
			if virtual {
				synctest.Test(t, run)
			} else {
				run(t)
			}
		})
	}
}

// Synthetic time proves all handshake paths admit a new 37s control
// wait without retrying. The test above also exercises real HTTP and exec I/O.
func TestWorkerStartControlQueueWaitClock(t *testing.T) {
	for _, boundary := range []string{"launch", "started", "native-custody"} {
		t.Run(boundary, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				calls := 0
				w := Worker{Client: Client{URL: "http://queue.invalid", HTTP: &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
					calls++
					if r.URL.Path != "/api/workers/"+boundary {
						t.Fatalf("wrong boundary: %s", r.URL.Path)
					}
					select {
					case <-time.After(37 * time.Second):
						rw := httptest.NewRecorder()
						fmt.Fprintf(rw, `{"ok":true,"start_gate":%q}`, startGateProtocol)
						return rw.Result(), nil
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
				})}}}
				start := time.Now()
				var err error
				if boundary == "launch" {
					err = w.authorizeLaunch(HostLaunch{})
				} else if boundary == "started" {
					err = w.authorizeStart(Job{}, "session")
				} else {
					err = w.reportNativeCustody(Job{}, "session", "execution", "custody", "reserved")
				}
				if err != nil || calls != 1 || time.Since(start) != 37*time.Second {
					t.Fatalf("queue wait rejected or retried: calls=%d elapsed=%v err=%v", calls, time.Since(start), err)
				}
			})
		})
	}
}

// #1028 replaces the old ten-second automatic refusal with owner cancellation.
func TestWorkerStartHandoffOwnerCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		calls := 0
		w := Worker{launchCtx: ctx, Client: Client{URL: "http://queue.invalid", HTTP: &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			<-r.Context().Done()
			return nil, r.Context().Err()
		})}}}
		start := time.Now()
		go func() { <-time.After(45 * time.Second); cancel() }()
		err := w.authorizeStart(Job{}, "session")
		if !errors.Is(err, context.Canceled) || !errors.Is(err, errWorkerStartHandoff) || calls != 1 || time.Since(start) != 45*time.Second {
			t.Fatalf("owner cancellation lost: calls=%d elapsed=%v err=%v", calls, time.Since(start), err)
		}
	})
}

// Fake-clock API replay: completed request RTT, rather than report cadence,
// paces a lost reply. Each phase remains the same attempt and custody identity.
func TestWorkerControlHandshakeReconciliation(t *testing.T) {
	for _, class := range []string{"experiment", "deadline", "production"} {
		t.Run(class, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("worker", "fake")
			spec := spec(class)
			spec.WallTime = "10m"
			if class == "production" {
				by := clock.Now().Add(5 * time.Minute)
				spec.StartBy = &by
			}
			submit(t, q, spec)
			j := check(t, q, m, nil).Job
			handler := (API{Queue: q, Token: "test"}).Handler()
			counts := map[string]int{}
			bodies := map[string][]byte{}
			var pauses []time.Duration
			heartbeat := func() {
				_, err := q.Checkin(Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, Attempts: []AttemptReport{{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session}}})
				if err != nil {
					t.Fatal(err)
				}
			}
			w := Worker{Clock: clock, Interval: time.Second, Machine: m, controlLatency: &workerControlLatency{}, Client: Client{URL: "http://queue.invalid", Token: "test", Jitter: func() float64 { return 0 }}}
			w.Client.Pause = func(ctx context.Context, d time.Duration) error {
				pauses = append(pauses, d)
				clock.Advance(d)
				heartbeat()
				return ctx.Err()
			}
			w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Fatal(err)
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				key := r.URL.Path
				if key == "/api/workers/native-custody" {
					var report NativeCustodyReport
					json.Unmarshal(body, &report)
					key += "/" + report.Phase
				}
				if prior, ok := bodies[key]; ok && !bytes.Equal(prior, body) {
					t.Fatal("replay changed identity", key)
				}
				bodies[key] = body
				counts[key]++
				clock.Advance(11 * time.Second)
				heartbeat()
				rw := httptest.NewRecorder()
				handler.ServeHTTP(rw, r)
				if rw.Code != 200 {
					t.Fatalf("%s refused: %d %s", key, rw.Code, rw.Body.String())
				}
				if key != "/api/workers/launch" && counts[key] == 1 {
					if key == "/api/workers/started" {
						return nil, context.DeadlineExceeded
					}
					return nil, io.ErrUnexpectedEOF
				}
				return rw.Result(), nil
			})}
			launch := HostLaunch{Machine: m.ID, Session: j.Session, Kind: "batch", Key: j.ID, Attempt: fmt.Sprint(j.Attempt)}
			if err := w.authorizeLaunch(launch); err != nil {
				t.Fatal(err)
			}
			for _, phase := range []string{"reserved", "started"} {
				if err := w.reportNativeCustody(*j, j.Session, "execution", "custody", phase); err != nil {
					t.Fatal(err)
				}
			}
			dir := t.TempDir()
			if err := w.authorizeStart(*j, j.Session, dir); err != nil {
				t.Fatal(err)
			}
			before := job(t, q, j.ID)
			receipt, err := readWorkerWallTime(dir, *j)
			if err != nil || receipt == nil {
				t.Fatal(receipt, err)
			}
			// Retry wait is not request RTT and must not be subtracted twice.
			if !receipt.ExpiresAt.Equal(before.StartedAt.Add(10*time.Minute - 11*time.Second)) {
				t.Fatal("retry pacing consumed the original wall-time budget twice", receipt)
			}
			// Replay beyond original start-by must retain the committed start and budget.
			if class == "production" {
				clock.Advance(j.Spec.StartBy.Sub(clock.Now()) + time.Second)
				heartbeat()
			}
			if err := w.authorizeStart(*j, j.Session, dir); err != nil {
				t.Fatal(err)
			}
			after, err := readWorkerWallTime(dir, *j)
			if err != nil || !after.ExpiresAt.Equal(receipt.ExpiresAt) {
				t.Fatal("replay extended wall time", after, err)
			}
			if err := w.reportNativeCustody(*j, j.Session, "execution", "custody", "released"); err != nil {
				t.Fatal(err)
			}
			got := job(t, q, j.ID)
			ledger := map[string]int{}
			for _, e := range got.LedgerEntries {
				ledger[e.Kind]++
			}
			if got.Starts != 1 || got.Losses != 0 || got.InfrastructureRetries != 0 || len(got.AttemptHistory) != 0 || !got.StartedAt.Equal(*before.StartedAt) || ledger["started"] != 1 || ledger["custody_reserved"] != 1 || ledger["custody_started"] != 1 || ledger["custody_released"] != 1 {
				t.Fatalf("reconciliation changed execution: counts=%v ledger=%v job=%+v", counts, ledger, got)
			}
			if len(pauses) != 4 {
				t.Fatal("wrong retries", pauses)
			}
			for _, d := range pauses {
				if d < 11*time.Second {
					t.Fatal("retry ignored observed RTT", pauses)
				}
			}
		})
	}
}

func TestWorkerHandshakeRefusalAfterLostStarted(t *testing.T) {
	for _, fence := range []string{"cancel", "session", "attempt", "worker-lost"} {
		t.Run(fence, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("worker", "fake")
			s := spec("production")
			s.WallTime = "1m"
			if fence == "worker-lost" {
				s.WallTime = "10m"
			}
			submit(t, q, s)
			j := check(t, q, m, nil).Job
			calls := 0
			handler := (API{Queue: q, Token: "test"}).Handler()
			w := Worker{Machine: m, Clock: clock, Client: Client{URL: "http://queue.invalid", Token: "test"}}
			w.Client.Pause = func(context.Context, time.Duration) error {
				switch fence {
				case "cancel":
					if err := q.Cancel(j.ID); err != nil {
						t.Fatal(err)
					}
				case "session":
					replacement := m
					replacement.Session = "new-session"
					if _, err := q.Checkin(Checkin{Machine: replacement, Fresh: true, PreviousSession: m.Session}); err != nil {
						t.Fatal(err)
					}
				case "attempt":
					r := result(j, false)
					r.Interrupted = true
					if err := q.Complete(r); err != nil {
						t.Fatal(err)
					}
					check(t, q, m, nil)
				case "worker-lost":
					q = reopenQueue(t, q, clock)
					handler = (API{Queue: q, Token: "test"}).Handler()
					peer := machine("peer", "fake")
					check(t, q, peer, nil)
					advanceReportingPeer(t, q, clock, peer, RestartGrace+LossAfter)
					if got := job(t, q, j.ID); got.Losses != 1 || !q.s.Machines[m.ID].Gone {
						t.Fatalf("queue did not record worker loss: %+v", got)
					}
				}
				return nil
			}
			w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				rw := httptest.NewRecorder()
				handler.ServeHTTP(rw, r)
				if calls == 1 {
					if rw.Code != 200 {
						t.Fatal(rw.Code, rw.Body.String())
					}
					return nil, io.EOF
				}
				return rw.Result(), nil
			})}
			err := w.authorizeStart(*j, j.Session, t.TempDir())
			var refused *HTTPError
			if calls != 2 || !errors.As(err, &refused) || refused.Code != "request_stale" || !errors.Is(err, errWorkerStartHandoff) {
				t.Fatalf("lost typed refusal: calls=%d err=%v", calls, err)
			}
		})
	}
}

// A held final native gate must leave the actual control loop runnable. An
// ordinary tick precedes cancellation, reproducing the independent review finding.
func TestWorkerNativeHandshakeCancellation(t *testing.T) {
	q, clock := fixture(t)
	m := machine("worker", "fake")
	s := spec("production")
	s.Resumable = false
	s.Run.Command = []string{"sh", "-c", "touch main"}
	s.Run.Sidecars = []NativeSidecar{{Name: "helper", Command: []string{"sh", "-c", "sleep 300"}}}
	submit(t, q, s)
	j := check(t, q, m, nil).Job
	handler := (API{Queue: q, Token: "test"}).Handler()
	entered := make(chan struct{})
	calls := 0
	w := Worker{Machine: m, Clock: clock, StateDir: newTestStateRoot(t), Client: Client{URL: "http://queue.invalid", Token: "test"}}
	w.HostMemorySource = func(context.Context) (float64, error) { return 64, nil }
	w.MemorySource = func(context.Context) (float64, error) { return 8, nil }
	w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/api/workers/launch" {
			calls++
			if calls == 3 {
				close(entered)
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
		}
		rw := httptest.NewRecorder()
		handler.ServeHTTP(rw, r)
		return rw.Result(), nil
	})}
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.state.Session = j.Session
	p, err := startAfterFixtureInputs(t, w, store, *j)
	if err != nil || p == nil {
		t.Fatal(p, err)
	}
	defer p.stop(clock.Now(), 0, true)
	select {
	case <-entered:
	case <-time.After(testWaitTimeout):
		t.Fatal("member never reached held final gate")
	}
	if err := q.Cancel(j.ID); err != nil {
		t.Fatal(err)
	}

	ticked := make(chan struct{}, 1)
	control := &processControl{clock: handshakeControlClock{Clock: clock, ticked: ticked}, processes: map[attemptKey]*process{jobKey(*j): p}, wake: make(chan struct{}, 1)}
	controlCtx, stopControl := context.WithCancel(context.Background())
	controlDone := make(chan struct{})
	events := make(chan WorkerEvent)
	go func() { defer close(controlDone); control.run(controlCtx, context.Background(), events) }()
	defer func() { stopControl(); p.cancelStarting(); <-controlDone }()
	select {
	case <-ticked:
	case <-time.After(testWaitTimeout):
		t.Fatal("ordinary control tick did not run")
	}
	event := WorkerEvent{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, deadline: clock.Now(), UserCancel: true, Kill: true}
	select {
	case events <- event:
	case <-time.After(testWaitTimeout):
		t.Fatal("normal control tick blocked later cancellation delivery")
	}

	select {
	case f := <-p.done:
		if f.result.ReleasePending || f.result.Success || f.err != nil {
			t.Fatal("exact native cleanup failed", f)
		}
		if err := q.Complete(f.result); err != nil {
			t.Fatal(err)
		}
	case <-time.After(testWaitTimeout):
		t.Fatal("cancelled native custody did not release")
	}
	got := job(t, q, j.ID)
	if got.Losses != 0 || got.InfrastructureRetries != 0 || !got.ReleaseConfirmed {
		t.Fatal("control wait charged or retained released custody", got)
	}
	if _, err := os.Stat(filepath.Join(p.job.Spec.Run.Workdir, "main")); !os.IsNotExist(err) {
		t.Fatal("payload escaped cancellation", err)
	}
}

// Withholding an environment offer cancels the same in-flight authorization;
// its result can acquire the actor mutex after stop has released it.
func TestWorkerPreparationHandshakeCancellation(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC)}
	entered := make(chan struct{})
	w := Worker{Clock: clock, Client: Client{URL: "http://queue.invalid", HTTP: &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
		close(entered)
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}}}
	recipe := binaryRecipe(t, "fake")
	recipe.Launch = &HostLaunch{Kind: "environment", Key: recipe.Key, Attempt: "exact-preparation"}
	rt := &environmentRuntime{authorize: w.authorizeLaunchContext, dir: t.TempDir(), cache: &EnvironmentCache{Root: t.TempDir(), Clock: clock, Limit: 1 << 20}, reports: map[string]EnvironmentReport{}}
	rt.sync([]EnvironmentRecipe{recipe}, false)
	select {
	case <-entered:
	case <-time.After(testWaitTimeout):
		t.Fatal("preparation never entered authorization")
	}
	rt.sync(nil, false) // Holds rt.mu while cancelling, as the worker normally does.
	done := make(chan struct{})
	go func() { rt.stop(); close(done) }()
	select {
	case <-done:
	case <-time.After(testWaitTimeout):
		t.Fatal("preparation cancellation blocked behind its actor mutex")
	}
	rt.mu.Lock()
	report := rt.reports[recipe.Key]
	rt.mu.Unlock()
	if report.State != "paused" || report.Attempt != "exact-preparation" {
		t.Fatal("cancel lost preparation identity", report)
	}
}

// A build monitor cancels its operation without withdrawing the outer offer.
// The actual runtime's inherited gate must interrupt an already-pending request.
func TestWorkerEnvironmentHandshakeBuildCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{})
		cancelOperation := make(chan context.CancelFunc, 1)
		outerError := make(chan error, 1)
		calls := 0
		w := Worker{Client: Client{URL: "http://queue.invalid", HTTP: &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			if calls == 1 {
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(fmt.Sprintf(`{"ok":true,"start_gate":%q}`, startGateProtocol)))}, nil
			}
			close(entered)
			<-r.Context().Done()
			return nil, r.Context().Err()
		})}}}
		rt := &environmentRuntime{dir: t.TempDir(), cache: &EnvironmentCache{Root: t.TempDir()}, reports: map[string]EnvironmentReport{}, authorize: w.authorizeLaunchContext}
		rt.prepare = func(parent context.Context, _ EnvironmentRecipe) error {
			ctx, cancel := context.WithCancel(parent)
			defer cancel()
			cancelOperation <- cancel
			err := checkLaunchGate(ctx)
			outerError <- parent.Err()
			return err
		}
		defer rt.stop()
		r := EnvironmentRecipe{Key: "build-cancellation", Preparation: &ExtensionSelection{}, Launch: &HostLaunch{Kind: "environment", Attempt: "exact-attempt"}}
		rt.sync([]EnvironmentRecipe{r}, false)
		rt.mu.Lock()
		done := rt.done
		rt.mu.Unlock()
		<-entered
		(<-cancelOperation)()
		select {
		case <-done:
		case <-time.After(testWaitTimeout):
			t.Fatal("build cancellation did not interrupt pending authorization")
		}
		if err := <-outerError; err != nil {
			t.Fatal("test withdrew the outer preparation", err)
		}
		rt.mu.Lock()
		defer rt.mu.Unlock()
		if calls != 2 || rt.cancel != nil || rt.reports[r.Key].Attempt != r.Launch.Attempt || rt.reports[r.Key].State != "paused" {
			t.Fatal("operation cancellation lost exact preparation or retained slot", calls, rt.reports[r.Key])
		}
	})
}

// Only the control loop uses this clock; its first ordinary tick is a named
// synchronization signal, independent of worker/queue activity or wall sleeps.
type handshakeControlClock struct {
	Clock
	ticked chan struct{}
}

func (c handshakeControlClock) Now() time.Time {
	select {
	case c.ticked <- struct{}{}:
	default:
	}
	return c.Clock.Now()
}

// Charge the same serialized queue wait at every real control RPC. The
// predecessor fixture strips the check-in feature and rejects the additive
// request body, as the strict predecessor decoder would.
func TestWorkerNativeLaunchControlTrips(t *testing.T) {
	for _, pairing := range []struct {
		name                string
		oldWorker, oldQueue bool
		trips               int
	}{
		{name: "current", trips: 2},
		{name: "old-worker", oldWorker: true, trips: 4},
		{name: "old-queue", oldQueue: true, trips: 4},
	} {
		t.Run(pairing.name, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("worker", "fake")
			s := spec("production")
			s.Resumable = false
			s.Run.Command = []string{"/bin/sh", "-c", "printf x >> executions"}
			submit(t, q, s)
			const wait = 3 * time.Second
			var trips atomic.Int32
			api := (API{Queue: q, Token: "test"}).Handler()
			server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/workers/checkin":
					if pairing.oldQueue {
						record := httptest.NewRecorder()
						api.ServeHTTP(record, r)
						var reply Reply
						if record.Code != http.StatusOK || json.Unmarshal(record.Body.Bytes(), &reply) != nil {
							t.Error("predecessor check-in fixture failed", record.Code)
							rw.WriteHeader(record.Code)
							return
						}
						reply.NativeLaunchProtocol = ""
						_ = json.NewEncoder(rw).Encode(reply)
						return
					}
				case "/api/workers/launch", "/api/workers/native-custody", "/api/workers/started":
					trips.Add(1)
					clock.Advance(wait)
					if pairing.oldQueue || pairing.oldWorker {
						body, err := io.ReadAll(r.Body)
						var fields map[string]json.RawMessage
						if err != nil || json.Unmarshal(body, &fields) != nil || fields["custody"] != nil {
							t.Error("compatibility path sent combined custody")
							http.Error(rw, "unknown field", http.StatusBadRequest)
							return
						}
						if pairing.oldQueue && r.URL.Path == "/api/workers/started" && fields["launch_timings"] != nil {
							t.Error("compatibility path sent timing fields to a queue that did not advertise support")
							http.Error(rw, "unknown field", http.StatusBadRequest)
							return
						}
						r.Body = io.NopCloser(bytes.NewReader(body))
					}
				}
				api.ServeHTTP(rw, r)
			}))
			defer server.Close()
			w := recoveryWorker(t)
			w.Clock, w.Machine, w.Client = clock, m, Client{URL: server.URL, Token: "test"}
			w.HostMemorySource = func(context.Context) (float64, error) { return 64, nil }
			reply, err := w.checkin(t.Context(), Checkin{Machine: m})
			if err != nil || len(reply.Attempts) != 1 || reply.Attempts[0].Job == nil {
				t.Fatalf("check-in did not assign a job: %+v, %v", reply, err)
			}
			w.compactNativeLaunch = !pairing.oldWorker && reply.NativeLaunchProtocol == nativeLaunchProtocol
			a := reply.Attempts[0].Job
			store, err := w.openStore()
			if err != nil {
				t.Fatal(err)
			}
			defer store.close()
			store.state.Session = a.Session
			now := clock.Now()
			a.LaunchTimings = &LaunchTimings{AssignmentReceivedAt: now, ObservedAt: now, CurrentPhase: launchDispatch}
			store.state.Job = a
			p, err := startAfterFixtureInputs(t, w, store, *a)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { p.stop(clock.Now(), 0, true) }()
			select {
			case f := <-p.done:
				if f.err != nil || !f.result.Success || q.Complete(f.result) != nil {
					t.Fatalf("payload failed: %+v", f)
				}
			case <-time.After(testWaitTimeout):
				t.Fatal("payload did not finish")
			}
			marker, err := os.ReadFile(filepath.Join(p.job.Spec.Run.Workdir, "executions"))
			if err != nil || string(marker) != "x" {
				t.Fatalf("expected one execution: %q, %v", marker, err)
			}
			if got := int(trips.Load()); got != pairing.trips {
				t.Fatalf("got %d launch RPCs, want %d", got, pairing.trips)
			}
			got := job(t, q, a.ID)
			if !got.Ledger.Complete || got.StartedAt == nil || got.State != "succeeded" {
				t.Fatal("missing accepted result with durable custody", got)
			}
			t.Logf("%d control requests, %s serialized wait at %s per request", pairing.trips, time.Duration(pairing.trips)*wait, wait)
		})
	}
}
