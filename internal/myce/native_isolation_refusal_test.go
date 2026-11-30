package myce

import (
	"encoding/json"
	"errors"
	"log"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestNativeIsolationRefusalHostFailover(t *testing.T) {
	for _, allRefuse := range []bool{false, true} {
		name := "alternate runs"
		if allRefuse {
			name = "all refuse and operator clears one"
		}
		t.Run(name, func(t *testing.T) {
			q, clock := fixture(t)
			primary, alternate := recoveryWorker(t), recoveryWorker(t)
			primary.Clock, alternate.Clock = clock, clock
			alternate.Machine = machine("alternate", "fake")
			alternate.Machine.TotalMemoryGB = alternate.Machine.FreeMemoryGB
			server := httptest.NewServer(API{Queue: q, Token: "fixture-token"}.Handler())
			defer server.Close()
			client := Client{URL: server.URL, Token: "fixture-token"}
			s := spec("experiment")
			s.Resumable = false
			s.Run.Workdir = "{work}/private-missing-workdir"
			s.Run.Command = []string{"/bin/sh", "-c", ":"}
			submitted := submit(t, q, s)
			first := check(t, q, primary.Machine, nil).Job
			if first == nil {
				t.Fatal("no first attempt")
			}
			busyAlternate := alternate.Machine
			busyAlternate.FreeMemoryGB = 0
			check(t, q, busyAlternate, nil)
			var logs testLogBuffer
			previous := log.Writer()
			log.SetOutput(&logs)
			defer log.SetOutput(previous)
			refusal := nativeIsolationFixtureRefusal(t, primary, first)
			if err := q.Complete(refusal); err != nil {
				t.Fatal(err)
			}
			if err := q.Complete(refusal); !errors.Is(err, ErrStale) {
				t.Fatalf("replayed refusal changed placement: %v", err)
			}
			pending, err := client.GetJob(t.Context(), submitted.ID)
			if err != nil {
				t.Fatal(err)
			}
			host := hostID(&primary.Machine)
			checkCode := "native_isolation_workdir.not_found"
			if pending.State != "queued" || pending.NativeIsolationRefusals[host].Check != checkCode ||
				pending.Losses != 0 || pending.InfrastructureRetries != 0 || len(pending.AttemptHistory) != 1 || attemptReleasePending(pending) {
				t.Fatalf("host refusal did not preserve the alternate route: state=%s refusals=%+v history=%+v", pending.State, pending.NativeIsolationRefusals, pending.AttemptHistory)
			}
			h := pending.AttemptHistory[0]
			if h.ExecutionEvidence == nil || h.ExecutionEvidence.Main != executionNotStarted || h.ExecutionCause == nil || h.ExecutionCause.LaunchRefusal != checkCode {
				t.Fatalf("lost exact setup refusal: %+v", h)
			}
			public, err := json.Marshal(pending)
			if err != nil || strings.Contains(string(public)+logs.String(), "private-missing-workdir") ||
				strings.Count(logs.String(), "event=launch_outcome") != 1 || !strings.Contains(JobReason(pending), host) {
				t.Fatalf("invalid status or duplicate journal outcome: %v, %s", err, JobReason(pending))
			}
			for range 3 {
				clock.Advance(time.Second)
				if next := check(t, q, primary.Machine, nil).Job; next != nil {
					t.Fatalf("refusing host was offered the job again: %d", next.Attempt)
				}
			}
			sibling := machine("same-physical-host-worker", "fake", host)
			if next := check(t, q, sibling, nil).Job; next != nil {
				t.Fatalf("physical host exclusion missed a sibling worker: %d", next.Attempt)
			}
			next := check(t, q, alternate.Machine, nil).Job
			if next == nil || next.ID != first.ID || next.Attempt != first.Attempt+1 {
				t.Fatalf("no alternate offer for the original job: %+v", next)
			}
			if allRefuse {
				second := nativeIsolationFixtureRefusal(t, alternate, next)
				if err := q.Complete(second); err != nil {
					t.Fatal(err)
				}
				held, err := client.GetJob(t.Context(), submitted.ID)
				if err != nil {
					t.Fatal(err)
				}
				altHost := hostID(&alternate.Machine)
				if held.State != "paused" || held.Hold == nil || held.Hold.Kind != nativeIsolationSetup || held.Hold.Owner != ownerOperator ||
					!strings.Contains(held.Hold.Reason, host+" (attempt 1): "+checkCode) ||
					!strings.Contains(held.Hold.Reason, altHost+" (attempt 2): "+checkCode) {
					t.Fatalf("missing host-specific hold: state=%s hold=%+v", held.State, held.Hold)
				}
				previousSession := alternate.Machine.Session
				alternate.Machine.Session += "-reconnected"
				reconnect, err := q.Checkin(Checkin{Machine: alternate.Machine, Fresh: true, PreviousSession: previousSession})
				if err != nil {
					t.Fatal(err)
				}
				if reconnect.Job != nil {
					t.Fatal("reconnect cleared an unverified refusal")
				}
				var status HostMaintenanceStatus
				if err := client.Call(t.Context(), "POST", "/api/hosts/"+altHost+"/maintenance", HostMaintenanceRequest{Action: "clear-isolation"}, &status); err != nil {
					t.Fatal(err)
				}
				if next = check(t, q, alternate.Machine, nil).Job; next == nil || next.ID != first.ID || next.Attempt != 3 {
					t.Fatalf("host clear did not automatically reoffer the same job: %+v", next)
				}
			}
			if err := q.Complete(refusal); !errors.Is(err, ErrStale) {
				t.Fatalf("old refusal affected the new attempt: %v", err)
			}
			alternate.Client = client
			nativeIsolationFixtureSuccess(t, q, alternate, next)
			if got := job(t, q, submitted.ID); got.State != "succeeded" || got.Attempt != next.Attempt || got.Losses != 0 {
				t.Fatalf("alternate execution did not settle: state=%s attempt=%d losses=%d", got.State, got.Attempt, got.Losses)
			}
		})
	}
}

func nativeIsolationFixtureRefusal(t *testing.T, w Worker, j *Job) Result {
	t.Helper()
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.state.Session = w.Machine.Session
	p, launchErr := startAfterFixtureInputs(t, w, store, *j)
	if p != nil || !errors.Is(launchErr, os.ErrNotExist) {
		t.Fatalf("expected missing workdir refusal, got %v, %v", p, launchErr)
	}
	return startFailureOutcome(result(j, false), launchErr)
}

func nativeIsolationFixtureSuccess(t *testing.T, q *Queue, w Worker, j *Job) {
	t.Helper()
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.state.Session = w.Machine.Session
	if err := os.MkdirAll(filepath.Join(attemptStorageRoot(*j, store.dir), "private-missing-workdir"), 0700); err != nil {
		t.Fatal(err)
	}
	p, err := startAfterFixtureInputs(t, w, store, *j)
	if err != nil || p == nil {
		t.Fatalf("repaired job did not start: %v", err)
	}
	select {
	case finish := <-p.done:
		if !finish.result.Success || finish.result.ReleasePending {
			t.Fatalf("repaired job did not finish: %+v", finish.result)
		}
		if err := q.Complete(finish.result); err != nil {
			t.Fatal(err)
		}
	case <-time.After(testWaitTimeout):
		t.Fatal("repaired job did not finish")
	}
}
