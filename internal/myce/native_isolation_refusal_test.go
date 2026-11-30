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

func TestNativeIsolationRefusalPausesUntilResumed(t *testing.T) {
	q, clock := fixture(t)
	w := recoveryWorker(t)
	w.Clock = clock
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.state.Session = w.Machine.Session
	s := spec("experiment")
	s.Resumable = false
	s.Run.Workdir = "{work}/private-missing-workdir"
	s.Run.Command = []string{"/bin/sh", "-c", ":"}
	submitted := submit(t, q, s)
	a := check(t, q, w.Machine, nil).Job
	if a == nil {
		t.Fatal("no first attempt")
	}
	p, launchErr := startAfterFixtureInputs(t, w, store, *a)
	if p != nil || !errors.Is(launchErr, os.ErrNotExist) {
		t.Fatalf("expected missing workdir refusal, got %v, %v", p, launchErr)
	}
	r := startFailureOutcome(result(a, false), launchErr)
	var logs testLogBuffer
	old := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(old)
	if err := q.Complete(r); err != nil {
		t.Fatal(err)
	}
	if err := q.Complete(r); !errors.Is(err, ErrStale) {
		t.Fatalf("replayed refusal changed the pause: %v", err)
	}
	for range 3 {
		clock.Advance(time.Second)
		if next := check(t, q, w.Machine, nil).Job; next != nil {
			t.Fatalf("unchanged isolation refusal offered attempt %d again: worker cause %+v, evidence %+v, release pending %t; queue events %s",
				next.Attempt, r.ExecutionCause, r.ExecutionEvidence, r.ReleasePending, logs.String())
		}
	}
	server := httptest.NewServer(API{Queue: q, Token: "fixture-token"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "fixture-token"}
	held, err := client.GetJob(t.Context(), submitted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if held.State != "paused" || held.Hold == nil || held.Losses != 0 || held.InfrastructureRetries != 0 || len(held.AttemptHistory) != 1 || attemptReleasePending(held) {
		t.Fatalf("missing paused, released attempt: %+v", held)
	}
	h := held.AttemptHistory[0]
	if h.State != "paused" || h.ExecutionEvidence == nil || h.ExecutionEvidence.Main != executionNotStarted || h.ExecutionCause == nil || h.ExecutionCause.LaunchRefusal != "native_isolation_workdir.not_found" {
		t.Fatalf("lost exact setup refusal: %+v", h)
	}
	public, err := json.Marshal(held)
	if err != nil || strings.Contains(string(public)+logs.String(), "private-missing-workdir") || strings.Count(logs.String(), "event=launch_outcome") != 1 || !strings.Contains(held.Hold.Reason, "working directory") {
		t.Fatalf("wrong isolation refusal status or journal: %v, %s, %s", err, held.Hold.Reason, logs.String())
	}
	if _, err := q.ResumeJob(held.ID, held.PauseRevision); err != nil {
		t.Fatal(err)
	}
	next := check(t, q, w.Machine, nil).Job
	if next == nil || next.ID != a.ID || next.Attempt != a.Attempt+1 {
		t.Fatalf("resuming did not offer the original job: %+v", next)
	}
	if err := q.Complete(r); !errors.Is(err, ErrStale) {
		t.Fatal("replayed refusal affected the new attempt", err)
	}
	// The operator restores the required directory in the managed workspace.
	if err := os.MkdirAll(filepath.Join(attemptStorageRoot(*next, store.dir), "private-missing-workdir"), 0700); err != nil {
		t.Fatal(err)
	}
	w.Client = client
	p, err = startAfterFixtureInputs(t, w, store, *next)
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
	if got := job(t, q, submitted.ID); got.State != "succeeded" || got.Attempt != next.Attempt {
		t.Fatalf("repaired attempt did not settle: %+v", got)
	}
}
