package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLaunchRefusalCompletionWireCompatibility(t *testing.T) {
	type previousCause struct {
		Operation        string `json:"operation"`
		Class            string `json:"class"`
		Predicate        string `json:"predicate"`
		PrelaunchRefused bool   `json:"prelaunch_refused"`
	}
	result := Result{
		Machine: "worker", Session: "session", Execution: Execution{ID: "job", Attempt: 3},
		ReleaseOnly: true,
		ExecutionCause: &RuntimeCause{Operation: "launch", Class: launchRefused,
			Predicate: "launch_authorization", PrelaunchRefused: true, LaunchRefusal: launchRPCConflict},
	}
	for _, previous := range []bool{true, false} {
		name := map[bool]string{true: "previous", false: "current"}[previous]
		t.Run(name, func(t *testing.T) {
			calls := make(chan bool, 3)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if previous {
					var receipt struct {
						Result
						ExecutionCause *previousCause `json:"execution_cause"`
					}
					accepted := decode(w, r, &receipt)
					calls <- accepted
					if accepted && (receipt.Execution != result.Execution || receipt.Machine != result.Machine ||
						receipt.Session != result.Session || !receipt.ReleaseOnly || receipt.ExecutionCause == nil ||
						*receipt.ExecutionCause != (previousCause{"launch", launchRefused, "launch_authorization", true})) {
						t.Errorf("previous queue lost release or refusal evidence: %+v", receipt)
					}
					return
				}
				var receipt Result
				accepted := decode(w, r, &receipt)
				calls <- accepted
				if !accepted || receipt.ExecutionCause == nil || receipt.ExecutionCause.LaunchRefusal != launchRPCConflict {
					t.Error("current queue lost the typed launch refusal")
				}
			}))
			defer server.Close()
			client := Client{URL: server.URL}
			if err := client.Call(context.Background(), http.MethodPost, "/api/workers/complete", &result, nil); err != nil {
				t.Fatal(err)
			}
			if previous && (len(calls) != 2 || <-calls || !<-calls) {
				t.Fatal("expected one strict decode refusal and one accepted release")
			}
			if !previous && (len(calls) != 1 || !<-calls) {
				t.Fatal("expected one accepted completion")
			}
			if result.ExecutionCause.LaunchRefusal != launchRPCConflict {
				t.Fatal("retry changed the worker's retained result")
			}
		})
	}
}

func TestMissingCheckpointFloorCompletionWireCompatibility(t *testing.T) {
	result := Result{
		Machine: "worker", Session: "session", Execution: Execution{ID: "job", Attempt: 3}, Interrupted: true,
		CheckpointFloorMissing: &CheckpointFloorMissing{Required: 7, Observed: 6},
		ExecutionCause: &RuntimeCause{Operation: "launch", Class: launchRefused,
			Predicate: checkpointFloorMissingHold, PrelaunchRefused: true},
	}
	calls := make(chan bool, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The previous queue's strict decoder rejects the newer evidence.
		var previous struct {
			Result
			CheckpointFloorMissing struct{} `json:"checkpoint_floor_missing"`
		}
		accepted := decode(w, r, &previous)
		calls <- accepted
		if accepted && (previous.Execution != result.Execution || previous.Machine != result.Machine ||
			previous.Session != result.Session || previous.ReleasePending || !previous.Interrupted) {
			t.Error("previous queue lost exact refusal and release identity")
		}
	}))
	defer server.Close()
	client := Client{URL: server.URL}
	if err := client.Call(t.Context(), http.MethodPost, "/api/workers/complete", &result, nil); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 2 || <-calls || !<-calls || result.CheckpointFloorMissing == nil {
		t.Fatal("expected one sender-side downgrade preserving the durable result")
	}
}

func TestDeviceCoverageCompletionWireCompatibility(t *testing.T) {
	result := Result{
		Machine: "worker", Session: "session", Execution: Execution{ID: "job", Attempt: 3}, Success: true,
		MemoryPeak: &AttemptMemoryPeak{
			DeviceGB: shadowGB(8),
			DeviceSampling: &DeviceMemorySampling{
				Samples: 15, MaxGB: 8, CoverageError: deviceMemoryDRMRead,
				MaxInventorySeconds: .001, MaxDRMReadSeconds: .002,
			},
		},
	}
	calls := make(chan bool, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var previous struct {
			Result
			MemoryPeak struct {
				AttemptMemoryPeak
				DeviceSampling *struct {
					DeviceMemorySampling
					CoverageError       struct{} `json:"coverage_error"`
					MaxInventorySeconds struct{} `json:"max_inventory_seconds"`
					MaxDRMReadSeconds   struct{} `json:"max_drm_read_seconds"`
				} `json:"device_sampling"`
			} `json:"memory_peak"`
		}
		accepted := decode(w, r, &previous)
		calls <- accepted
		if accepted && (previous.Execution != result.Execution || previous.Session != result.Session ||
			previous.MemoryPeak.DeviceSampling == nil || previous.MemoryPeak.DeviceSampling.Complete ||
			previous.MemoryPeak.DeviceSampling.MaxGB != 8) {
			t.Error("previous queue lost exact-attempt measurements or accepted a coverage gap")
		}
	}))
	defer server.Close()
	if err := (Client{URL: server.URL}).Call(t.Context(), http.MethodPost, "/api/workers/complete", &result, nil); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 2 || <-calls || !<-calls || result.MemoryPeak.DeviceSampling.CoverageError != deviceMemoryDRMRead {
		t.Fatal("expected one downgrade preserving the worker's diagnostics")
	}
}

// #379: run the real native preparation path, never start a payload, then
// acknowledge all three exact refusals and reopen the durable queue.
func TestAttemptHistoryLaunchRefusal(t *testing.T) {
	path, root := filepath.Join(t.TempDir(), "queue.db"), t.TempDir()
	clock := &fakeClock{now: time.Date(2026, 10, 30, 0, 0, 0, 0, time.UTC)}
	q, err := Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	fakeCheckpointAvailability(t, q, true)
	w := recoveryWorker(t)
	store, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer store.close()
	store.state.Session = w.Machine.Session
	marker := filepath.Join(t.TempDir(), "must-not-start")
	spec := spec("experiment")
	spec.Resumable = false
	spec.Run.Workdir = t.TempDir()
	spec.Run.Command = []string{"sh", "-c", "touch " + marker}
	spec.Run.Env = map[string]string{"PRIVATE_VALUE": "private-secret"}
	submitted := submit(t, q, spec)
	var logs testLogBuffer
	old := log.Writer()
	log.SetOutput(&logs)
	defer log.SetOutput(old)
	var first Result
	for attempt := 1; attempt <= 3; attempt++ {
		j := check(t, q, w.Machine, nil).Job
		if j == nil || j.Attempt != attempt {
			t.Fatalf("missing attempt %d: %+v", attempt, j)
		}
		p, launchErr := startAfterFixtureInputs(t, w, store, *j)
		if p != nil || launchErr == nil {
			t.Fatalf("expected refusal: %v %v", p, launchErr)
		}
		live := startFailureOutcome(result(j, false), launchErr)
		if live.ExecutionCause == nil || live.ExecutionCause.Predicate != "native_workdir_containment" {
			t.Fatalf("live refusal lost predicate: %+v", live)
		}
		// Recover using only durable facts, as after worker restart/acknowledgement.
		data, err := os.ReadFile(filepath.Join(store.dir, store.state.LaunchOutcome))
		if err != nil {
			t.Fatal(err)
		}
		var facts memberOutcome
		if err := json.Unmarshal(data, &facts); err != nil {
			t.Fatal(err)
		}
		r := classifyAttemptOutcome(result(j, false), attemptCause{memberOutcome: facts})
		if !r.Interrupted || r.ExecutionCause == nil || r.ExecutionCause.Class != launchRefused || r.ExecutionCause.Predicate != "native_workdir_containment" {
			t.Fatalf("lost refusal: %+v", r)
		}
		if attempt == 1 {
			first = r
		}
		if err := q.Complete(r); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(store.dir, store.state.LaunchOutcome)); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.Complete(first); !errors.Is(err, ErrStale) {
		t.Fatalf("accepted stale refusal: %v", err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("payload started: %v", err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	q, err = Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "private-token"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "private-token"}
	got, err := client.GetJob(context.Background(), submitted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != "queued" || got.Losses != 0 || got.Starts != 3 || got.StartedAt != nil || len(got.AttemptHistory) != 3 {
		t.Fatalf("changed accounting/history: %+v", got)
	}
	for i, a := range got.AttemptHistory {
		if a.Attempt != i+1 || a.ExecutionCause == nil || a.ExecutionCause.Predicate != "native_workdir_containment" || !strings.Contains(a.ExecutionCause.Reason, "workdir beneath {work}") || !strings.Contains(a.Reason, "workdir beneath {work}") {
			t.Fatalf("lost attempt reason: %+v", a)
		}
		if !strings.Contains(logs.String(), fmt.Sprintf("attempt=%d predicate=native_workdir_containment", i+1)) {
			t.Fatal("missing queue log", logs.String())
		}
	}
	ledger, err := client.JobLedger(context.Background(), submitted.ID, 0, -1, 256)
	if err != nil {
		t.Fatal(err)
	}
	outcomes := 0
	for _, e := range ledger.Entries {
		if e.Kind == "outcome" {
			outcomes++
			if !strings.Contains(e.Reason, "workdir beneath {work}") {
				t.Fatal("ledger lost reason", e)
			}
		}
	}
	if outcomes != 3 {
		t.Fatal("missing ledger outcomes", outcomes)
	}
	var status Snapshot
	if err := client.Call(context.Background(), "GET", "/api/status?jobs=recent&sections=jobs", nil, &status); err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(status)
	jobData, _ := json.Marshal(got)
	public := string(data) + string(jobData) + logs.String()
	for _, private := range []string{"private-secret", "private-token", spec.Run.Workdir, marker} {
		if strings.Contains(public, private) {
			t.Fatalf("disclosed %q", private)
		}
	}
	if !strings.Contains(string(data), "workdir beneath {work}") {
		t.Fatal("status lost refusal", string(data))
	}
}

// #807: storage recovers before a worker delivers its prelaunch refusal. The
// result describes the refused attempt, not the host's current health.
func TestLaunchRefusalAfterStorageRecovery(t *testing.T) {
	for _, prelaunchProof := range []bool{false, true} {
		t.Run(fmt.Sprintf("prelaunch_proof=%t", prelaunchProof), func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("worker", "fake")
			submitted := submit(t, q, spec("experiment"))
			var first Result
			for attempt := 1; attempt <= 3; attempt++ {
				a := check(t, q, m, nil).Job
				if a == nil || a.Attempt != attempt || a.StartedAt != nil {
					t.Fatalf("missing unstarted attempt %d: %+v", attempt, a)
				}
				m.UnavailableRoots = []UnavailableRoot{{Root: "checkpoint", Reason: "storage temporarily unavailable"}}
				check(t, q, m, a)
				if reason := q.storageRootReason(q.s.Jobs[a.ID], q.s.Machines[m.ID]); reason == "" {
					t.Fatal("storage fault did not withdraw admission")
				}
				r := result(a, false)
				r.Interrupted = true
				r.ExecutionCause = &RuntimeCause{Operation: "launch", Class: launchRefused, Predicate: "launch_authorization", PrelaunchRefused: prelaunchProof}
				clock.Advance(time.Second)
				m.UnavailableRoots = nil
				check(t, q, m, a)
				if reason := q.storageRootReason(q.s.Jobs[a.ID], q.s.Machines[m.ID]); reason != "" {
					t.Fatal("storage did not recover", reason)
				}
				if attempt == 1 {
					first = r
				} else if err := q.Complete(first); !errors.Is(err, ErrStale) {
					t.Fatal("stale refusal touched the current attempt", err)
				}
				if err := q.Complete(r); err != nil {
					t.Fatal(err)
				}
				got := job(t, q, submitted.ID)
				if got.State != "queued" || got.Losses != 0 || got.InfrastructureRetries != 0 {
					t.Fatalf("refusal %d charged a loss: state=%s losses=%d retries=%d", attempt, got.State, got.Losses, got.InfrastructureRetries)
				}
			}
			// A later execution really starts; an interruption must still count.
			a := check(t, q, m, nil).Job
			if a == nil || a.Attempt != 4 {
				t.Fatal("no fresh retry after three refusals", a)
			}
			if err := q.Started(result(a, false)); err != nil {
				t.Fatal(err)
			}
			clock.Advance(time.Second)
			r := result(a, false)
			r.Interrupted = true
			r.ExecutionCause = &RuntimeCause{Operation: "launch", Class: launchRefused, Predicate: "launch_authorization"}
			if err := q.Complete(r); err != nil {
				t.Fatal(err)
			}
			if got := job(t, q, submitted.ID); got.State != "queued" || got.Losses != 1 {
				t.Fatalf("post-Started interruption not charged: state=%s losses=%d", got.State, got.Losses)
			}
		})
	}
}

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

func TestAttemptHistoryLaunchPredicatePrivacy(t *testing.T) {
	for _, tc := range []struct {
		cause           error
		kind, predicate string
	}{
		{reject("device_identity_mismatch", errors.New("private-secret")), launchRefused, "device_identity_mismatch"},
		{reject("device_probe_unavailable", errors.New("private-secret")), launchRefused, "device_probe_unavailable"},
		{fmt.Errorf("private-secret: %w", errWorkerMemory), launchRefused, "memory_capacity"},
		{errors.New("private-secret"), environmentFailed, "environment_prepare"},
	} {
		w := recoveryWorker(t)
		s, err := w.openStore()
		if err != nil {
			t.Fatal(err)
		}
		cause := s.startFailure(Job{ID: ID(), Attempt: 1}, tc.kind, tc.cause)
		r := startFailureOutcome(Result{}, cause)
		s.close()
		if r.ExecutionCause == nil || r.ExecutionCause.Predicate != tc.predicate || strings.Contains(r.ExecutionCause.String(), "private-secret") {
			t.Fatalf("lost/unsafe predicate: %+v", r)
		}
	}
	for _, predicate := range []string{"native_workdir_containment", "private-secret"} {
		c := safeRuntimeCause(&RuntimeCause{Operation: "launch", Class: launchRefused, Predicate: predicate, Reason: "private-secret"})
		data, _ := json.Marshal(c)
		if strings.Contains(string(data), "private-secret") {
			t.Fatal("worker supplied text leaked", string(data))
		}
	}
}
