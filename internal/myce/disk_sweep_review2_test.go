package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const review2615Batch = "/api/workers/attempt-files/batch"

func review2615Job(q *Queue, id, project string, finish time.Time) {
	q.s.Jobs[id] = &Job{ID: id, State: "failed", Attempt: 1, Machine: "fixture", ReleaseConfirmed: true, FinishedAt: &finish, Spec: Spec{Project: project}}
}

func review2615Sweep(t *testing.T, w Worker, dir string, free uint64, inventory bool) *workerDiskSweep {
	t.Helper()
	w.diskBudget = newWorkerDiskBudget(w.Clock, func(string) (DiskReading, error) {
		return DiskReading{Volume: "fixture", TotalBytes: 1 << 40, FreeBytes: free, BlockBytes: 4096}, nil
	})
	w.diskBudget.add(diskBudgetRoot{name: "data", path: dir})
	s := &workerDiskSweep{w: w}
	if !inventory {
		s.report.NextAt = w.Clock.Now().Add(time.Hour)
	}
	if err := s.run(t.Context(), dir, w.Clock.Now()); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestReview2615HeadWire(t *testing.T) {
	exchange := os.Getenv("MYCE_REVIEW_WIRE_DIR")
	if exchange == "" {
		t.Skip("no adjacent-release fixture directory")
	}
	old, err := os.ReadFile(filepath.Join(exchange, "previous-reply.json"))
	if err != nil {
		t.Fatal(err)
	}
	var prior AttemptFilesBatchReply
	if err := json.Unmarshal(old, &prior); err != nil {
		t.Fatal(err)
	}
	if len(prior.Dispositions) != 1 || prior.Dispositions[0].Reclaim || prior.Dispositions[0].Until == nil || prior.Dispositions[0].RetainedSince != nil {
		t.Fatalf("invalid r6.71.2 control reply: %+v", prior)
	}
	q, clock := fixture(t)
	review2615Job(q, "job", "", clock.Now().Add(-time.Hour))
	handler := (API{Queue: q, Token: "wire-fixture"}).Handler()
	var oldWire atomic.Bool
	var wireMu sync.Mutex
	var checkinWire []byte
	var headWire []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case review2615Batch:
			if oldWire.Load() {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(old)
				return
			}
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, r)
			if rec.Code != http.StatusOK {
				t.Errorf("head batch: %d %s", rec.Code, rec.Body)
			}
			wireMu.Lock()
			headWire = bytes.Clone(rec.Body.Bytes())
			wireMu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(rec.Code)
			_, _ = w.Write(rec.Body.Bytes())
		case "/api/workers/checkin":
			wireMu.Lock()
			var err error
			checkinWire, err = io.ReadAll(r.Body)
			wireMu.Unlock()
			if err != nil {
				t.Error(err)
			}
			_, _ = w.Write([]byte("{}"))
		default:
			handler.ServeHTTP(w, r)
		}
	}))
	defer server.Close()
	w := Worker{Machine: machine("fixture", "fake"), Clock: clock, Client: Client{URL: server.URL, Token: "wire-fixture"}}
	dir := t.TempDir()
	path := reviewScratch(t, dir, "job-files", "job", "1")
	oldWire.Store(true)
	review2615Sweep(t, w, dir, 30<<30, false)
	reviewExists(t, path, true)
	t.Log("head worker preserved a retained failure below floor with the r6.71.2 queue's unmarked response")
	oldWire.Store(false)
	s := review2615Sweep(t, w, dir, 60<<30, true)
	w.Machine.HygieneCollection = s.snapshot()
	if h := w.Machine.HygieneCollection; h == nil || h.Scratch == nil || h.Scratch.RetainedBytes < 8192 || len(h.DiskBudget) != 1 {
		t.Fatalf("missing real report: %+v", h)
	}
	if err := w.Client.Call(t.Context(), http.MethodPost, "/api/workers/checkin", Checkin{Machine: w.Machine, AttemptProtocol: keyedAttemptProtocol}, nil); err != nil {
		t.Fatal(err)
	}
	wireMu.Lock()
	headReply, headCheckin := headWire, checkinWire
	wireMu.Unlock()
	if !bytes.Contains(headReply, []byte("retained_since")) {
		t.Fatal("head wire reply has no authority field")
	}
	for name, data := range map[string][]byte{"head-reply.json": headReply, "head-checkin.json": headCheckin} {
		if err := os.WriteFile(filepath.Join(exchange, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	review2615Sweep(t, w, dir, 30<<30, false)
	reviewExists(t, path, false)
	t.Log("same head worker and same synthetic low disk reclaimed only after a head queue sent retained_since")
}

func TestReview2615ClockSkew(t *testing.T) {
	for _, offset := range []time.Duration{-96 * time.Hour, 96 * time.Hour} {
		t.Run(offset.String(), func(t *testing.T) {
			q, clock := fixture(t)
			q.fileRetention = 72 * time.Hour
			review2615Job(q, "older", "", clock.Now().Add(-2*time.Hour))
			review2615Job(q, "newer", "", clock.Now().Add(-time.Hour))
			server := httptest.NewServer((API{Queue: q, Token: "wire-fixture"}).Handler())
			defer server.Close()
			w := Worker{Machine: Machine{ID: "fixture"}, Clock: &fakeClock{now: clock.Now().Add(offset)}, Client: Client{URL: server.URL, Token: "wire-fixture"}}
			dir := t.TempDir()
			old := reviewScratch(t, dir, "job-files", "older", "1")
			newer := reviewScratch(t, dir, "job-files", "newer", "1")
			review2615Sweep(t, w, dir, 60<<30, false)
			reviewExists(t, old, true)
			reviewExists(t, newer, true)
			review2615Sweep(t, w, dir, cacheFreeFloor(1<<40), false)
			reviewExists(t, old, false)
			reviewExists(t, newer, true)
		})
	}
}

func TestReview2615PolicyHoldAfterQualification(t *testing.T) {
	q, clock := fixture(t)
	q.fileRetention = 0
	if err := q.ConfigureProjects(map[string]ProjectPolicy{"experiment": {Weight: 1, FileRetention: "72h"}}); err != nil {
		t.Fatal(err)
	}
	review2615Job(q, "job", "experiment", clock.Now().Add(-time.Hour))
	handler := (API{Queue: q, Token: "wire-fixture"}).Handler()
	var putOK atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Disk demand follows the authority read and precedes floor eviction.
		if r.URL.Path == "/api/workers/disk-demand" {
			p := q.PriorityPolicy(r.Context())
			proj := p.Policy.Projects["experiment"]
			proj.FileRetention = ""
			p.Policy.Projects["experiment"] = proj
			data, err := json.Marshal(map[string]any{"expected_revision": p.Revision, "policy": p.Policy})
			if err != nil {
				t.Error(err)
				return
			}
			req := httptest.NewRequest(http.MethodPut, "/api/policy?file_store_limits=1", bytes.NewReader(data))
			req.Header.Set("Authorization", "Bearer wire-fixture")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Errorf("policy hold failed: %d %s", rec.Code, rec.Body)
				return
			}
			var after AttemptFilesBatchReply
			after, err = q.attemptFilesBatch(r.Context(), AttemptFilesBatchRequest{Machine: "fixture", Attempts: []Execution{{ID: "job", Attempt: 1}}})
			if err != nil || len(after.Dispositions) != 1 || after.Dispositions[0].Reason != "unique_unreleased" || after.Dispositions[0].RetainedSince != nil {
				t.Errorf("new policy failed to establish a zero hold: %+v %v", after, err)
				return
			}
			putOK.Store(true)
			_, _ = w.Write([]byte("[]"))
			return
		}
		if r.URL.Path == review2615Batch && !putOK.Load() {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, r)
			if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte("retained_since")) {
				t.Errorf("initial qualification missing: %d %s", rec.Code, rec.Body)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(rec.Code)
			_, _ = w.Write(rec.Body.Bytes())
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer server.Close()
	dir := t.TempDir()
	path := reviewScratch(t, dir, "job-files", "job", "1")
	w := Worker{Machine: Machine{ID: "fixture"}, Clock: clock, Client: Client{URL: server.URL, Token: "wire-fixture"}}
	s := review2615Sweep(t, w, dir, 30<<30, false)
	if !putOK.Load() {
		t.Fatal("never committed the hold between qualification and floor eviction")
	}
	if _, err := os.Stat(path); errors.Is(err, os.ErrNotExist) {
		t.Errorf("stale retained_since deleted the only local diagnostic after the supported policy PUT committed an indefinite hold; swept bytes: %d", s.report.Scratch.ReclaimedBytes)
	} else if err != nil {
		t.Fatal(err)
	}
}

func TestReview2615ResumeAfterQualification(t *testing.T) {
	q, clock := fixture(t)
	review2615Job(q, "job", "", clock.Now().Add(-time.Hour))
	server := httptest.NewServer((API{Queue: q, Token: "wire-fixture"}).Handler())
	defer server.Close()
	w := Worker{Machine: Machine{ID: "fixture"}, Clock: clock, Client: Client{URL: server.URL, Token: "wire-fixture"}}
	dir := t.TempDir()
	path := reviewScratch(t, dir, "job-files", "job", "1")
	c, err := w.retainWorkerFiles(t.Context(), dir, clock.Now())
	if err != nil || len(c.retained) != 1 {
		t.Fatalf("expected one qualified attempt: %v %+v", err, c)
	}
	var j Job
	err = w.Client.Call(t.Context(), http.MethodPost, "/api/jobs/job/resume", ResumeJobRequest{}, &j)
	var status *HTTPError
	if !errors.As(err, &status) || status.Status != http.StatusConflict {
		t.Fatalf("failed attempt unexpectedly resumed via public API: %+v %v", j, err)
	}
	active := &Job{ID: "job", Attempt: 2, State: "running"}
	if err := saveWorkerJSON(dir, "state.json", workerState{Job: active, LaunchPending: true}); err != nil {
		t.Fatal(err)
	}
	next := reviewScratch(t, dir, "job-files", "job", "2")
	if removed, err := c.retained[0].evict(t.Context(), pressureEviction); err != nil || !removed {
		t.Fatalf("retired attempt should be distinct from new custody: %v %v", removed, err)
	}
	reviewExists(t, path, false)
	reviewExists(t, next, true)
	t.Log("public resume rejected the qualified terminal job; synthetic next-attempt custody protected attempt 2")
}

func TestReview2615FloorOvershoot(t *testing.T) {
	q, clock := fixture(t)
	review2615Job(q, "job", "", clock.Now().Add(-time.Hour))
	server := httptest.NewServer((API{Queue: q, Token: "wire-fixture"}).Handler())
	defer server.Close()
	dir := t.TempDir()
	path := reviewScratch(t, dir, "job-files", "job", "1")
	w := Worker{Machine: Machine{ID: "fixture"}, Clock: clock, Client: Client{URL: server.URL, Token: "wire-fixture"}}
	const shortfall = 4096
	free := cacheFreeFloor(1 << 40)
	w.diskBudget = newWorkerDiskBudget(clock, func(string) (DiskReading, error) {
		return DiskReading{Volume: "fixture", TotalBytes: 1 << 40, FreeBytes: free, BlockBytes: shortfall}, nil
	})
	cached := filepath.Join(dir, "rebuildable-cache")
	if err := os.WriteFile(cached, make([]byte, shortfall), 0600); err != nil {
		t.Fatal(err)
	}
	w.diskBudget.add(diskBudgetRoot{name: "data", path: dir, candidates: func(context.Context) (diskBudgetCandidateSet, error) {
		return diskBudgetCandidateSet{entries: []diskBudgetCandidate{{path: cached, bytes: shortfall, evict: func(context.Context, diskCacheEviction) (bool, error) {
			if err := os.Remove(cached); err != nil {
				return false, err
			}
			free += shortfall
			return true, nil
		}}}}, nil
	}})
	s := &workerDiskSweep{w: w, report: WorkerHygieneCollection{NextAt: clock.Now().Add(time.Hour)}}
	if err := s.run(t.Context(), dir, clock.Now()); err != nil {
		t.Fatal(err)
	}
	if got := s.report.Scratch.ReclaimedBytes; got > shortfall {
		t.Errorf("floor removed %d retained bytes to cover a %d-byte shortfall at the fleet-floor boundary", got, shortfall)
	}
	reviewExists(t, path, true)
	reviewExists(t, cached, false)
}

func TestReview2615ZeroHoldAfterCheckpointGrace(t *testing.T) {
	q, clock := fixture(t)
	q.fileRetention = 0
	review2615Job(q, "job", "", clock.Now().Add(-q.expiryGrace()-time.Second))
	j := q.s.Jobs["job"]
	j.Spec.Resumable, j.Spec.CheckpointPolicy = true, "local_files"
	server := httptest.NewServer((API{Queue: q, Token: "wire-fixture"}).Handler())
	defer server.Close()
	dir := t.TempDir()
	path := reviewScratch(t, dir, "job-files", "job", "1")
	w := Worker{Machine: Machine{ID: "fixture"}, Clock: clock, Client: Client{URL: server.URL, Token: "wire-fixture"}}
	s := review2615Sweep(t, w, dir, 60<<30, false)
	reviewExists(t, path, true)
	if s.report.Scratch.ReclaimedBytes != 0 {
		t.Fatalf("a zero hold expired at the checkpoint grace: %+v", s.report.Scratch)
	}
	// Below the floor too: a zero hold is never a pressure candidate.
	review2615Sweep(t, w, dir, cacheFreeFloor(1<<40), false)
	reviewExists(t, path, true)
}
