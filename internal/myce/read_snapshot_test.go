package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReadSnapshotColdReceiptDiscardsLedgerBeforeBudgeting(t *testing.T) {
	q, clock := fixture(t)
	j := &Job{ID: "retained-ledger", State: "succeeded", ReleaseConfirmed: true, Queued: clock.Now(), Spec: spec("experiment")}
	for i := range 10000 {
		j.LedgerEntries = append(j.LedgerEntries, JobLedgerEntry{Sequence: i + 1, Reason: strings.Repeat(`history, \"ledger_entries\": []`, 4)})
	}
	if err := q.update(func() error { q.putJob(j.ID, j); return nil }); err != nil {
		t.Fatal(err)
	}
	request := func() *httptest.ResponseRecorder {
		r := httptest.NewRequest("GET", "/api/jobs/"+j.ID, nil)
		r.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		API{q, "test"}.Handler().ServeHTTP(w, r)
		return w
	}
	budgetHost(q, 2, 1)
	if w := request(); w.Code != 503 {
		t.Fatal("cold decode escaped capacity", w.Code)
	}
	budgetHost(q, 2<<20, 1)
	w := request()
	var got Job
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &got) != nil || got.ID != j.ID || len(got.LedgerEntries) != 0 {
		t.Fatal("discarded ledger prevented receipt recovery", w.Code, w.Body.String())
	}
	if q.requestBudgets.held != 0 {
		t.Fatal("decode capacity leaked")
	}
}

func TestReadSnapshotColdKeyedStatusDiscardsLedgerBeforeBudgeting(t *testing.T) {
	for _, endpoint := range []string{"/api/status", "/api/status?jobs=active"} {
		t.Run(endpoint, func(t *testing.T) {
			q, _ := fixture(t)
			s := spec("experiment")
			s.SubmissionKey = "keyed-ledger"
			j := submit(t, q, s)
			if err := q.update(func() error {
				live := q.touchJob(j.ID)
				live.State, live.ReleaseConfirmed = "succeeded", true
				for i := range 10000 {
					live.LedgerEntries = append(live.LedgerEntries, JobLedgerEntry{Sequence: i + 1, Reason: strings.Repeat("retained history", 8)})
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			budgetHost(q, 2<<20, 1)
			r := httptest.NewRequest("GET", endpoint, nil)
			r.Header.Set("Authorization", "Bearer test")
			w := httptest.NewRecorder()
			API{q, "test"}.Handler().ServeHTTP(w, r)
			if w.Code != 200 {
				t.Fatal("embedded ledger prevented cold status", w.Code, w.Body.String())
			}
			if len(q.s.Submissions[submissionDigest(s.Project, s.SubmissionKey)].Job.LedgerEntries) != 10000 {
				t.Fatal("read discarded durable ledger")
			}
			if q.requestBudgets.held != 0 {
				t.Fatal("decode capacity leaked")
			}
		})
	}
}

// Idle diagnostics normally warm active records after commits. These tests
// own the initial decode so they can block it or verify its request budget.
func disableIdleCaptureForReadTest(q *Queue) {
	q.idleHistory.captureMu.Lock()
	q.idleHistory.stopped = true
	q.idleHistory.captureMu.Unlock()
}

func TestReadSnapshotKeyedCompletionClearsLiveReference(t *testing.T) {
	q, _ := fixture(t)
	s := spec("experiment")
	s.SubmissionKey = "released-reference"
	j := submit(t, q, s)
	queued := submit(t, q, spec("experiment"))
	key := "submissions/" + submissionDigest(s.Project, s.SubmissionKey)
	if err := q.update(func() error {
		job := q.touchJob(j.ID)
		job.State, job.Attempt, job.ReleaseConfirmed = "succeeded", 1, false
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	before := q.readGeneration
	pending := readGet(before.root, key)
	if pending == nil || !pending.mutable {
		t.Fatal("completion dropped pending attempt custody")
	}
	if err := q.update(func() error {
		q.touchJob(j.ID).ReleaseConfirmed = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	after := q.readGeneration
	released := readGet(after.root, key)
	if released == nil || released.mutable || !bytes.Equal(pending.data, released.data) {
		t.Fatal("unchanged reference retained live traversal after release")
	}
	for _, sample := range []struct {
		generation *readGeneration
		want       bool
	}{{before, true}, {after, false}} {
		visited := false
		readWalk(sample.generation.root, true, func(name string, _ *readRecord) {
			if name == key {
				visited = true
			}
		})
		if visited != sample.want {
			t.Fatal("reference liveness changed in the wrong generation", visited, sample.want)
		}
		live, _, err := sample.generation.jobInputs(context.Background(), queued.ID, nil)
		if err != nil {
			t.Fatal(err)
		}
		if (live.Submissions[submissionDigest(s.Project, s.SubmissionKey)] != nil) != sample.want {
			t.Fatal("queued read retained released keyed history")
		}
	}
}
