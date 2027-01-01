package core

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestHealthHistoryReadsTwoDays(t *testing.T) {
	e := newEnv(t)
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		seed := func(id string, end time.Time, wait time.Duration, state contract.JobState, kind string) {
			t.Helper()
			must(t, putHealthFixture(tx, id, end, wait, state, kind))
		}
		seed("first", t0, 2*time.Second, contract.StateSucceeded, "")
		seed("retry", t0.Add(-time.Hour), 8*time.Second, contract.StateSucceeded, "retry")
		seed("job", t0.Add(-time.Hour), 0, contract.StateFailed, "job")
		seed("unknown", t0.Add(-time.Hour), 4*time.Second, contract.StateFailed, "unknown")
		seed("unknown-build", t0.Add(-time.Hour), 4*time.Second, contract.StateFailed, "build")
		seed("after", t0.Add(-time.Hour), time.Hour, contract.StateSucceeded, "after")
		seed("parent", t0.Add(-time.Hour), time.Hour, contract.StateSucceeded, "parent")
		seed("cancelled", t0.Add(-time.Hour), time.Hour, contract.StateCancelled, "")
		seed("previous", t0.Add(-24*time.Hour), time.Second, contract.StateSucceeded, "unmetered")
		seed("older", t0.Add(-48*time.Hour), time.Second, contract.StateSucceeded, "")
		return nil
	})
	must(t, err)

	_, got, err := e.q.healthHistory(t.Context(), t0.Add(-time.Hour), t0, t0)
	must(t, err)
	if want := (FirstTry{Finished: 6, Succeeded: 2, Job: 1, Mycelium: 1, Unknown: 2}); *got.Latest.FirstTry != want {
		t.Fatalf("latest outcomes = %+v, want %+v", *got.Latest.FirstTry, want)
	}
	if want := (FirstTry{Finished: 1, Succeeded: 1}); *got.Previous.FirstTry != want {
		t.Fatalf("previous outcomes = %+v, want %+v", *got.Previous.FirstTry, want)
	}
	w := got.Latest.ShortWait
	if w.Jobs != 3 || w.MissingTiming != 0 || *w.MedianSeconds != 4 || *w.P90Seconds != 8 {
		t.Fatalf("latest waits = %+v", w)
	}
	c := got.Latest.CPUPlacement
	if c.Unavailable == "" || c.MeteredHours != 5 || c.UnmeteredAttempts != 0 ||
		len(c.Restrictions) != 1 || c.Restrictions[0].Hours != 5 || got.Previous.CPUPlacement.UnmeteredAttempts != 1 {
		t.Fatalf("processor evidence = %+v, previous %+v", c, got.Previous.CPUPlacement)
	}
	if w := got.Previous.ShortWait; w.Jobs != 0 || w.MissingTiming != 1 || w.Unavailable == "" || w.P90Seconds != nil {
		t.Fatalf("previous waits = %+v", w)
	}

	handler := api.Handler(e.q, e.blobs, api.Options{Token: "fixture-token"})
	for _, path := range []string{"/api/health", "/api/health?project=example"} {
		req := httptest.NewRequest("GET", path, nil)
		req.Header.Set("Authorization", "Bearer fixture-token")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		var response struct {
			History *HealthHistory `json:"last_two_days"`
		}
		must(t, json.Unmarshal(w.Body.Bytes(), &response))
		if w.Code != 200 || (response.History != nil) != (path == "/api/health") {
			t.Fatalf("%s returned %d, comparison present %v", path, w.Code, response.History != nil)
		}
	}
}

func putHealthFixture(tx *store.Tx, id string, end time.Time, wait time.Duration, state contract.JobState, kind string) error {
	start := end.Add(-3 * time.Second)
	queued := start.Add(-wait)
	j := store.Job{ID: id, State: state, Queued: queued, FinishedAt: &end, Starts: 1, Attempt: 1}
	j.Spec.Targets = []contract.ExecutionTarget{{OS: "linux", Platform: "cpu"}}
	seconds := 3.0
	a := store.Attempt{
		Ref: contract.AttemptRef{Job: id, Attempt: 1}, Target: j.Spec.Targets[0],
		GrantedAt: queued, StartedAt: &start, WorkerStartedAt: &start, EndedAt: &end,
		Outcome: contract.OutcomeAccepted, Released: true, CPU: &contract.CPUUse{Seconds: 3600},
		ResultTiming: &contract.ResultTiming{CommandSeconds: &seconds},
	}
	switch kind {
	case "retry":
		first := a
		first.Outcome, first.Cause = contract.OutcomePlanned, &contract.Cause{Code: contract.CauseMemoryHeadroom}
		first.StartedAt, first.WorkerStartedAt, first.CPU, first.ResultTiming = nil, nil, nil, nil
		first.EndedAt = &queued
		if err := tx.PutAttempt(&first); err != nil {
			return err
		}
		j.Attempt, a.Ref.Attempt = 2, 2
	case "job":
		j.Starts = 0
		a.Outcome, a.Cause, a.StartedAt = contract.OutcomeJobFault, &contract.Cause{Code: "workdir_invalid"}, nil
	case "unknown":
		a.Outcome, a.Cause = contract.OutcomeJobFault, &contract.Cause{Class: "command_exit"}
	case "build":
		j.Starts = 0
		a.Outcome, a.Cause, a.StartedAt = contract.OutcomeHostFault, &contract.Cause{Code: contract.CauseEnvironmentBuildFailed}, nil
	case "after":
		j.Spec.After = &contract.PieceDependency{Job: "prerequisite"}
	case "parent":
		j.Spec.FanOut = &contract.FanOut{}
		return tx.PutJob(&j)
	case "unmetered":
		a.CPU, a.ResultTiming = nil, nil
	}
	if err := tx.PutJob(&j); err != nil {
		return err
	}
	return tx.PutAttempt(&a)
}

func BenchmarkHealthHistory(b *testing.B) {
	db, err := store.Open(filepath.Join(b.TempDir(), "queue.db"), contract.NewFakeClock(t0))
	if err != nil {
		b.Fatal(err)
	}
	defer db.Close()
	// Roughly 10,000 jobs a day, seven days of retained rows.
	for day := range 7 {
		if _, err := db.Write(func(tx *store.Tx) error {
			for i := range 10_000 {
				id := fmt.Sprintf("job-%d-%d", day, i)
				end := t0.Add(-time.Duration(day)*24*time.Hour - time.Duration(i)*time.Second)
				if err := putHealthFixture(tx, id, end, time.Second, contract.StateSucceeded, ""); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			b.Fatal(err)
		}
	}
	q := &Queue{db: db}
	from := t0.Add(-24 * time.Hour)
	b.Run("existing_reliability", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := q.Reliability(from, t0); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("with_daily_comparison", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, _, err := q.ReadHealthHistory(b.Context(), from, t0, t0); err != nil {
				b.Fatal(err)
			}
		}
	})
}
