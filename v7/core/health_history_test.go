package core

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/cli"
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
		seed("command", t0.Add(-time.Hour), 4*time.Second, contract.StateFailed, "command")
		seed("unknown-build", t0.Add(-time.Hour), 4*time.Second, contract.StateFailed, "build")
		seed("after", t0.Add(-time.Hour), time.Hour, contract.StateSucceeded, "after")
		seed("parent", t0.Add(-time.Hour), time.Hour, contract.StateSucceeded, "parent")
		seed("cancelled", t0.Add(-time.Hour), time.Hour, contract.StateCancelled, "")
		seed("previous", t0.Add(-24*time.Hour), time.Second, contract.StateSucceeded, "unmetered")
		seed("older", t0.Add(-48*time.Hour), time.Second, contract.StateSucceeded, "")
		return nil
	})
	must(t, err)

	_, got, err := e.q.ReadHealthHistory(t.Context(), t0.Add(-time.Hour), t0, t0)
	must(t, err)
	if d := got.Latest; d.Finished != 6 || d.FirstTry != 2 || d.CommandFailed != 1 || d.Interrupted != 2 || d.Unknown != 1 ||
		d.ShortJobs != 3 || d.MissingTiming != 0 || *d.MedianSeconds != 4 || *d.P90Seconds != 8 ||
		d.CPUHours != 5 || d.OneOSHours != 4 || d.OneHostHours != 1 {
		t.Fatalf("latest = %+v", d)
	}
	if d := got.Previous; d.Finished != 1 || d.FirstTry != 1 || d.ShortJobs != 0 || d.MissingTiming != 1 || d.P90Seconds != nil || d.CPUHours != 0 {
		t.Fatalf("previous = %+v", d)
	}

	server := httptest.NewServer(api.Handler(e.q, e.blobs, api.Options{Token: "fixture-token"}))
	defer server.Close()
	for _, options := range [][]string{{"--summary"}, {"--json"}, {"--json", "--project", "example"}} {
		var stdout, stderr bytes.Buffer
		args := append([]string{"health", "--queue", server.URL, "--token", "fixture-token"}, options...)
		if code := cli.Main(args, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("health %v exited %d: %s", options, code, &stderr)
		}
		if options[0] == "--summary" {
			if lines := strings.Split(stdout.String(), "\n"); len(lines) < 4 ||
				!strings.Contains(lines[1], "33.3% (2/6)") || !strings.Contains(lines[2], "100.0%") ||
				!strings.Contains(lines[3], "4.00 s median, 8.00 s 90th percentile") {
				t.Fatalf("summary:\n%s", &stdout)
			}
			continue
		}
		var response contract.HealthReport
		must(t, json.Unmarshal(stdout.Bytes(), &response))
		if (response.LastTwoDays != nil) != (len(options) == 1) {
			t.Fatalf("health %v, comparison present %v", options, response.LastTwoDays != nil)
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
		first.Phase = contract.PhaseRefused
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
	case "command":
		exit := 1
		a.Outcome, a.Cause = contract.OutcomeJobFault, &contract.Cause{Class: "command_exit", ExitCode: &exit}
		j.Spec.AllowedMachines = []string{"example"}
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
	b.ReportAllocs()
	for b.Loop() {
		if _, _, err := q.ReadHealthHistory(b.Context(), t0.Add(-24*time.Hour), t0, t0); err != nil {
			b.Fatal(err)
		}
	}
}
