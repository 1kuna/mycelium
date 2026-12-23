package core

import (
	"encoding/gob"
	"errors"
	"os"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/plan"
)

// TestPlannerReplay reads a closed production projection without opening a
// queue, claiming custody or writing a plan. See docs/operations.md.
func TestPlannerReplay(t *testing.T) {
	t.Parallel()
	dir := os.Getenv("MYCE_PLANNER_REPLAY_DIR")
	if dir == "" {
		t.Skip("set MYCE_PLANNER_REPLAY_DIR to a private closed projection")
	}
	var at time.Time
	if raw := os.Getenv("MYCE_PLANNER_REPLAY_AT"); raw != "" {
		var err error
		at, err = time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			t.Fatal(err)
		}
	}
	var snapshot contract.Snapshot
	var root paged.Root
	var opening replayCursor
	var baseline replayHistory
	var live replayCohort
	var policy string
	front := map[string]int{}
	var recorded int
	err := paged.ReadBackup(t.Context(), dir, func(v *paged.View) error {
		var history planHistory
		if err := readJSON(v, planKey, &history); err != nil && !errors.Is(err, paged.ErrMissing) {
			return err
		}
		var ready readiness
		if err := readJSON(v, readinessKey, &ready); err != nil && !errors.Is(err, paged.ErrMissing) {
			return err
		}
		var clock int64
		if err := readJSON(v, decisionClock, &clock); err != nil && !errors.Is(err, paged.ErrMissing) {
			return err
		}
		now := history.Plan.At
		if clock != 0 {
			now = time.Unix(0, clock).UTC()
		}
		if now.IsZero() {
			now = at
		}
		if now.IsZero() {
			return errors.New("projection has no decision clock; set MYCE_PLANNER_REPLAY_AT to the capture time")
		}
		term := max(v.Root().Term, ready.Term, history.Term)
		f := command.Facts{Term: term, Clock: now.UnixNano(), OpenedAt: ready.OpenedAt}
		q, err := replayPlacement(v, f, os.Getenv("MYCE_PLANNER_REPLAY_MODE"))
		if err != nil {
			return err
		}
		t.Logf("replicated placement: %t", q.legacyPlacement)
		root = v.Root()
		if os.Getenv("MYCE_PLANNER_REPLAY_END_DIR") != "" {
			live, err = openingCohort(v)
			if err != nil {
				return err
			}
			var history Queue
			if _, err := new(executor).readObservations(v, &history, true); err != nil {
				return err
			}
			baseline = replayHistory{history.learned, history.obs}
			if err := opening.read(v); err != nil {
				return err
			}
		}
		snapshot = q.snapshot()
		fillEstimates(&snapshot, q.estimator)
		policy, recorded = q.policyDoc.YAML, len(history.Plan.Starts)
		for id, j := range q.jobs {
			if j.Front != 0 {
				front[id] = j.Front
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	p := plan.New().Plan(snapshot)
	for _, err := range plan.Check(snapshot, p) {
		t.Error(err)
	}
	if end := os.Getenv("MYCE_PLANNER_REPLAY_END_DIR"); end != "" {
		if err := replayWindow(t, end, root, snapshot.Now, baseline, opening, live); err != nil {
			t.Fatal(err)
		}
	}
	if path := os.Getenv("MYCE_PLANNER_REPLAY_EXPORT"); path != "" {
		// Contains real scheduling facts. Open exclusively so the output
		// cannot overwrite another snapshot or inherit permissive modes.
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		capture := struct {
			Snapshot contract.Snapshot
			Policy   string
			Front    map[string]int
		}{snapshot, policy, front}
		if err := errors.Join(gob.NewEncoder(f).Encode(capture), f.Close()); err != nil {
			t.Fatal(err)
		}
	}
	fresh := 0
	for _, m := range snapshot.Machines {
		if m.Fresh {
			fresh++
		}
	}
	t.Logf("time %s, fresh machines %d/%d, jobs %d, queued %d, starts %d, stops %d, previously published starts %d",
		snapshot.Now.UTC().Format(time.RFC3339), fresh, len(snapshot.Machines), len(snapshot.Jobs), len(p.Ranked), len(p.Starts), len(p.Stops), recorded)
}

func replayPlacement(v *paged.View, f command.Facts, mode string) (*Queue, error) {
	if mode != "" && mode != "returned" && mode != "replicated" {
		return nil, errors.New("MYCE_PLANNER_REPLAY_MODE must be returned or replicated")
	}
	e := &executor{returned: mode != "replicated"}
	state, err := e.plannerAt(v, f.Term, true)
	if err != nil {
		return nil, err
	}
	// Use the same clock for machine freshness and resident preparation.
	for _, m := range state.hosts {
		if m.lastSeen.After(time.Unix(0, f.Clock)) {
			f.Clock = m.lastSeen.UnixNano()
		}
	}
	// Derive stable resident IDs for repeated comparisons on this closed root.
	f.Sequence = v.Root().Sequence
	f.Seed = v.Root().Digest
	q, execution, _ := e.controlPlanImage(state, f)
	q.buildTiers = state.tiers
	if err := materializeStagingKeys(v, q, state.keys, state.staging); err != nil {
		return nil, err
	}
	if e.returned {
		if _, err := execution.prepareResidents(v, q, f, state.staging); err != nil {
			return nil, err
		}
	}
	return q, nil
}

func TestReplayPlacementMode(t *testing.T) {
	t.Parallel()
	source := newEnv(t)
	source.submit(spec("ready"))
	e, _, _ := migrateCommands(t, source)
	f := workerChoices(e, 2)
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		for _, mode := range []string{"", "replicated"} {
			q, err := replayPlacement(v, f, mode)
			if err != nil {
				return err
			}
			jobs := q.snapshot().Jobs
			if len(jobs) != 1 || jobs[0].LegacyPlan != (mode == "replicated") {
				t.Fatalf("mode %q did not select the requested placement rules", mode)
			}
		}
		return nil
	}))
}
