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
		e := new(executor)
		q, _, _, err := e.planImage(v, f)
		if err != nil {
			return err
		}
		// A root can contain check-ins accepted after its last published plan.
		// Evaluate those samples at or after their recorded receipt times.
		for _, m := range q.machines {
			if m.lastSeen.After(now) {
				now = m.lastSeen
			}
		}
		q.clock = contract.NewFakeClock(now)
		obs, err := e.readObservations(v, q, true)
		if err != nil {
			return err
		}
		if err := materializeStaging(v, q, q.variants); err != nil {
			return err
		}
		snapshot = q.snapshot()
		fillEstimates(&snapshot, obs.estimate(q))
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
