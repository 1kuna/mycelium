package core

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/store"
)

// Paged members expire the same records as the standalone queue, in
// bounded decisions: the finished job with its attempt, logs and
// observation goes; the recent and live jobs and the learning stay.
func TestCommandRecordRetention(t *testing.T) {
	e := newEnv(t)
	// Imported observations are not in time order: a young row leads.
	young := contract.Observation{Machine: "m2", At: e.clock.Now().Add(RecordRetention + time.Hour), Outcome: contract.OutcomeAccepted, Work: "w", Run: time.Minute}
	_, err := e.q.db.Write(func(tx *store.Tx) error {
		_, err := tx.Append(store.Observations, young, young.At.UnixNano())
		return err
	})
	must(t, err)
	done := e.submit(spec("x"))
	ran := e.start("m1", "s1")
	must(t, e.complete("m1", "s1", ran, true, contract.OutcomeAccepted, nil))
	e.checkin("m1", "s1")
	e.checkin("m1", "s1")
	at := *e.stored(done.ID).FinishedAt
	_, err = e.q.db.Write(func(tx *store.Tx) error {
		for range 3 * pruneDecision {
			if _, err := tx.Append(store.Logs, store.LogRow{Job: done.ID, At: at, Text: "line"}, done.ID, at.UnixNano()); err != nil {
				return err
			}
		}
		return nil
	})
	must(t, err)
	e.clock.Advance(time.Hour)
	recent := e.submit(spec("y"))
	_, err = e.q.Cancel(e.ctx, recent.ID)
	must(t, err)
	live := e.submit(spec("z"))
	e.clock.Advance(RecordRetention - 30*time.Minute)
	r, _, _ := migrateCommands(t, e)
	cutoff := e.clock.Now().Add(-RecordRetention).UnixNano()
	decisions := 0
	for _, phase := range pruneOrder {
		var next uint64
		for {
			got := applyEvent(t, r, command.Event{Op: command.Prune, Phase: phase, Cutoff: cutoff, Ordinal: next}, testChoices(r))
			decisions++
			var res pruneResult
			must(t, json.Unmarshal(got.Result, &res))
			if res.Removed > pruneDecision {
				t.Fatalf("phase %d removed %d in one decision", phase, res.Removed)
			}
			if phase == pruneJobs || phase == pruneObservations {
				if next = res.Next; next == 0 {
					break
				}
			} else if res.Removed == 0 {
				break
			}
		}
	}
	if decisions < 4 {
		t.Fatalf("%d decisions: the logs alone need several", decisions)
	}
	must(t, r.data.Read(e.ctx, func(v *paged.View) error {
		for id, want := range map[string]bool{done.ID: false, recent.ID: true, live.ID: true} {
			_, err := store.PagedData(v, store.Jobs, id)
			if found := err == nil; found != want || err != nil && !errors.Is(err, paged.ErrMissing) {
				t.Errorf("job %s kept %v, want %v (%v)", id, found, want, err)
			}
		}
		for _, table := range []string{store.Attempts, store.Logs, store.Ledger} {
			n, err := firstRow(v, table, "job", done.ID)
			if err != nil || n != 0 {
				t.Errorf("%s row %d of the expired job remains (%v)", table, n, err)
			}
		}
		n, more, err := store.NextRow(v, store.Observations, paged.Key{})
		if err != nil || !more {
			t.Fatalf("young observation gone: %v", err)
		}
		if _, more, err := store.NextRow(v, store.Observations, store.AfterRow(store.Observations, n)); err != nil || more {
			t.Errorf("expired observation kept: %v", err)
		}
		var state learn.State
		if _, err := pagedRow(v, store.Settings, learnedSetting, &state); err != nil || state.Folded != 1 {
			t.Errorf("learned state folded %d (%v)", state.Folded, err)
		}
		return nil
	}))
}
