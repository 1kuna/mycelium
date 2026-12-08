//go:build !race

// Timing bounds are measured without the race detector, which slows SQLite
// decoding several-fold.

package core

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func seed(t *testing.T, path string, finished, live int) {
	t.Helper()
	db, err := store.Open(path, contract.NewFakeClock(t0))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := spec("python", "train.py", "--epochs", "10")
	s.Class, s.Priority = "experiment", "experiment"
	s.Outputs = map[string]string{"model.pt": "model.pt"}
	_, err = db.Write(func(tx *store.Tx) error {
		for i := range finished + live {
			j := &store.Job{ID: fmt.Sprintf("job%06d", i), Spec: s, State: contract.StateQueued, Queued: t0, WaitingSince: t0, Revision: 1}
			if i < finished {
				j.State, j.FinishedAt, j.Attempt = contract.StateSucceeded, tptr(t0.Add(-time.Hour)), 1
				j.Outputs = contract.FileManifest{"model.pt": ref(i + 1)}
			}
			if err := tx.PutJob(j); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestLoadOpensRetainedQueueQuickly(t *testing.T) {
	e := newEnv(t)
	e.q.Close()
	seed(t, e.cfg.DB, 15000, 60)
	start := time.Now()
	q, err := Open(e.cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("open took %s with 15,000 retained and 60 live jobs", d)
	}
	if len(q.jobs) != 60 {
		t.Fatalf("loaded %d live jobs", len(q.jobs))
	}
}

func TestLoadCheckinLatency(t *testing.T) {
	e := newEnv(t)
	e.q.Close()
	seed(t, e.cfg.DB, 0, 500)
	e.open()
	var lat []time.Duration
	held := map[string][]contract.AttemptReport{}
	for round := range 100 {
		for m := range 10 {
			id := fmt.Sprintf("m%02d", m)
			start := time.Now()
			r := e.checkin(id, "s", held[id]...)
			lat = append(lat, time.Since(start))
			for _, d := range r.Directives {
				if d.Action == contract.ActStart {
					held[id] = append(held[id], running(d.Ref))
				}
			}
		}
		if round%10 == 0 {
			e.tick()
		}
		e.clock.Advance(time.Second)
	}
	slices.Sort(lat)
	if p99 := lat[len(lat)*99/100]; p99 > 50*time.Millisecond {
		t.Fatalf("check-in p99 %s with 10 machines and 500 queued jobs", p99)
	}
}
