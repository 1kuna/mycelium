package queue

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/internal/planner"
)

func TestPlannerCoalescesAndKeepsUnrelatedMachineCurrent(t *testing.T) {
	store, clock := testStore(t), &fakeClock{}
	building, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	var builds atomic.Int32
	q := startTestQueue(t, store, clock, nil, func(ctx context.Context, view *View[fact], _ time.Time) (PlacementInputs, error) {
		if builds.Add(1) == 2 {
			close(building)
			select {
			case <-release:
			case <-ctx.Done():
				return PlacementInputs{}, ctx.Err()
			}
		}
		input := planner.Snapshot{Machines: []planner.Machine{
			{ID: "worker-a", Cores: 2,
				RAM:   planner.Memory{Total: 128, Free: 128, Measured: true},
				Disks: []planner.Disk{{ID: "work", Free: 128, Measured: true}}},
		}}
		for id := range view.Waiting() {
			input.Jobs = append(input.Jobs, planner.Job{
				ID: id, Project: "test", Tier: planner.Normal,
				Variants: []planner.Variant{{ID: "native", Backend: "cpu", Cores: 1, RAM: planner.Size{Peak: 8}}},
			})
		}
		return PlacementInputs{Snapshot: input}, nil
	})
	ctx := t.Context()
	first, err := q.WaitForPlan(ctx, "worker-a", 0)
	if err != nil {
		t.Fatal(err)
	}
	set := func(id string) {
		t.Helper()
		if err := q.Write(ctx, func(tx *Tx[fact]) error {
			tx.Set(Key{Kind: Job, ID: id}, &fact{State: "queued"})
			tx.InvalidatePlan("worker-a")
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	set("one")
	<-building
	set("two")
	set("three")
	if unaffected, err := q.WaitForPlan(ctx, "worker-b", 0); err != nil || unaffected != first {
		t.Fatalf("unrelated machine could not keep using plan: %v", err)
	}
	target := q.View().Sequence()
	close(release)
	final, err := q.WaitForPlan(ctx, "worker-a", target)
	if err != nil {
		t.Fatal(err)
	}
	if builds.Load() != 3 || final.Sequence != target || len(final.Decision.Starts) != 2 || len(final.Decision.Waiting) != 1 {
		t.Fatalf("unexpected plan generation or placement: builds=%d plan=%+v", builds.Load(), final)
	}
}

func TestDueTransitionsUseCurrentAttemptAndApplyBeforeRequests(t *testing.T) {
	type transition struct {
		id, from, to string
		attempt      int
		at           int64
	}
	changes := []transition{
		{"start", "assigned", "retry", 1, 10},
		{"leave", "leaving", "gone", 1, 10},
		{"loss", "running", "retry", 1, 10},
		{"retry", "cooldown", "queued", 1, 20},
		{"changed-session", "running", "retry", 1, 10},
	}
	initial := make(map[Key]*fact)
	for _, change := range changes {
		initial[Key{Kind: Job, ID: change.id}] = &fact{State: change.from, Attempt: 1, Session: "original"}
	}
	clock := &fakeClock{}
	q := startTestQueue(t, testStore(t), clock, initial, nil)
	ctx := t.Context()
	if err := q.Write(ctx, func(tx *Tx[fact]) error {
		for _, change := range changes {
			key := Key{Kind: Job, ID: change.id}
			tx.Schedule(TimerKey{Record: key, Event: "transition"}, time.Unix(change.at, 0), func(tx *Tx[fact]) error {
				current, _ := tx.Get(key)
				if current.Session == "original" && current.Attempt == change.attempt && current.State == change.from {
					tx.Edit(key).State = change.to
				}
				return nil
			})
		}
		changed := tx.Edit(Key{Kind: Job, ID: "changed-session"})
		changed.Session = "replacement"
		changed.Attempt++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	clock.advance(9)
	if err := q.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	for _, change := range changes {
		if row, _ := q.View().Get(Key{Kind: Job, ID: change.id}); row.State != change.from {
			t.Fatalf("%s moved before due", change.id)
		}
	}
	clock.advance(1)
	if err := q.Write(ctx, func(tx *Tx[fact]) error {
		for _, change := range changes {
			want := change.to
			if change.at > 10 || change.id == "changed-session" {
				want = change.from
			}
			if row, _ := tx.Get(Key{Kind: Job, ID: change.id}); row.State != want {
				return errors.New(change.id + " did not honor its deadline or fence")
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	clock.advance(10)
	if err := q.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	if row, _ := q.View().Get(Key{Kind: Job, ID: "retry"}); row.State != "queued" {
		t.Fatal("retry was not queued when due")
	}
}
