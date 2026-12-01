package queue

import (
	"context"
	"iter"
	"maps"
	"slices"
	"time"
)

type edits[T any] struct {
	rows          map[Key]*T
	timers        map[TimerKey]deadline[T]
	planChanges   keySet
	planChangeAll bool
}

func newEdits[T any]() edits[T] {
	return edits[T]{rows: make(map[Key]*T), timers: make(map[TimerKey]deadline[T]), planChanges: make(keySet)}
}

// Tx owns a private overlay. Callbacks may edit or schedule facts and read a
// single local key. Every other I/O and fleet scan belongs outside Write.
type Tx[T any] struct {
	queue *Queue[T]
	view  *View[T]
	group *edits[T]
	edits[T]
	now time.Time
}

func (tx *Tx[T]) Now() time.Time { return tx.now }

func (tx *Tx[T]) Before(key Key) (*T, uint64) { return tx.view.Get(key) }

// UnchangedSince fences a decision prepared from an aggregate view. A
// previous request in the group may have already changed that aggregate.
func (tx *Tx[T]) UnchangedSince(sequence uint64) bool {
	return tx.view.sequence == sequence && len(tx.group.rows) == 0
}

func (tx *Tx[T]) Get(key Key) (*T, uint64) {
	if value, ok := tx.rows[key]; ok {
		return value, tx.view.sequence + 1
	}
	if value, ok := tx.group.rows[key]; ok {
		return value, tx.view.sequence + 1
	}
	return tx.view.Get(key)
}

func (tx *Tx[T]) Edit(key Key) *T {
	if value, ok := tx.rows[key]; ok {
		return value
	}
	value, _ := tx.Get(key)
	if value != nil {
		value = tx.queue.codec.Clone(value)
		tx.rows[key] = value
	}
	return value
}

func (tx *Tx[T]) Set(key Key, value *T) {
	tx.rows[key] = tx.queue.codec.Clone(value)
}

func (tx *Tx[T]) Delete(key Key) { tx.rows[key] = nil }

func (tx *Tx[T]) ReadLocal(key string) ([]byte, error) {
	return readRecord(context.Background(), tx.queue.store.db, key)
}

// MachineJobs includes assignments and unreleased copies in earlier requests
// from the current group, as well as those in the committed index.
func (tx *Tx[T]) MachineJobs(machine string) iter.Seq[string] {
	return tx.indexedJobs(tx.view.machineJobs[machine], func(index JobIndex) bool {
		return slices.Contains(index.Machines, machine)
	})
}

func (tx *Tx[T]) Pieces(parent string) iter.Seq[string] {
	return tx.indexedJobs(tx.view.pieces[parent], func(index JobIndex) bool { return index.Parent == parent })
}

func (tx *Tx[T]) indexedJobs(members keySet, belongs func(JobIndex) bool) iter.Seq[string] {
	ids := maps.Clone(members)
	if ids == nil {
		ids = make(keySet)
	}
	for _, rows := range []map[Key]*T{tx.group.rows, tx.rows} {
		for key, row := range rows {
			if key.Kind == Job {
				setKey(ids, key.ID, row != nil && belongs(tx.queue.codec.Index(row)))
			}
		}
	}
	return maps.Keys(ids)
}

func (tx *Tx[T]) InvalidatePlan(machine string) { tx.planChanges[machine] = struct{}{} }

func (tx *Tx[T]) InvalidateAllPlans() { tx.planChangeAll = true }

func (tx *Tx[T]) PlanRevision(machine string) uint64 {
	_, changed := tx.planChanges[machine]
	_, groupChanged := tx.group.planChanges[machine]
	if changed || groupChanged || tx.planChangeAll || tx.group.planChangeAll {
		return tx.view.sequence + 1
	}
	return tx.view.PlanRevision(machine)
}

func (tx *Tx[T]) Schedule(key TimerKey, due time.Time, apply func(*Tx[T]) error) {
	tx.timers[key] = deadline[T]{key: key, due: due, apply: apply}
}

func (tx *Tx[T]) CancelTimer(key TimerKey) { tx.timers[key] = deadline[T]{key: key} }

func (tx *Tx[T]) accept() {
	maps.Copy(tx.group.rows, tx.rows)
	maps.Copy(tx.group.timers, tx.timers)
	maps.Copy(tx.group.planChanges, tx.planChanges)
	tx.group.planChangeAll = tx.group.planChangeAll || tx.planChangeAll
}
