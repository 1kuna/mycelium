// Package queue holds decoded queue records and publishes only committed state.
package queue

import (
	"iter"
	"maps"
)

type Kind uint8

const (
	Root Kind = iota
	Machine
	Report
	Job
	Catalog
	PieceOutcome
)

// Key identifies a logical record. The codec owns its physical SQLite keys.
type Key struct {
	Kind Kind
	ID   string
}

type JobIndex struct {
	Machines      []string
	Waiting       bool
	Parent        string
	SubmissionKey string
}

type record[T any] struct {
	value    *T
	revision uint64
}

type keySet map[string]struct{}

// View is one committed generation. Values borrowed from it are immutable.
type View[T any] struct {
	sequence      uint64
	changed       chan struct{}
	rows          map[Key]record[T]
	waiting       keySet
	machineJobs   map[string]keySet
	pieces        map[string]keySet
	submissions   map[string]string
	planChanges   map[string]uint64
	planChangeAll uint64
}

func emptyView[T any]() *View[T] {
	return &View[T]{
		changed:     make(chan struct{}),
		rows:        make(map[Key]record[T]),
		waiting:     make(keySet),
		machineJobs: make(map[string]keySet),
		pieces:      make(map[string]keySet),
		submissions: make(map[string]string),
		planChanges: make(map[string]uint64),
	}
}

func (v *View[T]) Sequence() uint64 { return v.sequence }

// Changed is closed when this generation is superseded. Capturing the view
// and its channel together avoids missing a publication between the two.
func (v *View[T]) Changed() <-chan struct{} { return v.changed }

func (v *View[T]) Get(key Key) (*T, uint64) {
	row := v.rows[key]
	return row.value, row.revision
}

func (v *View[T]) Records(kind Kind) iter.Seq2[string, *T] {
	return func(yield func(string, *T) bool) {
		for key, row := range v.rows {
			if key.Kind == kind && !yield(key.ID, row.value) {
				return
			}
		}
	}
}

func (v *View[T]) Waiting() iter.Seq[string] { return maps.Keys(v.waiting) }

func (v *View[T]) MachineJobs(machine string) iter.Seq[string] {
	return maps.Keys(v.machineJobs[machine])
}

func (v *View[T]) Pieces(parent string) iter.Seq[string] { return maps.Keys(v.pieces[parent]) }

func (v *View[T]) Submission(key string) string { return v.submissions[key] }

func (v *View[T]) PlanRevision(machine string) uint64 {
	return max(v.planChangeAll, v.planChanges[machine])
}

func (v *View[T]) next(edits map[Key]*T, index func(*T) JobIndex, invalidated keySet, all bool) *View[T] {
	next := *v
	next.sequence++
	next.changed = make(chan struct{})
	if len(edits) > 0 {
		next.rows = maps.Clone(v.rows)
	}
	var jobs []Key
	for key, value := range edits {
		if key.Kind == Job {
			jobs = append(jobs, key)
		}
		if value == nil {
			delete(next.rows, key)
		} else {
			next.rows[key] = record[T]{value: value, revision: next.sequence}
		}
	}
	if len(jobs) != 0 {
		next.waiting = maps.Clone(v.waiting)
		next.machineJobs = maps.Clone(v.machineJobs)
		next.pieces = maps.Clone(v.pieces)
		next.submissions = maps.Clone(v.submissions)
		// Remove membership for every previous record first. A new record can
		// reuse an index key from a record deleted in the same transaction.
		for _, key := range jobs {
			if before := v.rows[key].value; before != nil {
				next.indexJob(key.ID, index(before), false)
			}
		}
		for _, key := range jobs {
			if after := edits[key]; after != nil {
				next.indexJob(key.ID, index(after), true)
			}
		}
	}
	if len(invalidated) != 0 {
		next.planChanges = maps.Clone(v.planChanges)
		for machine := range invalidated {
			next.planChanges[machine] = next.sequence
		}
	}
	if all {
		next.planChangeAll = next.sequence
	}
	return &next
}

func (v *View[T]) indexJob(id string, job JobIndex, present bool) {
	setKey(v.waiting, id, present && job.Waiting)
	for _, machine := range job.Machines {
		updateIndex(v.machineJobs, machine, id, present)
	}
	if job.Parent != "" {
		updateIndex(v.pieces, job.Parent, id, present)
	}
	if job.SubmissionKey != "" {
		if present {
			v.submissions[job.SubmissionKey] = id
		} else {
			delete(v.submissions, job.SubmissionKey)
		}
	}
}

func updateIndex(index map[string]keySet, group, id string, present bool) {
	members := maps.Clone(index[group])
	if members == nil {
		members = make(keySet)
	}
	setKey(members, id, present)
	if len(members) == 0 {
		delete(index, group)
	} else {
		index[group] = members
	}
}

func setKey(set keySet, key string, present bool) {
	if present {
		set[key] = struct{}{}
	} else {
		delete(set, key)
	}
}
