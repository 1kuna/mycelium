package core

import (
	"cmp"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func compareUnsized(a, b contract.UnsizedRun) int {
	return cmp.Or(a.End.Compare(b.End), a.Start.Compare(b.Start), cmp.Compare(a.RAM, b.RAM))
}

func keepRecentUnsized(m *machine) {
	slices.SortStableFunc(m.unsized, compareUnsized)
	m.unsized = m.unsized[max(0, len(m.unsized)-unsizedKept):]
}

// loadUnsized runs before the queue starts serving. Ended attempts that
// have not released their machine yet also belong to this history.
func (q *Queue) loadUnsized(tx *store.Tx) error {
	if len(q.machines) == 0 {
		return nil
	}
	type entry struct {
		run contract.UnsizedRun
		job string
	}
	recent := map[*machine][]entry{}
	if err := tx.Scan(store.Attempts, "", nil, func(_ string, data []byte) error {
		var a store.Attempt
		if err := json.Unmarshal(data, &a); err != nil {
			// Attempt history is optional. Scan still checks the row checksum.
			return nil
		}
		if m := q.machines[a.Machine]; m != nil {
			if run, ok := unsizedRun(&a); ok {
				recent[m] = append(recent[m], entry{run, a.Ref.Job})
			}
		}
		return nil
	}); err != nil {
		return err
	}
	jobs := map[string]*store.Job{}
	job := func(id string) (*store.Job, error) {
		if id == "" {
			return nil, nil
		}
		if j := q.jobs[id]; j != nil {
			return j, nil
		}
		j, ok := jobs[id]
		if !ok {
			var err error
			j, err = tx.Job(id)
			if err != nil {
				// A retained attempt can outlive the files needed to recover
				// its recipe. The peak still says what ran on this machine.
				var syntax *json.SyntaxError
				var field *json.UnmarshalTypeError
				if !errors.Is(err, sql.ErrNoRows) && !errors.As(err, &syntax) && !errors.As(err, &field) {
					return nil, err
				}
				j = nil
			}
			jobs[id] = j
		}
		return j, nil
	}
	for m, entries := range recent {
		slices.SortStableFunc(entries, func(a, b entry) int { return compareUnsized(a.run, b.run) })
		for _, x := range entries[max(0, len(entries)-unsizedKept):] {
			j, err := job(x.job)
			if err != nil {
				return err
			}
			if j != nil {
				if j.Trial != nil {
					x.run.Work = j.Trial.Work
				} else {
					parent, err := job(j.Parent)
					if err != nil {
						return err
					}
					x.run.Work = workRecipe(j, parent)
				}
			}
			m.unsized = append(m.unsized, x.run)
		}
	}
	return nil
}
