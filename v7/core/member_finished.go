package core

import (
	"bytes"
	"errors"
	"maps"
	"slices"
	"sync"

	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// finishedJobs indexes terminal jobs by row and finish time so health and
// status reads visit only the retained window instead of every job ever
// recorded. A job never leaves a terminal state, so a refresh only reads
// rows created since the last one and rows that left the live index.
type finishedJobs struct {
	mu    sync.Mutex
	index uint64
	ready bool
	after paged.Key
	live  map[int64]bool
	done  map[int64]finishedJob
}

type finishedJob struct {
	id       string
	finished int64
}

// refresh advances the index to v. A view older than the index reads the
// newer index; callers skip jobs still live in their own view.
func (f *finishedJobs) refresh(v *paged.View) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.refreshLocked(v)
}

func (f *finishedJobs) refreshLocked(v *paged.View) error {
	if f.ready && v.Root().Index <= f.index {
		return nil
	}
	if !f.ready {
		f.live, f.done, f.after = map[int64]bool{}, map[int64]finishedJob{}, paged.Key{}
	}
	live := map[int64]bool{}
	if err := store.LookupRows(v, store.Jobs, "live", int64(1), func(row int64) error {
		live[row] = true
		return nil
	}); err != nil {
		return err
	}
	visit := func(pin *paged.View, row int64) error {
		if live[row] {
			return nil
		}
		var id bytes.Buffer
		if err := store.CopyColumn(pin, store.Jobs, row, "id", &id); err != nil {
			if errors.Is(err, paged.ErrMissing) {
				return nil
			}
			return err
		}
		j, err := loadControl(pin, id.String())
		if errors.Is(err, paged.ErrMissing) {
			return nil
		}
		if err != nil {
			return err
		}
		if j.State.Terminal() && j.FinishedAt != nil {
			f.done[row] = finishedJob{id: j.ID, finished: j.FinishedAt.UnixNano()}
		}
		return nil
	}
	for row := range f.live {
		if err := visit(v, row); err != nil {
			return err
		}
	}
	after := f.after
	if err := planRowsAfter(v, store.Jobs, after, func(pin *paged.View, row int64) error {
		after = store.AfterRow(store.Jobs, row)
		return visit(pin, row)
	}); err != nil {
		return err
	}
	f.live, f.after, f.index, f.ready = live, after, v.Root().Index, true
	return nil
}

// retained visits terminal jobs that finished at or after cutoff, as of v
// or a newer view.
func (f *finishedJobs) retained(v *paged.View, cutoff int64, visit func(row int64, id string) error) error {
	f.mu.Lock()
	if err := f.refreshLocked(v); err != nil {
		f.mu.Unlock()
		return err
	}
	kept := map[int64]string{}
	for row, j := range f.done {
		if j.finished >= cutoff {
			kept[row] = j.id
		}
	}
	f.mu.Unlock()
	for _, row := range slices.Sorted(maps.Keys(kept)) {
		if err := visit(row, kept[row]); err != nil && !errors.Is(err, paged.ErrMissing) {
			return err
		}
	}
	return nil
}
