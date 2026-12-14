package core

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"maps"
	"slices"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// finishedJobs indexes terminal jobs so health, status and the job walk
// visit only live jobs and the retained window instead of every job ever
// recorded. A job never leaves a terminal state and only record retention
// deletes job rows, so an update reads only rows created since the last one
// and rows that left the live index. The first build runs without the
// mutex, so readers never wait on another reader's build.
type finishedJobs struct {
	build sync.Mutex // one first build; later builders reuse it
	// mu guards st. Only decisions advance st, under the ordered writer;
	// readers never hold mu across a paged read, so a decision never waits
	// for a reader that waits for read admission.
	mu  sync.Mutex
	st  *finishedState
	vmu sync.Mutex // guards views and viewSeq
	// Retained jobs as views read them, valid through viewSeq. Every job
	// change appends an event, which drops that job's entry.
	views   map[string]*store.Job
	viewSeq uint64
}

// expanded returns the retained job id as of v, loading it only when an
// event changed it since it was cached.
func (f *finishedJobs) expanded(v *paged.View, id string, load func() (*store.Job, error)) (*store.Job, error) {
	if err := f.syncViews(v); err != nil {
		return nil, err
	}
	f.vmu.Lock()
	j, ok := f.views[id]
	f.vmu.Unlock()
	if ok {
		return j, nil
	}
	j, err := load()
	if err != nil {
		return nil, err
	}
	f.vmu.Lock()
	if v.Root().Sequence == f.viewSeq {
		f.views[id] = j
	}
	f.vmu.Unlock()
	return j, nil
}

// syncViews drops cached jobs named by events after viewSeq through v.
func (f *finishedJobs) syncViews(v *paged.View) error {
	f.vmu.Lock()
	defer f.vmu.Unlock()
	through := v.Root().Sequence
	if f.views == nil {
		f.views, f.viewSeq = map[string]*store.Job{}, through
		return nil
	}
	if through <= f.viewSeq {
		return nil
	}
	r, err := v.Seek(paged.Key{Space: paged.Event, Seq: f.viewSeq + 1})
	for ; err == nil && r.Space == paged.Event && r.Seq <= through; r, err = v.Next(r.Key) {
		var e contract.Event
		if err := readJSON(v, r.Key, &e); err != nil {
			return err
		}
		delete(f.views, e.Job)
	}
	if err != nil && err != io.EOF {
		return err
	}
	f.viewSeq = through
	return nil
}

type finishedState struct {
	index    uint64
	seq      uint64 // events through seq are applied
	after    paged.Key
	live     map[int64]bool
	done     map[int64]finishedJob
	families map[string]familyState // finished pieces by parent
}

type finishedJob struct {
	id       string
	finished int64
}

// refresh builds the index if it is absent. A built index advances only
// in decisions (advanceBuilt), so readers see it at most a decision behind.
func (f *finishedJobs) refresh(v *paged.View) error {
	f.mu.Lock()
	if f.st != nil {
		f.mu.Unlock()
		return nil
	}
	f.mu.Unlock()
	f.build.Lock()
	defer f.build.Unlock()
	f.mu.Lock()
	built := f.st != nil
	f.mu.Unlock()
	if built {
		return nil
	}
	st := &finishedState{live: map[int64]bool{}, done: map[int64]finishedJob{}, families: map[string]familyState{}}
	if err := st.advance(v); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.st == nil || f.st.index < st.index {
		f.st = st
	}
	return nil
}

// advanceBuilt advances a built index; a decision never waits for the
// first build.
func (f *finishedJobs) advanceBuilt(v *paged.View) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.st == nil {
		return nil
	}
	return f.st.advance(v)
}

// prime builds the index before the member serves. Built in the
// background, readers that held pins while waiting for it starved the
// build, and every completion fell back to walking all jobs.
// A build the store turned away or dropped starts again on the current
// head: without the index every completion walks all jobs.
func (e *executor) prime(ctx context.Context, clock contract.Clock) error {
	for {
		err := e.data.Read(ctx, e.finished.refresh)
		if err == nil {
			log.Printf("queue: finished-job index built")
			return nil
		}
		if !errors.Is(err, paged.ErrBusy) {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-clock.After(time.Second):
		}
	}
}

// upTo runs fn with the index at or behind index, or reports false. Plan
// images use it: a decision's begin advances the index to its base, and a
// view reads it at most a decision behind.
func (f *finishedJobs) upTo(index uint64, fn func(*finishedState) error) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.st == nil || f.st.index > index {
		return false, nil
	}
	return true, fn(f.st)
}

// at runs fn with the index exactly at a committed base, or reports false.
func (f *finishedJobs) at(index uint64, fn func(*finishedState) error) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.st == nil || f.st.index != index {
		return false, nil
	}
	return true, fn(f.st)
}

func (st *finishedState) advance(v *paged.View) error {
	if st.index != 0 && v.Root().Index <= st.index {
		return nil
	}
	if st.index != 0 {
		return st.advanceEvents(v)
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
		if _, seen := st.done[row]; seen {
			return nil
		}
		var id bytes.Buffer
		if err := store.CopyColumn(pin, store.Jobs, row, "id", &id); err != nil {
			return err
		}
		j, err := loadControl(pin, id.String())
		if err != nil || !j.State.Terminal() {
			return err
		}
		at := int64(-1 << 63)
		if j.FinishedAt != nil {
			at = j.FinishedAt.UnixNano()
		}
		st.done[row] = finishedJob{id: j.ID, finished: at}
		if j.Parent != "" {
			s := st.families[j.Parent]
			s.Ran = s.Ran || j.Attempt != 0
			if j.State != contract.StateSucceeded {
				s.Failed++
			}
			st.families[j.Parent] = s
		}
		return nil
	}
	for row := range st.live {
		if err := visit(v, row); err != nil {
			return err
		}
	}
	after := st.after
	if err := planRowsAfter(v, store.Jobs, after, func(pin *paged.View, row int64) error {
		after = store.AfterRow(store.Jobs, row)
		return visit(pin, row)
	}); err != nil {
		return err
	}
	st.live, st.after, st.index, st.seq = live, after, v.Root().Index, v.Root().Sequence
	return nil
}

// advanceEvents applies the jobs named by events since the last update and
// rows created since. A job missing an event stays in live, where the job
// walk reads it from the decision's own view.
func (st *finishedState) advanceEvents(v *paged.View) error {
	through := v.Root().Sequence
	classify := func(row int64, id string) error {
		// Retention removes job rows, and a new job can take the number
		// of an expired last row; only the same job is already done.
		if done, seen := st.done[row]; seen && done.id == id {
			delete(st.live, row)
			return nil
		}
		delete(st.done, row)
		j, err := loadControl(v, id)
		if err != nil {
			return err
		}
		if !j.State.Terminal() {
			st.live[row] = true
			return nil
		}
		delete(st.live, row)
		at := int64(-1 << 63)
		if j.FinishedAt != nil {
			at = j.FinishedAt.UnixNano()
		}
		st.done[row] = finishedJob{id: j.ID, finished: at}
		if j.Parent != "" {
			s := st.families[j.Parent]
			s.Ran = s.Ran || j.Attempt != 0
			if j.State != contract.StateSucceeded {
				s.Failed++
			}
			st.families[j.Parent] = s
		}
		return nil
	}
	ids := map[string]bool{}
	r, err := v.Seek(paged.Key{Space: paged.Event, Seq: st.seq + 1})
	for ; err == nil && r.Space == paged.Event && r.Seq <= through; r, err = v.Next(r.Key) {
		var e contract.Event
		if err := readJSON(v, r.Key, &e); err != nil {
			return err
		}
		if e.Job != "" {
			ids[e.Job] = true
		}
	}
	if err != nil && err != io.EOF {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(ids)) {
		k, err := store.PagedData(v, store.Jobs, id)
		if errors.Is(err, paged.ErrMissing) {
			continue
		}
		if err != nil {
			return err
		}
		if err := classify(store.RowNumber(k), id); err != nil {
			return err
		}
	}
	after := st.after
	for {
		row, more, err := store.NextRow(v, store.Jobs, after)
		if err != nil {
			return err
		}
		if !more {
			break
		}
		after = store.AfterRow(store.Jobs, row)
		var id bytes.Buffer
		if err := store.CopyColumn(v, store.Jobs, row, "id", &id); err != nil {
			return err
		}
		if err := classify(row, id.String()); err != nil {
			return err
		}
	}
	st.after, st.index, st.seq = after, v.Root().Index, through
	return nil
}

// retained visits terminal jobs that finished at or after cutoff, as of v
// or a newer view, in row order.
func (f *finishedJobs) retained(v *paged.View, cutoff int64, visit func(row int64, id string) error) error {
	if err := f.refresh(v); err != nil {
		return err
	}
	kept := map[int64]string{}
	f.mu.Lock()
	for row, j := range f.st.done {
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

// recent visits jobs live at v and finished jobs that ended at or after
// cutoff, both as workers read them (without input manifests).
func (f *finishedJobs) recent(v *paged.View, cutoff int64, visit func(*store.Job) error) error {
	if err := f.refresh(v); err != nil {
		return err
	}
	load := func(id string) func() (*store.Job, error) {
		return func() (*store.Job, error) {
			j, err := loadWorkerJob(v, id)
			if err != nil {
				return nil, err
			}
			return &j.Job, nil
		}
	}
	var live []int64
	f.mu.Lock()
	for row := range f.st.live {
		live = append(live, row)
	}
	f.mu.Unlock()
	slices.Sort(live)
	for _, row := range live {
		var id bytes.Buffer
		if err := store.CopyColumn(v, store.Jobs, row, "id", &id); errors.Is(err, paged.ErrMissing) {
			continue // created after this view; the index may be newer
		} else if err != nil {
			return err
		}
		j, err := f.expanded(v, id.String(), load(id.String()))
		if err != nil {
			return err
		}
		if !j.State.Terminal() {
			if err := visit(j); err != nil {
				return err
			}
		}
	}
	return f.retained(v, cutoff, func(_ int64, id string) error {
		j, err := f.expanded(v, id, load(id))
		if err != nil {
			return err
		}
		return visit(j)
	})
}
