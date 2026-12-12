package core

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// Reference the producer's immutable row ordinal. Job IDs are
// byte-checked by PagedData before selecting a private index.
func (s *jobStep) jobKey(owner uint64, id string) (paged.Key, error) {
	row, err := store.PagedData(s.v, store.Jobs, id)
	return paged.Key{Space: paged.Work, Owner: owner, Seq: row.Seq}, err
}

func (s *jobStep) enqueue(task jobTask) error {
	s.Tail++
	return putJSON(s.tx.Batch(), paged.Key{Space: paged.Work, Owner: frontier, Seq: s.Tail}, task)
}

// Walk the source index once. Each reverse edge is ordered by its stable
// source row within the corresponding producer.
func (s *jobStep) index() error {
	row, more, err := store.NextRow(s.v, store.Jobs, s.After)
	if err != nil {
		return err
	}
	if !more {
		s.Phase = jobDequeue
		s.After = paged.Key{}
		if s.req.op == command.ResolveOpened {
			return nil
		}
		if s.Selected == "" {
			return apiErr(404, contract.CodeJobUnknown, "job is unknown")
		}
		if s.Ambiguous && s.Selected != s.req.key {
			return apiErr(409, contract.CodeJobAmbiguous, "job ID prefix is ambiguous; use a longer ID")
		}
		s.Phase = jobAttempts
		return s.enqueue(jobTask{ID: s.Selected})
	}
	var id bytes.Buffer
	if err := store.CopyColumn(s.v, store.Jobs, row, "id", &id); err != nil {
		return err
	}
	s.After = store.AfterRow(store.Jobs, row)
	if prefix := s.req.key; prefix != "" && strings.HasPrefix(id.String(), prefix) {
		if s.Selected != "" {
			s.Ambiguous = true
		}
		if s.Selected == "" || id.String() == prefix {
			s.Selected = id.String()
		}
	}
	if s.req.op == command.Pause || s.req.op == command.Resume {
		return nil
	}
	j, err := loadJob(s.v, id.String())
	if err != nil {
		return err
	}
	if j.Parent != "" {
		if j.Attempt > 0 {
			key, err := s.jobKey(familyStatus, j.Parent)
			if err != nil {
				return err
			}
			var state familyState
			if err := readJSON(s.v, key, &state); err != nil && !errors.Is(err, paged.ErrMissing) {
				return err
			}
			state.Ran = true
			return putJSON(s.tx.Batch(), key, state)
		}
		return nil
	}
	if j.State.Terminal() || j.Spec.After == nil || j.CancelledAt != nil {
		return nil
	}
	task := jobTask{ID: j.ID, Upstream: j.Spec.After.Job}
	if s.req.op == command.ResolveOpened && (j.Dependency == nil || j.Dependency.State != "ready") {
		task.Resolve = true
		if err := s.enqueue(task); err != nil {
			return err
		}
	}
	key, err := s.jobKey(edges, task.Upstream)
	if errors.Is(err, paged.ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	key.Ordinal = s.After.Seq
	return putJSON(s.tx.Batch(), key, task)
}

type familyState struct{ Ran, Held bool }

// Build a private index of the active grants, one compact record at a
// time. A job that has retried for years costs only its current custody.
func (s *jobStep) indexAttempt() error {
	after, data, err := store.NextLiveAttempt(s.v, s.After)
	if err == io.EOF {
		s.After = paged.Key{}
		s.Phase = jobDequeue
		return nil
	}
	if err != nil {
		return err
	}
	s.After = after
	if data == (paged.Key{}) {
		return nil
	}
	var a store.PagedAttempt
	if err := readJSON(s.v, data, &a); err != nil {
		return err
	}
	if !a.Live() {
		return paged.ErrCorrupt
	}
	key, err := s.jobKey(activeAttempt, a.Ref.Job)
	if err != nil {
		return err
	}
	key.Ordinal = after.Ordinal
	if err := s.tx.Batch().Link(key, 0, data); err != nil {
		return err
	}
	if a.Unsent || s.req.op == command.Pause || s.req.op == command.Resume {
		return nil
	}
	j, err := loadJob(s.v, a.Ref.Job)
	if err != nil || j.Parent == "" {
		return err
	}
	key, err = s.jobKey(familyStatus, j.Parent)
	if err != nil {
		return err
	}
	return putJSON(s.tx.Batch(), key, familyState{Ran: true, Held: true})
}

func (s *jobStep) dequeue() error {
	if s.Head == s.Tail {
		s.Phase = jobFinish
		return nil
	}
	s.Head++
	s.Current = jobTask{}
	key := paged.Key{Space: paged.Work, Owner: frontier, Seq: s.Head}
	if err := readJSON(s.v, key, &s.Current); err != nil {
		return err
	}
	if err := s.tx.Batch().Delete(key); err != nil {
		return err
	}
	k, err := store.PagedData(s.v, store.Jobs, s.Current.ID)
	if err != nil {
		return err
	}
	mark := paged.Key{Space: paged.Work, Owner: visited, Seq: k.Seq}
	if row, err := s.v.Seek(mark); err != nil && err != io.EOF {
		return err
	} else if row.Key == mark {
		return nil
	}
	j, err := loadJob(s.v, s.Current.ID)
	if err != nil {
		return err
	}
	wasTerminal := j.State.Terminal()
	if s.Current.Resolve && j.Parent == "" {
		note, err := s.resolve(&j.Job, false)
		if err != nil || note == "" {
			return err
		}
		if err := s.persist(*j, "", note, nil); err != nil {
			return err
		}
	} else if s.Current.Resolve {
		parent, err := loadJob(s.v, s.Current.Parent)
		if err != nil {
			return err
		}
		before := j.State
		note := s.inherit(&j.Job, &parent.Job)
		if note == "" {
			return nil
		}
		if err := s.persist(*j, before, note, nil); err != nil {
			return err
		}
	} else {
		changed, err := s.control(j)
		if err != nil || !changed {
			return err
		}
	}
	if err := putJSON(s.tx.Batch(), mark, true); err != nil {
		return err
	}
	if wasTerminal {
		// A first acknowledgement on a finished job only records its time.
		return nil
	}
	s.Phase = jobChildren
	if j.ID == s.Selected && j.Parent != "" && j.State.Terminal() {
		s.Phase = jobSettle
		s.Current = jobTask{ID: j.Parent, Resolve: true}
	}
	s.Child = 0
	s.After = paged.Key{}
	return nil
}

// A direct piece cancellation can finish the parent or release an
// edge on just that piece. Fold at most the 256 declared sibling
// outcomes, one per checkpoint. No sibling input or output is copied.
type pieceSummary struct {
	Piece              string
	State              contract.JobState
	Ran                bool
	Diagnostic, Reason string
	Hold               *contract.Hold
}

func (s *jobStep) settle() error {
	parent, err := loadJob(s.v, s.Current.ID)
	if err != nil {
		return err
	}
	if s.Child < uint64(len(parent.Children)) {
		child, err := loadJob(s.v, parent.Children[s.Child])
		if err != nil {
			return err
		}
		s.Siblings = append(s.Siblings, pieceSummary{child.Piece, child.State, child.Attempt > 0, child.Diagnostic, child.Reason, child.LastHold})
		s.Child++
		return nil
	}
	q := s.local(&parent.Job)
	tally := newAccepted()
	for i, summary := range s.Siblings {
		j := &store.Job{ID: parent.Children[i], Piece: summary.Piece, State: summary.State, Diagnostic: summary.Diagnostic, Reason: summary.Reason, LastHold: summary.Hold}
		if !j.State.Terminal() {
			q.jobs[j.ID] = j
			continue
		}
		tally.count(j)
		tally.ran = tally.ran || summary.Ran
	}
	q.pieces = map[string]accepted{parent.ID: tally}
	s.Siblings = nil
	before := parent.State
	w, err := q.stage(func(w *txn) error {
		q.settleParent(w, parent.ID)
		return nil
	})
	if err != nil {
		return err
	}
	parent.Job = *w.jobs[parent.ID]
	if err := s.persist(*parent, before, w.notes[parent.ID], nil); err != nil {
		return err
	}
	s.retain(w.see)
	s.Phase = jobDependents
	s.After, err = s.jobKey(edges, parent.ID)
	return err
}

func (s *jobStep) children() error {
	j, err := loadJob(s.v, s.Current.ID)
	if err != nil {
		return err
	}
	if s.Child < uint64(len(j.Children)) {
		task := jobTask{ID: j.Children[s.Child], Parent: j.ID, Resolve: s.Current.Resolve}
		s.Child++
		return s.enqueue(task)
	}
	s.Phase = jobDequeue
	if j.CancelledAt != nil || j.State.Terminal() {
		s.Phase = jobDependents
		s.After, err = s.jobKey(edges, j.ID)
		return err
	}
	return nil
}

func (s *jobStep) dependents() error {
	r, err := s.v.Next(s.After)
	if err != nil && err != io.EOF {
		return err
	}
	if err == nil && r.Space == paged.Work && r.Owner == edges && r.Seq == s.After.Seq {
		s.After = r.Key
		var task jobTask
		if err := readJSON(s.v, r.Key, &task); err != nil {
			return err
		}
		if task.Upstream == s.Current.ID {
			task.Resolve = s.Current.Resolve
			return s.enqueue(task)
		}
		return nil
	}
	s.Phase = jobDequeue
	j, err := loadJob(s.v, s.Current.ID)
	if err != nil {
		return err
	}
	if j.State.Terminal() && j.SpecRef != 0 && (j.Parent == "" || j.ID == s.Selected || j.SpecRef >= 1<<63) {
		s.Phase = jobRenew
		s.SpecRef = j.SpecRef
		s.After = paged.Key{Space: paged.Manifest, Owner: j.SpecRef}
	}
	return nil
}

func (s *jobStep) renew() error {
	r, err := s.v.Next(s.After)
	if err == io.EOF || err == nil && (r.Space != paged.Manifest || r.Owner != s.SpecRef) {
		s.Phase = jobDequeue
		return nil
	}
	if err != nil {
		return err
	}
	s.After = r.Key
	var file store.ManifestFile
	if err := readJSON(s.v, r.Key, &file); err != nil {
		return err
	}
	return s.see(file.Ref)
}

// Run the existing transitions on one detached job. The paged frontier
// owns family and consumer traversal. No transition here can recurse into
// another job or access a live queue, file store or worker.
func (s *jobStep) local(j *store.Job) *Queue {
	return &Queue{cfg: Config{FileRetention: DefaultFileRetention}, clock: contract.NewFakeClock(s.now), jobs: map[string]*store.Job{j.ID: j}, attempts: map[string]*store.Attempt{}, machines: map[string]*machine{}, usage: map[string]store.Use{}}
}

func (s *jobStep) resolve(j *store.Job, validate bool) (string, error) {
	a := j.Spec.After
	if a == nil || j.State.Terminal() || j.CancelledAt != nil || j.Dependency != nil && j.Dependency.State == "ready" {
		return "", nil
	}
	producer, err := loadJob(s.v, a.Job)
	if err != nil && !errors.Is(err, paged.ErrMissing) {
		return "", err
	}
	rows := map[string]*store.Job{}
	if producer != nil {
		if a.Piece == "" {
			if err := producer.selectOutputs(s.v, a); err != nil {
				return "", err
			}
		}
		rows[a.Job] = &producer.Job
		if a.Piece != "" && producer.Spec.FanOut != nil {
			n := pieceNumber(producer.Spec.FanOut, a.Piece)
			if n > 0 && n <= uint64(len(producer.Children)) {
				child, err := loadJob(s.v, producer.Children[n-1])
				if err != nil {
					return "", err
				}
				if err := child.selectOutputs(s.v, a); err != nil {
					return "", err
				}
				rows[child.ID] = &child.Job
			}
		}
	}
	q := s.local(j)
	w, err := q.stage(func(w *txn) error {
		w.rows = rows
		if validate {
			if err := q.checkProducer(w, j.Spec); err != nil {
				return err
			}
		}
		q.resolve(w, j.ID)
		return nil
	})
	if err != nil || w == nil {
		return "", err
	}
	*j = *w.jobs[j.ID]
	s.retain(w.see)
	return w.notes[j.ID], nil
}

func (s *jobStep) inherit(j, parent *store.Job) string {
	if j.State.Terminal() {
		return ""
	}
	j.Dependency = &contract.DependencyState{State: "blocked"}
	if parent.State.Terminal() {
		j.CancelledAt, j.FinishedAt = &s.now, &s.now
		j.State, j.Reason = contract.StateCancelled, "cancel requested"
		return j.Reason
	}
	if parent.Dependency != nil && parent.Dependency.State == "ready" {
		j.Dependency, j.WaitingSince = parent.Dependency, s.now
		new(Queue).markReady(&txn{now: s.now}, j)
		return "upstream ready"
	}
	return ""
}

func (s *jobStep) control(row *pagedJob) (bool, error) {
	task := s.Current
	j := row.Job
	children, parent := j.Children, j.Parent
	j.Children, j.Parent = nil, ""
	before := j.State
	q := s.local(&j)
	var current *store.Attempt
	if j.Attempt != 0 {
		if err := s.loadAttempts(q, &j); err != nil {
			return false, err
		}
		current = q.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})]
	}
	var family familyState
	if len(children) > 0 {
		key, err := s.jobKey(familyStatus, j.ID)
		if err != nil {
			return false, err
		}
		if err := readJSON(s.v, key, &family); err != nil && !errors.Is(err, paged.ErrMissing) {
			return false, err
		}
		if !family.Held {
			j.PiecesRan = j.PiecesRan || family.Ran
		}
	}
	var w *txn
	d := decision{queueView: queueView{Queue: q}, change: func(fn func(*txn) error) error {
		var err error
		w, err = q.stage(fn)
		return err
	}}
	var err error
	if task.Parent != "" && (s.req.op == command.Pause || s.req.op == command.Resume) {
		p, err := loadJob(s.v, task.Parent)
		if err != nil {
			return false, err
		}
		w, err = q.stage(func(w *txn) error {
			if s.req.op == command.Pause && j.State == contract.StateQueued {
				q.pause(w, w.edit(&j), *store.PieceHold(&p.Job))
			}
			if s.req.op == command.Resume && j.State == contract.StatePaused && j.Pause != nil && j.Pause.Parent == p.ID {
				q.resume(w, w.edit(&j))
			}
			return nil
		})
		if err != nil {
			return false, err
		}
	} else {
		switch s.req.op {
		case command.Pause:
			_, err = d.pauseJob(j.ID, s.req.value.(contract.PauseJobRequest))
		case command.Resume:
			_, err = d.resumeJob(j.ID, s.req.value.(contract.ResumeJobRequest))
		case command.Cancel, command.CancelKey:
			if task.Parent != "" && j.State.Terminal() {
				return false, nil
			}
			_, err = d.cancelJob(&j)
		default:
			return false, command.ErrFormat
		}
	}
	if err != nil {
		return false, err
	}
	var note string
	if w != nil {
		j = *w.jobs[j.ID]
		note = w.notes[j.ID]
		if task.Upstream != "" {
			j.Diagnostic = "upstream_cancelled"
		}
		if family.Held && j.CancelledAt != nil && !before.Terminal() {
			note = "cancel requested"
			j.State, j.FinishedAt, j.Reason = before, nil, row.Reason
		}
	}
	j.Children, j.Parent = children, parent
	row.Job = j
	if task.ID == s.Selected {
		if s.req.op == command.Cancel || s.req.op == command.CancelKey {
			if w != nil {
				for id, a := range w.attempts {
					if !a.Live() {
						delete(q.attempts, id)
					}
				}
			}
			ack := q.cancellation(&j)
			if family.Held {
				*ack.Release = "pending"
			}
			s.Result, _ = json.Marshal(ack)
		} else {
			s.Result, _ = json.Marshal(j.ID)
		}
	}
	if w == nil {
		return false, nil
	}
	if err := s.persist(*row, before, note, current); err != nil {
		return false, err
	}
	return true, s.sideEffects(w)
}

func (s *jobStep) loadAttempts(q *Queue, j *store.Job) error {
	key, err := s.jobKey(activeAttempt, j.ID)
	if err != nil {
		return err
	}
	s.kept = map[string]uint64{}
	for {
		r, err := s.v.Next(key)
		if err == io.EOF || err == nil && (r.Space != key.Space || r.Owner != key.Owner || r.Seq != key.Seq) {
			break
		}
		if err != nil {
			return err
		}
		key = r.Key
		var a store.PagedAttempt
		if err := readJSON(s.v, key, &a); err != nil {
			return err
		}
		id := store.AttemptID(a.Ref)
		q.attempts[id] = &a.Attempt
		s.kept[id] = a.KeptRef
	}
	var use store.Use
	if ok, err := pagedRow(s.v, store.Usage, j.Spec.Project, &use); err != nil {
		return err
	} else if ok {
		q.usage[j.Spec.Project] = use
	}
	return nil
}

func (s *jobStep) sideEffects(w *txn) error {
	for _, id := range slices.Sorted(maps.Keys(w.attempts)) {
		a := w.attempts[id]
		live := int64(0)
		if a.Live() {
			live = 1
		}
		if err := writeRow(s.tx, store.Attempts, id, store.PagedAttempt{Attempt: *a, KeptRef: s.kept[id]}, a.Ref.Job, live); err != nil {
			return err
		}
	}
	for _, project := range slices.Sorted(maps.Keys(w.usage)) {
		if err := writeRow(s.tx, store.Usage, project, w.usage[project]); err != nil {
			return err
		}
	}
	for _, o := range w.obs {
		raw, err := json.Marshal(o)
		if err != nil {
			return err
		}
		if _, err := s.tx.Append(store.Observations, int64(len(raw)), bytes.NewReader(raw), o.At.UnixNano()); err != nil {
			return err
		}
	}
	s.retain(w.see)
	return nil
}

func (s *jobStep) retain(refs []contract.FileRef) {
	slices.SortFunc(refs, func(a, b contract.FileRef) int {
		return cmp.Or(strings.Compare(a.SHA256, b.SHA256), cmp.Compare(a.SizeBytes, b.SizeBytes))
	})
	s.Pending = append(s.Pending, refs...)
}
