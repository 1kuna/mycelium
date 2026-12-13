package core

import (
	"bytes"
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
			s.SelectedRow = row
		}
	}
	if s.req.op == command.Pause || s.req.op == command.Resume {
		return nil
	}
	j, err := loadControl(s.v, id.String())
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
	j, err := loadControl(s.v, a.Ref.Job)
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
	if !s.Selection.Active && s.Grants.After == (paged.Key{}) {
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
	j, err := loadControl(s.v, s.Current.ID)
	if err != nil {
		return err
	}
	wasTerminal := j.State.Terminal()
	if s.Current.Resolve && j.Parent == "" {
		note, err := s.resolve(j, false)
		if err != nil || s.Selection.Active || note == "" {
			return err
		}
		if err := s.persist(*j, "", note, nil); err != nil {
			return err
		}
	} else if s.Current.Resolve {
		parent, err := loadControl(s.v, s.Current.Parent)
		if err != nil {
			return err
		}
		before := j.State
		note := s.inherit(&j.Job, &parent.Job)
		j.DependencyRef = parent.DependencyRef
		if note == "" {
			return nil
		}
		if err := s.persist(*j, before, note, nil); err != nil {
			return err
		}
	} else {
		if j.Attempt != 0 {
			done, err := s.nextGrant(j)
			if err != nil || !done {
				return err
			}
		}
		changed, err := s.control(j)
		s.Grants = grantCursor{}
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
	s.Child = 0
	s.After = paged.Key{}
	if j.ID == s.Selected && j.Parent != "" && j.State.Terminal() {
		s.Current = jobTask{ID: j.Parent, Resolve: true}
		if err := putJSON(s.tx.Batch(), s.active(), s.Current); err != nil {
			return err
		}
		s.Phase = jobSettle
		return s.beginRenew(j)
	} else if s.Current.Resolve && j.Parent == "" && j.DependencyRef != 0 && !j.State.Terminal() {
		s.startAttach(j.DependencyRef)
	}
	return nil
}

// Keep immutable versions for rendering the failure report. The state
// decision needs only a count and two bits regardless of the size of any
// hold, diagnostic or per-piece input.
type settlement struct {
	Pending, Ran, Reporting bool
	Failed                  uint16
}

func (s *jobStep) settle() error {
	parent, err := loadControl(s.v, s.Current.ID)
	if err != nil {
		return err
	}
	if s.Child < uint64(len(parent.Children)) {
		child, err := loadControl(s.v, parent.Children[s.Child])
		if err != nil {
			return err
		}
		s.Child++
		if !s.Family.Reporting {
			s.Family.Pending = s.Family.Pending || !child.State.Terminal()
			s.Family.Ran = s.Family.Ran || child.Attempt > 0
			if child.State != contract.StateSucceeded {
				s.Family.Failed++
			}
			return nil
		}
		if child.State != contract.StateSucceeded {
			key, err := store.PagedData(s.v, store.Jobs, child.ID)
			if err != nil {
				return err
			}
			return s.tx.Batch().Link(paged.Key{Space: paged.Family, Owner: s.f.Sequence + 1, Ordinal: s.Child}, 0, key)
		}
		return nil
	}
	// Only a completed, failed family owns a report. A pending parent
	// must not accumulate obsolete references on every cancellation.
	if !s.Family.Pending && parent.CancelledAt == nil && !s.Family.Reporting {
		s.Family.Reporting = true
		s.Child = 0
		return nil
	}
	before := parent.State
	var note string
	if !s.Family.Pending {
		if s.Family.Failed == 0 {
			return paged.ErrCorrupt
		}
		parent.PiecesRan = s.Family.Ran
		parent.FinishedAt = &s.now
		if parent.CancelledAt != nil {
			parent.State, parent.Reason = contract.StateCancelled, "cancel requested"
			note = parent.Reason
		} else {
			parent.State, parent.Diagnostic = contract.StateFailed, "pieces_failed"
			parent.FamilyRef = s.f.Sequence + 1
		}
	}
	if err := s.persist(*parent, before, note, nil); err != nil {
		return err
	}
	s.Phase = jobDependents
	s.After, err = s.jobKey(edges, parent.ID)
	return err
}

func (s *jobStep) children() error {
	j, err := loadControl(s.v, s.Current.ID)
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
	j, err := loadControl(s.v, s.Current.ID)
	if err != nil {
		return err
	}
	if j.State.Terminal() && (j.Parent == "" || j.ID == s.Selected || j.SpecRef >= 1<<63) {
		return s.beginRenew(j)
	}
	return nil
}

// Before settling a direct cancellation, renew every holder on the
// piece. A migrated piece has an independent checkpoint and manifest.
func (s *jobStep) beginRenew(j *pagedJob) error {
	if j.Attempt != 0 {
		k, err := s.jobKey(activeAttempt, j.ID)
		if err != nil {
			return err
		}
		s.KeptAfter = k
	}
	if j.SpecRef == 0 && j.DependencyRef == 0 && s.KeptAfter == (paged.Key{}) {
		return nil
	}
	s.ResumePhase, s.Phase = s.Phase, jobRenew
	s.DependencyRef = j.DependencyRef
	s.PieceNumber = j.PieceNumber
	s.After = paged.Key{Space: paged.Manifest, Owner: j.SpecRef}
	return nil
}

func (s *jobStep) renew() error {
	if s.After.Space == paged.Work {
		r, err := s.v.Next(s.KeptAfter)
		if err == io.EOF || err == nil && (r.Space != paged.Work || r.Owner != activeAttempt || r.Seq != s.KeptAfter.Seq) {
			s.KeptAfter, s.After, s.Phase = paged.Key{}, paged.Key{}, s.ResumePhase
			return nil
		}
		if err != nil {
			return err
		}
		var a store.PagedAttempt
		if err := readJSON(s.v, r.Key, &a); err != nil {
			return err
		}
		s.KeptAfter = r.Key
		s.After = paged.Key{Space: paged.Attempt, Owner: a.KeptRef}
		return nil
	}
	r, err := s.v.Next(s.After)
	if err == io.EOF || err == nil && (r.Space != s.After.Space || r.Owner != s.After.Owner || r.Space == paged.Attempt && r.Seq != 0) {
		if s.After.Space == paged.Manifest && s.After.Owner >= 1<<63 {
			s.After = paged.Key{Space: paged.Output, Owner: s.After.Owner}
		} else if s.After.Space != paged.Dependency && s.After.Space != paged.Attempt && s.DependencyRef != 0 {
			s.After = paged.Key{Space: paged.Dependency, Owner: s.DependencyRef}
		} else if s.KeptAfter != (paged.Key{}) {
			s.After = s.KeptAfter
		} else {
			s.Phase = s.ResumePhase
			s.After = paged.Key{}
		}
		return nil
	}
	if err != nil {
		return err
	}
	if s.After.Space == paged.Manifest && s.PieceNumber != 0 {
		if r.Seq != 0 && r.Seq != s.PieceNumber && r.Seq != 257 {
			s.After = r.Key
			return nil
		}
		if r.Seq == 0 {
			shadow := paged.Key{Space: paged.Shadow, Owner: r.Owner, Seq: s.PieceNumber, Ordinal: r.Ordinal}
			found, err := s.v.Seek(shadow)
			if err != nil && err != io.EOF {
				return err
			}
			if found.Key == shadow {
				s.After = r.Key
				return nil
			}
		}
	}
	// Even one migrated path can exceed a page. Only its ref is
	// needed for retention. Advance the key after verifying the value.
	var file store.ManifestFile
	if _, done, err := s.v.ReadMetadata(r.Key, &s.c.Scan, "Name", &file); err != nil || !done {
		return err
	}
	s.After = r.Key
	return s.see(file.Ref)
}

// Run the existing transitions on one detached job. The paged frontier
// owns family and consumer traversal. No transition here can recurse into
// another job or access a live queue, file store or worker.
func (s *jobStep) local(j *store.Job) *Queue {
	return &Queue{cfg: Config{FileRetention: DefaultFileRetention}, clock: contract.NewFakeClock(s.now), jobs: map[string]*store.Job{j.ID: j}, attempts: map[string]*store.Attempt{}, machines: map[string]*machine{}, usage: map[string]store.Use{}}
}

func (s *jobStep) resolve(j *pagedJob, validate bool) (string, error) {
	a := j.Spec.After
	if a == nil || j.State.Terminal() || j.CancelledAt != nil || j.Dependency != nil && j.Dependency.State == "ready" {
		return "", nil
	}
	producer, err := loadControl(s.v, a.Job)
	if err != nil && !errors.Is(err, paged.ErrMissing) {
		return "", err
	}
	rows := map[string]*store.Job{}
	source := producer
	if producer != nil {
		if validate && producer.ProjectRef != 0 {
			equal, err := producer.projectMatches(s.v, j.Spec.Project)
			if err != nil {
				return "", err
			}
			if equal {
				producer.Spec.Project = j.Spec.Project
			}
		}
		rows[a.Job] = &producer.Job
		if a.Piece != "" && producer.Spec.FanOut != nil {
			source = nil
			n := pieceNumber(producer.Spec.FanOut, a.Piece)
			if n > 0 && n <= uint64(len(producer.Children)) {
				source, err = loadControl(s.v, producer.Children[n-1])
				if err != nil {
					return "", err
				}
				rows[source.ID] = &source.Job
			}
		}
	}
	indexed := producer != nil && (j.SpecRef != 0 || producer.SpecRef != 0 || source != nil && (source.SpecRef != 0 || source.State == contract.StateSucceeded))
	if indexed {
		if !s.Selection.Active {
			s.Selection = selection{Active: true}
			s.DependencyRef = s.f.Sequence + 1
			if !validate {
				k, err := store.PagedData(s.v, store.Jobs, j.ID)
				if err != nil {
					return "", err
				}
				s.DependencyRef = k.Seq
			}
		}
		done, err := s.selectNext(j, producer, source, validate)
		if err != nil || !done {
			return "", err
		}
		// Values have already been selected. Let the shared transition
		// decide waiting, cancellation, expiry and missing-result errors.
		edge := *a
		edge.Outputs = nil
		j.Spec.After = &edge
		defer func() { j.Spec.After = a }()
	}
	var missing *paged.Key
	q := s.local(&j.Job)
	w, err := q.stage(func(w *txn) error {
		w.rows = rows
		if validate {
			if err := q.checkProducer(w, j.Spec); err != nil {
				return err
			}
		}
		if indexed && s.Selection.Missing != 0 {
			name := ""
			if j.SpecRef != 0 {
				missing = &paged.Key{Space: paged.Source, Owner: j.SpecRef, Ordinal: s.Selection.Missing}
			} else {
				name = a.Outputs[slices.Sorted(maps.Keys(a.Outputs))[s.Selection.Missing-1]]
			}
			j.Spec.After.Outputs = map[string]string{"": name}
		}
		q.resolve(w, j.ID)
		return nil
	})
	s.Selection = selection{}
	if err != nil || w == nil {
		return "", err
	}
	j.Job = *w.jobs[j.ID]
	if missing != nil && j.Reason == missingOutput {
		j.Missing = missing
	}
	if indexed && j.Dependency != nil && j.Dependency.State == "ready" {
		j.DependencyRef = s.DependencyRef
	}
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
	if g := &s.Grants; g.After != (paged.Key{}) {
		if g.Current != (paged.Key{}) {
			var a store.PagedAttempt
			if err := readJSON(s.v, g.Current, &a); err != nil {
				return false, err
			}
			current = &a.Attempt
			s.grant = a
			if s.req.op == command.Pause {
				q.attempts[store.AttemptID(a.Ref)] = current
			}
		}
		// Cancellation only needs evidence of one remaining holder to
		// settle the job. Its stop order has already been committed.
		if g.Held != (paged.Key{}) && s.req.op != command.Pause {
			var a store.PagedAttempt
			if err := readJSON(s.v, g.Held, &a); err != nil {
				return false, err
			}
			q.attempts[store.AttemptID(a.Ref)] = &a.Attempt
		}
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
		p, err := loadControl(s.v, task.Parent)
		if err != nil {
			return false, err
		}
		w, err = q.stage(func(w *txn) error {
			if s.req.op == command.Pause && j.State == contract.StateQueued {
				hold := store.PieceHold(&p.Job)
				hold.Reason = s.req.value.(contract.PauseJobRequest).Reason
				q.pause(w, w.edit(&j), *hold)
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
			request := s.req.value.(contract.PauseJobRequest)
			if request.Project != "" && row.ProjectRef != 0 {
				same, err := row.projectMatches(s.v, request.Project)
				if err != nil {
					return false, err
				}
				if same {
					j.Spec.Project = request.Project
				}
			}
			_, err = d.pauseJob(j.ID, request)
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
	if row.ProjectRef != 0 {
		j.Spec.Project = ""
	}
	row.Job = j
	if task.ID == s.Selected {
		if s.req.op == command.Cancel || s.req.op == command.CancelKey {
			s.ReplyProject = row.ProjectRef
			ack := q.cancellation(&j)
			if family.Held {
				*ack.Release = "pending"
			}
			if err := s.reply(ack); err != nil {
				return false, err
			}
		} else {
			if err := s.reply(j.ID); err != nil {
				return false, err
			}
		}
	}
	if w == nil {
		return false, nil
	}
	if err := s.persist(*row, before, note, current); err != nil {
		return false, err
	}
	if s.req.op == command.Pause {
		return true, s.sideEffects(w)
	}
	return true, nil
}

type grantCursor struct {
	After, Current, Held paged.Key
}

// A job can have arbitrarily many older attempts still awaiting proof of
// release. Keep one witness for settlement and the current grant for the
// ledger. Charge each attempt, observation and usage edit to its own step.
func (s *jobStep) nextGrant(row *pagedJob) (bool, error) {
	if s.Grants.After == (paged.Key{}) {
		key, err := s.jobKey(activeAttempt, row.ID)
		if err != nil {
			return false, err
		}
		s.Grants = grantCursor{After: key}
	}
	g := &s.Grants
	r, err := s.v.Next(g.After)
	if err == io.EOF || err == nil && (r.Space != g.After.Space || r.Owner != g.After.Owner || r.Seq != g.After.Seq) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	var a store.PagedAttempt
	if err := readJSON(s.v, r.Key, &a); err != nil {
		return false, err
	}
	if a.Ref.Attempt == row.Attempt {
		g.Current = r.Key
	}
	if s.req.op == command.Pause || s.req.op == command.Resume || row.State.Terminal() || row.CancelledAt != nil {
		g.After, g.Held = r.Key, r.Key
		return false, nil
	}
	j := row.Job
	j.Parent, j.Children, j.CancelledAt = "", nil, &s.now
	q := s.local(&j)
	id := store.AttemptID(a.Ref)
	q.attempts[id] = &a.Attempt
	s.grant = a
	var use store.Use
	if row.ProjectRef != 0 {
		s.usageKey = store.ProjectKey(row.ProjectRef, false)
		n, done, err := store.FindID(s.v, store.Usage, s.usageKey, s.c)
		if err != nil || !done {
			return false, err
		}
		s.c.After = paged.Key{}
		s.usageRow = n
		if n != 0 {
			if err := readJSON(s.v, store.Column(store.Usage, n, "data"), &use); err != nil {
				return false, err
			}
		}
	} else if _, err := pagedRow(s.v, store.Usage, j.Spec.Project, &use); err != nil {
		return false, err
	}
	q.usage[j.Spec.Project] = use
	g.After = r.Key
	w, err := q.stage(func(w *txn) error {
		q.cancelAttempt(w, w.attempt(id))
		return nil
	})
	if err != nil {
		return false, err
	}
	// The complete set of holders decides settlement and file retention
	// in control, even when this individual grant was unsent.
	w.see = nil
	if err := s.sideEffects(w); err != nil {
		return false, err
	}
	if w.attempts[id].Live() {
		g.Held, err = store.PagedData(s.v, store.Attempts, id)
	}
	return false, err
}

func (s *jobStep) sideEffects(w *txn) error {
	for _, id := range slices.Sorted(maps.Keys(w.attempts)) {
		s.grant.Attempt = *w.attempts[id]
		if err := s.tx.PutAttempt(&s.grant); err != nil {
			return err
		}
	}
	for _, project := range slices.Sorted(maps.Keys(w.usage)) {
		// A detached attempt stores a cardinality in place of device names.
		// This stage owns exactly one grant and its usage observation.
		a := s.grant
		seconds := a.EndedAt.Sub(*a.StartedAt).Seconds() * float64(max(1, a.DeviceCount))
		use := chargeSlots(w.q.usage[project], w.now, *a.EndedAt, seconds)
		if s.usageKey != (paged.Key{}) {
			if err := s.tx.PutUsage(s.usageRow, s.usageKey, use); err != nil {
				return err
			}
		} else if err := writeRow(s.tx, store.Usage, project, use); err != nil {
			return err
		}
	}
	for _, o := range w.obs {
		o.Work = ""
		raw, err := json.Marshal(pagedObservation{Observation: o, GrantRef: s.grant.KeptRef})
		if err != nil {
			return err
		}
		if _, err := s.tx.Append(store.Observations, int64(len(raw)), bytes.NewReader(raw), o.At.UnixNano()); err != nil {
			return err
		}
	}
	return nil
}
