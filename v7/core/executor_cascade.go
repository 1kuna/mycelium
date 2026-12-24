package core

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// Reference the producer's immutable row ordinal. Job IDs are
// byte-checked by PagedData before selecting a private index.
func (s *jobStep) jobKey(owner uint64, id string) (paged.Key, error) {
	row, err := store.PagedData(s.v, store.Jobs, id)
	return paged.Key{Space: paged.Work, Owner: owner, Seq: row.Seq}, err
}

func (s *jobStep) push(t jobTask) error {
	s.Head++
	return putJSON(s.tx.Batch(), paged.Key{Space: paged.Work, Owner: frontier, Seq: s.Head}, t)
}

func (s *jobStep) jobView(id string) (*store.Job, error) {
	if id == "" {
		return nil, nil
	}
	j, err := loadControl(s.v, id)
	if err != nil {
		return nil, err
	}
	return &j.Job, nil
}

// Job IDs are the hex encodings of eight bytes. Complementing that
// number walks the index in reverse ID order, ready to push on the stack.
func (s *jobStep) indexID(key paged.Key, id string) error {
	n, err := strconv.ParseUint(id, 16, 64)
	if err != nil || len(id) != 16 {
		return paged.ErrCorrupt
	}
	key.Ordinal = ^n
	return putJSON(s.tx.Batch(), key, id)
}

func (s *jobStep) nextCandidate(t *jobTask, j *store.Job) (*store.Job, error) {
	producer := j.ID
	if j.Parent != "" && !pipelineTask(j) {
		producer = j.Parent
	}
	key, err := s.jobKey(edges, producer)
	if err != nil {
		return nil, err
	}
	key.Ordinal = t.Offset
	r, err := s.v.Seek(key)
	if err == io.EOF || err == nil && (r.Space != key.Space || r.Owner != key.Owner || r.Seq != key.Seq) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var id string
	if err := readJSON(s.v, r.Key, &id); err != nil {
		return nil, err
	}
	t.Offset = r.Ordinal + 1
	t.Last = t.Offset == 0
	return s.jobView(id)
}

func (s *jobStep) dequeue() error {
	if s.Head == 0 {
		s.Phase = jobFlush
		return nil
	}
	var t jobTask
	key := paged.Key{Space: paged.Work, Owner: frontier, Seq: s.Head}
	if err := readJSON(s.v, key, &t); err != nil {
		return err
	}
	s.Head--
	if err := t.advance(s); err != nil {
		return err
	}
	for _, next := range s.pending {
		if err := s.push(next); err != nil {
			return err
		}
	}
	return nil
}

// A family fold is updated when a live piece settles. The backing rows
// for reports are read only once, when the final failure is known.
type familyState struct {
	Ran, Held    bool
	Live, Failed uint16
}

func (s *jobStep) family(id string) (familyState, paged.Key, error) {
	key, err := s.jobKey(familyStatus, id)
	var f familyState
	if err == nil {
		err = readJSON(s.v, key, &f)
		if errors.Is(err, paged.ErrMissing) {
			err = nil
			if s.Finished {
				// Pieces finished at base were folded from the index, not walked.
				var ok bool
				ok, err = s.req.finished.at(s.req.base, func(x *finishedState) error {
					f = x.families[id]
					return nil
				})
				if err == nil && !ok {
					err = shared.ErrUnavailable
				}
			}
		}
	}
	return f, key, err
}

func (s *jobStep) countPiece(j *store.Job, before jobVersion) error {
	if j.Parent == "" || before.State != "" && before.State.Terminal() == j.State.Terminal() {
		return nil
	}
	f, key, err := s.family(j.Parent)
	if errors.Is(err, paged.ErrMissing) && j.State.Terminal() {
		// Retention removes a finished parent before its pieces, so
		// there is no family left to count this piece in.
		return nil
	}
	if err != nil {
		return err
	}
	f.Ran = f.Ran || j.Attempt != 0
	if before.State != "" && !before.State.Terminal() {
		f.Live--
	}
	if !j.State.Terminal() {
		f.Live++
	} else if j.State != contract.StateSucceeded {
		f.Failed++
	}
	return putJSON(s.tx.Batch(), key, f)
}

// indexLive walks only jobs live at base or created since, one row per
// step in row order like the full walk, so a step stays inside its budget.
// Finished jobs never change; family() folds their pieces from the index.
// It reports whether it handled the step and whether rows remain.
func (s *jobStep) indexLive() (handled, more bool, err error) {
	if !s.Finished && (s.After != (paged.Key{}) || s.req.key != "" || !s.req.workerCommand() || s.req.finished == nil) {
		return false, false, nil
	}
	var next int64
	found := false
	consider := func(row int64) {
		if row > s.LiveAfter && (!found || row < next) {
			next, found = row, true
		}
	}
	ok, err := s.req.finished.at(s.req.base, func(f *finishedState) error {
		// A job live in this decision's view was live at base or is new.
		for row := range f.live {
			consider(row)
		}
		for after := f.after; ; {
			row, more, err := store.NextRow(s.v, store.Jobs, after)
			if err != nil || !more {
				return err
			}
			consider(row)
			after = store.AfterRow(store.Jobs, row)
		}
	})
	if err != nil {
		return true, false, err
	}
	if !ok {
		if s.Finished || s.req.control != nil {
			return true, false, shared.ErrUnavailable
		}
		return false, false, nil
	}
	s.Finished = true
	if !found {
		s.LiveAfter = 0
		return true, false, nil
	}
	s.LiveAfter = next
	return true, true, s.indexRow(next)
}

// These controls use the walk only to resolve an ID. A complete ID wins over
// any longer match, so look it up instead of reading every job in the writer.
func (s *jobStep) indexExact() (bool, error) {
	switch s.req.op {
	case command.Pause, command.Resume, command.Reprioritize:
	default:
		return false, nil
	}
	if s.After != (paged.Key{}) {
		return false, nil
	}
	key, err := store.PagedData(s.v, store.Jobs, s.req.key)
	if errors.Is(err, paged.ErrMissing) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	s.Selected, s.SelectedRow = s.req.key, store.RowNumber(key)
	return true, nil
}

func (s *jobStep) index() error {
	row, more := int64(0), false
	if handled, rest, err := s.indexLive(); err != nil {
		return err
	} else if handled {
		if rest {
			return nil
		}
	} else if exact, err := s.indexExact(); err != nil {
		return err
	} else if !exact {
		if row, more, err = store.NextRow(s.v, store.Jobs, s.After); err != nil {
			return err
		}
	}
	if !more {
		s.After = paged.Key{}
		if s.req.op == command.ResolveOpened {
			s.Phase = jobRoots
			return nil
		}
		if s.req.workerCommand() {
			s.Phase = jobAttempts
			return nil
		}
		if s.Selected == "" {
			return apiErr(404, contract.CodeJobUnknown, "job is unknown")
		}
		if s.Ambiguous && s.Selected != s.req.key {
			return apiErr(409, contract.CodeJobAmbiguous, "job ID prefix is ambiguous; use a longer ID")
		}
		s.Phase = jobAttempts
		if s.req.op == command.Reprioritize {
			s.Phase = jobPauseProject
		} else if r, ok := s.req.value.(contract.PauseJobRequest); ok && r.Project != "" {
			s.Phase = jobPauseProject
		}
		return s.push(jobTask{ID: s.Selected, Op: controlRoot})
	}
	s.After = store.AfterRow(store.Jobs, row)
	return s.indexRow(row)
}

func (s *jobStep) indexRow(row int64) error {
	var id bytes.Buffer
	if err := store.CopyColumn(s.v, store.Jobs, row, "id", &id); err != nil {
		return err
	}
	if prefix := s.req.key; prefix != "" && strings.HasPrefix(id.String(), prefix) {
		if s.Selected != "" {
			s.Ambiguous = true
		}
		if s.Selected == "" || id.String() == prefix {
			s.SelectedRow = row
		}
	}
	if s.req.op == command.Pause || s.req.op == command.Resume || s.req.op == command.Reprioritize {
		return nil
	}
	j, err := loadControl(s.v, id.String())
	if err != nil {
		return err
	}
	if err := s.countPiece(&j.Job, jobVersion{}); err != nil {
		return err
	}
	if j.State.Terminal() || j.Spec.After == nil {
		return nil
	}
	if s.req.op == command.ResolveOpened && waitingForDependency(&j.Job) {
		if err := s.indexID(paged.Key{Space: paged.Work, Owner: resolveRoots, Seq: 1}, j.ID); err != nil {
			return err
		}
	}
	key, err := s.jobKey(edges, j.Spec.After.Job)
	if errors.Is(err, paged.ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	return s.indexID(key, j.ID)
}

func (s *jobStep) roots() error {
	if s.After == (paged.Key{}) {
		s.After = paged.Key{Space: paged.Work, Owner: resolveRoots}
	}
	r, err := s.v.Next(s.After)
	if err == io.EOF || err == nil && (r.Space != paged.Work || r.Owner != resolveRoots) {
		s.After, s.Phase = paged.Key{}, jobAttempts
		return nil
	}
	if err != nil {
		return err
	}
	s.After = r.Key
	var id string
	if err := readJSON(s.v, r.Key, &id); err != nil {
		return err
	}
	return s.push(jobTask{ID: id, Op: resolveDependency})
}

type grantCursor struct {
	Current, Held paged.Key
}

func (s *jobStep) grants(id string) (grantCursor, paged.Key, error) {
	key, err := s.jobKey(grantStatus, id)
	var g grantCursor
	if err == nil {
		err = readJSON(s.v, key, &g)
		if errors.Is(err, paged.ErrMissing) {
			err = nil
		}
	}
	return g, key, err
}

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
	key.Ordinal = grantOrder(a.Ref.Attempt)
	if err := s.tx.Batch().Link(key, 0, data); err != nil {
		return err
	}
	j, err := loadControl(s.v, a.Ref.Job)
	if err != nil {
		return err
	}
	g, status, err := s.grants(j.ID)
	if err != nil {
		return err
	}
	if !a.Unsent || g.Held == (paged.Key{}) {
		g.Held = key
	}
	if a.Ref.Attempt == j.Attempt {
		g.Current = key
	}
	if err := putJSON(s.tx.Batch(), status, g); err != nil {
		return err
	}
	parent := j.Parent
	if a.PipelineParent != "" {
		parent = a.PipelineParent
	}
	if a.Unsent || parent == "" {
		return nil
	}
	f, key, err := s.family(parent)
	if errors.Is(err, paged.ErrMissing) && a.PipelineParent != "" {
		return nil
	}
	if err != nil {
		return err
	}
	f.Held = true
	return putJSON(s.tx.Batch(), key, f)
}

// Transfer the immutable ranges to file retention in the same decision
// that releases job custody. Only the range owners cross the writer turn.
func (s *jobStep) beginRenew(j *pagedJob, row int64) error {
	s.RenewJob = row
	manifest := paged.Key{Space: paged.Manifest, Owner: j.ManifestOwner()}
	if err := s.queueRenewal(manifest, j.PieceNumber); err != nil {
		return err
	}
	if j.PieceNumber != 0 {
		manifest.Seq = j.PieceNumber
		if err := s.queueRenewal(manifest, j.PieceNumber); err != nil {
			return err
		}
		manifest.Seq = 257 // shared input archives
		if err := s.queueRenewal(manifest, j.PieceNumber); err != nil {
			return err
		}
	}
	save := paged.Key{Space: paged.Checkpoint, Owner: j.CheckpointRef}
	if save.Owner != 0 && j.Checkpoint.Whole() {
		if err := dropFile(s.tx, j.Checkpoint.Marker, s.f.Clock); err != nil {
			return err
		}
		s.DropSave, s.Dropped = save.Owner, 0
		save.Owner = 0
	}
	for _, key := range [...]paged.Key{
		save,
		{Space: paged.Output, Owner: j.outputOwner()},
		{Space: paged.Dependency, Owner: j.DependencyRef},
	} {
		if err := s.queueRenewal(key, j.PieceNumber); err != nil {
			return err
		}
	}
	if j.Attempt == 0 {
		return nil
	}
	key, err := s.jobKey(activeAttempt, j.ID)
	if err != nil {
		return err
	}
	s.KeptAfter = key
	s.ResumePhase, s.Phase = s.Phase, jobRenew
	return nil
}

// dropSaved lets go of one file of a finished job's save.
func (s *jobStep) dropSaved() error {
	files, err := readFileRange(s.v, paged.Key{Space: paged.Checkpoint, Owner: s.DropSave})
	if err != nil {
		return err
	}
	all := refs(files)
	if s.Dropped == uint64(len(all)) {
		s.DropSave = 0
		return nil
	}
	s.Dropped++
	return dropFile(s.tx, all[s.Dropped-1], s.f.Clock)
}

func (s *jobStep) renewKept() error {
	r, err := s.v.Next(s.KeptAfter)
	if err == io.EOF || err == nil && (r.Space != paged.Work || r.Owner != activeAttempt || r.Seq != s.KeptAfter.Seq) {
		s.KeptAfter, s.Phase = paged.Key{}, s.ResumePhase
		return nil
	}
	if err != nil {
		return err
	}
	var attempt store.PagedAttempt
	if err := readJSON(s.v, r.Key, &attempt); err != nil {
		return err
	}
	s.KeptAfter = r.Key
	return s.queueRenewal(paged.Key{Space: paged.Attempt, Owner: attempt.KeptFiles}, 0)
}

// The visited index owns one private copy and one place in first-touch
// order. Revisits update that copy, including a note from a prior frame.
type jobEdit struct {
	ID       string
	Before   jobVersion
	Note     string
	PauseRef uint64
}

func (s *jobStep) save(j pagedJob, before jobVersion, note string) error {
	if err := s.countPiece(&j.Job, before); err != nil {
		return err
	}
	row, err := s.tx.StageJob((*store.PagedJob)(&j))
	if err != nil {
		return err
	}
	key := paged.Key{Space: paged.Work, Owner: visited, Seq: uint64(row)}
	var edit jobEdit
	if err := readJSON(s.v, key, &edit); errors.Is(err, paged.ErrMissing) {
		edit.ID, edit.Before = j.ID, before
		s.Tail++
		if err := putJSON(s.tx.Batch(), paged.Key{Space: paged.Work, Owner: dirtyJobs, Seq: s.Tail}, row); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if note != "" {
		edit.Note = note
	}
	if j.Pause != nil && j.PauseRevision != before.PauseRevision {
		if j.Pause.Parent != "" {
			p, err := loadControl(s.v, j.Pause.Parent)
			if err != nil {
				return err
			}
			edit.PauseRef = p.PauseRef
		}
		if s.req.upload != nil {
			edit.PauseRef = s.f.Sequence + 1
		}
	}
	return putJSON(s.tx.Batch(), key, edit)
}

func (s *jobStep) flush() error {
	if s.Flushed == s.Tail {
		s.Phase = jobUsage
		s.After = paged.Key{Space: paged.Work, Owner: dirtyUsage}
		return nil
	}
	s.Flushed++
	var n int64
	if err := readJSON(s.v, paged.Key{Space: paged.Work, Owner: dirtyJobs, Seq: s.Flushed}, &n); err != nil {
		return err
	}
	var edit jobEdit
	if err := readJSON(s.v, paged.Key{Space: paged.Work, Owner: visited, Seq: uint64(n)}, &edit); err != nil {
		return err
	}
	j, err := loadControl(s.v, edit.ID)
	if err != nil {
		return err
	}
	var current *store.Attempt
	if j.Attempt != 0 {
		g, _, err := s.grants(j.ID)
		if err != nil {
			return err
		}
		if g.Current != (paged.Key{}) {
			if err := readJSON(s.v, g.Current, &s.grant); err != nil {
				return err
			}
			current = &s.grant.Attempt
		}
	}
	if err := s.persist(*j, edit.Before, edit.Note, current, edit.PauseRef); err != nil {
		return err
	}
	if !j.State.Terminal() || edit.Before.State.Terminal() {
		return nil
	}
	if j.FamilyRef != 0 {
		s.Phase, s.Child = jobReport, 0
	}
	// New pieces share a manifest with the parent. A direct piece
	// transition must renew just the effective overlay.
	if !isSubmission(s.req.op) && (j.Parent == "" || j.ID == s.Selected || j.SpecRef >= 1<<63 || s.req.workerCommand()) {
		return s.beginRenew(j, n)
	}
	return nil
}

func (s *jobStep) report() error {
	var n int64
	if err := readJSON(s.v, paged.Key{Space: paged.Work, Owner: dirtyJobs, Seq: s.Flushed}, &n); err != nil {
		return err
	}
	var p pagedJob
	if err := readJSON(s.v, store.Column(store.Jobs, n, "data"), &p); err != nil {
		return err
	}
	if s.Child >= uint64(len(p.Children)) {
		s.Phase, s.Child = jobFlush, 0
		return nil
	}
	id := p.Children[s.Child]
	s.Child++
	child, err := loadControl(s.v, id)
	if err != nil || child.State == contract.StateSucceeded {
		return err
	}
	key, err := store.PagedData(s.v, store.Jobs, id)
	if err != nil {
		return err
	}
	if child.SpecRef >= 1<<63 {
		projection := paged.Key{Space: paged.JobSpec, Owner: child.SpecRef, Seq: 1}
		if r, err := s.v.Seek(projection); err != nil && err != io.EOF {
			return err
		} else if r.Key == projection {
			key = projection
		}
	}
	return s.tx.Batch().Link(paged.Key{Space: paged.Family, Owner: p.FamilyRef, Ordinal: s.Child}, 0, key)
}

func (s *jobStep) flushUsage() error {
	r, err := s.v.Next(s.After)
	if err == io.EOF || err == nil && (r.Space != paged.Work || r.Owner != dirtyUsage) {
		s.After = paged.Key{}
		s.Phase = jobReply
		return nil
	}
	if err != nil {
		return err
	}
	s.After = r.Key
	return s.tx.RecordUsage(int64(r.Seq))
}

func (s *jobStep) controlReply() error {
	s.Phase = jobFinish
	if s.req.op == command.Checkin && len(s.req.custodyBase.report.Environments) != 0 {
		s.c.Phase = custodyRelease
		s.c.After = paged.Key{Space: paged.Demand}
		return nil
	}
	if s.req.workerCommand() || s.req.op == command.ResolveOpened {
		return nil
	}
	switch s.req.op {
	case command.Submit, command.SubmitNotify, command.QueueReplicas:
		s.Phase = jobManifest
		return nil
	case command.Pause, command.Resume, command.Reprioritize:
		return s.reply(s.Selected)
	}
	j, err := loadControl(s.v, s.Selected)
	if err != nil {
		return err
	}
	f, _, err := s.family(j.ID)
	if err != nil {
		return err
	}
	g, _, err := s.grants(j.ID)
	if err != nil {
		return err
	}
	s.ReplyProject = j.ProjectRef
	held := f.Held || g.Held != (paged.Key{})
	if pipelineTask(&j.Job) && !held {
		for _, lease := range j.Pipeline.Attempts {
			if lease.DeletedAt != nil {
				continue
			}
			a, ok, err := readAttemptControl(s.v, lease.Replica)
			if err != nil {
				return err
			}
			if ok && a.Live() {
				held = true
				break
			}
		}
	}
	release := releaseStatus(held, f.Ran || j.Attempt != 0 || j.PiecesRan)
	return s.reply(cancellationAck(&j.Job, release))
}

// The detached transaction records its child frames for the same walk.
// Only compact projections enter this queue.
func (s *jobStep) local(j *store.Job) *Queue {
	return &Queue{cfg: Config{FileRetention: DefaultFileRetention}, clock: contract.NewFakeClock(s.now), jobs: map[string]*store.Job{j.ID: j}, attempts: map[string]*store.Attempt{}, machines: map[string]*machine{}, usage: map[string]store.Use{}}
}

func (s *jobStep) stage(q *Queue, fn func(*txn) error) (*txn, error) {
	return q.stage(func(w *txn) error {
		w.frontier = &s.pending
		return fn(w)
	})
}

func (s *jobStep) resolve(j *pagedJob, validate bool) (string, error) {
	a := j.Spec.After
	if !waitingForDependency(&j.Job) {
		return "", nil
	}
	producer, err := loadControl(s.v, a.Job)
	if err != nil && !errors.Is(err, paged.ErrMissing) {
		return "", err
	}
	rows := map[string]*store.Job{}
	source := producer
	if producer != nil {
		if validate && producer.ProjectRef != 0 && s.ProjectMatched {
			producer.Spec.Project = s.req.value.(*submissionInput).spec.Project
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
			if s.req.control != nil {
				if s.req.dependencies == nil {
					s.req.dependencies = map[uint64]contract.FileManifest{}
				}
				s.req.dependencies[s.DependencyRef] = contract.FileManifest{}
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
		if s.Selection.Invalid {
			// Let checkProducer combine undeclared mappings with any
			// piece error in the same order as standalone admission.
			bits, err := s.mappingFailures()
			if err != nil {
				return "", err
			}
			input := s.req.value.(*submissionInput)
			edge.Outputs = make(map[string]string)
			for i, name := range input.mapped {
				if bits[i/8]&(1<<(i%8)) != 0 {
					edge.Outputs[name] = input.submitted.After.Outputs[name]
				}
			}
		}
		j.Spec.After = &edge
		defer func() { j.Spec.After = a }()
	}
	var missing *paged.Key
	q := s.local(&j.Job)
	q.legacyPlacement = !s.req.returned
	w, err := s.stage(q, func(w *txn) error {
		w.rows = rows
		if validate {
			spec := j.Spec
			spec.Project = s.req.value.(*submissionInput).spec.Project
			if err := q.checkProducer(w, spec); err != nil {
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
		w.visit(jobTask{ID: j.ID, Op: resolveDependency})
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
	if indexed && dependencyReady(&j.Job) {
		j.DependencyRef = s.DependencyRef
	}
	return w.notes[j.ID], nil
}

// Reopening a seed starts a new contact history. A registered machine
// has the same initial allowance as Queue.Open. Keep the exact inventory
// by reference for observations instead of decoding it during a stop.
func (s *jobStep) grantContext(q *Queue, a store.PagedAttempt) {
	if a.MachineRow != 0 && q.machines[a.Machine] == nil {
		q.machines[a.Machine] = &machine{}
	}
	a.Attempt.DeviceCount = a.DeviceCount
	q.attempts[store.AttemptID(a.Ref)] = &a.Attempt
	s.grant = a
}

func (s *jobStep) transition(task jobTask) error {
	row, err := loadControl(s.v, task.ID)
	if task.Op == ackPipelineDeletion && errors.Is(err, paged.ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	j := &row.Job
	before := versionOf(j)
	if task.Op == ackPipelineDeletion {
		return s.ackPipelineDeletion(task, row)
	}
	if task.Op == failResidentItems {
		return s.failResidentItems(task, row)
	}
	if task.Op == failResidentItem {
		return s.failResidentItem(task, row, before)
	}
	if task.Op == stopGrant {
		return s.stopGrant(task, row)
	}
	q := s.local(j)
	if row.BuildUntil != nil && j.StartBuildWait != nil {
		q.machines[j.StartBuildWait.Machine] = &machine{rec: store.Machine{Preparations: []*store.Preparation{{ID: j.StartBuildWait.Receipt, ProgressUntil: *row.BuildUntil}}}}
	}
	var parent *pagedJob
	if j.Parent != "" {
		parent, err = loadControl(s.v, j.Parent)
		if err != nil {
			return err
		}
		if !parent.State.Terminal() {
			q.jobs[j.Parent] = &parent.Job
		}
	}
	if task.Op == resolveDependency && (parent == nil || !sharesEdge(&parent.Job)) {
		note, err := s.resolve(row, isSubmission(s.req.op))
		if err != nil {
			return err
		}
		if s.Selection.Active {
			return s.push(task)
		}
		if note == "" {
			return nil
		}
		if row.DependencyRef != 0 && dependencyReady(j) {
			s.startAttach(row.DependencyRef)
		}
		return s.save(*row, before, note)
	}
	if task.Op == inheritPiece && parent != nil {
		q.jobs[j.Parent] = &parent.Job
	}
	if pipelineTask(j) && task.Op == settleCancellation {
		for _, lease := range j.Pipeline.Attempts {
			if lease.DeletedAt != nil {
				continue
			}
			if grant, ok, err := readCustodyAttempt(s.v, lease.Replica); err != nil {
				return err
			} else if ok {
				q.attempts[store.AttemptID(lease.Replica)] = &grant.Attempt
			}
		}
	}
	if j.Attempt != 0 && (task.Op == controlRoot || task.Op == settleCancellation) {
		g, _, err := s.grants(j.ID)
		if err != nil {
			return err
		}
		key := g.Held
		if task.Op == controlRoot && s.req.op == command.Pause {
			key = g.Current
		}
		if key != (paged.Key{}) {
			var a store.PagedAttempt
			if err := readJSON(s.v, key, &a); err != nil {
				return err
			}
			s.grantContext(q, a)
		}
	}
	var w *txn
	if task.Op == controlRoot {
		d := decision{queueView: queueView{Queue: q}, change: func(fn func(*txn) error) error {
			w, err = s.stage(q, fn)
			return err
		}}
		switch s.req.op {
		case command.Pause:
			request := s.req.value.(contract.PauseJobRequest)
			if request.Project != "" && row.ProjectRef != 0 && s.ProjectMatched {
				j.Spec.Project = request.Project
			}
			_, err = d.pauseJob(j.ID, request)
		case command.Reprioritize:
			request := s.req.value.(contract.PriorityRequest)
			if row.ProjectRef != 0 && s.ProjectMatched {
				j.Spec.Project = request.Project
			}
			// Earlier control projections omitted restart permission. Read
			// the immutable declaration only for an explicit low request.
			if request.Priority == "low" && !j.Spec.Resumable && !j.Spec.Preemptible && row.SpecRef != 0 {
				source, loadErr := loadWorkerJob(s.v, j.ID)
				if loadErr != nil {
					return loadErr
				}
				j.Spec.Preemptible = source.Spec.Preemptible
			}
			_, err = d.reprioritize(j.ID, request)
		case command.Resume:
			resume := s.req.value.(resumeInput)
			if recoverableCheckpoint(j) && j.PauseRevision == resume.IfRevision && resume.JobDigest == [32]byte{} {
				return apiErr(409, "job_pause_revision_conflict", "resume requires current file verification")
			}
			_, err = d.resumeJob(j.ID, resume.ResumeJobRequest)
		case command.Cancel, command.CancelKey:
			_, err = d.cancelJob(j)
		case command.WithdrawReplica:
			_, err = d.withdrawReplica(j, s.req.key)
		default:
			return command.ErrFormat
		}
	} else {
		w, err = s.stage(q, func(w *txn) error {
			if task.Op == settlePieces {
				f, _, err := s.family(j.ID)
				if err != nil {
					return err
				}
				w.pieces[j.ID] = accepted{ran: f.Ran}
				w.family = &familyFold{pending: f.Live != 0, failed: f.Failed != 0, report: func(int) (string, []contract.PieceHold) {
					row.FamilyRef = s.f.Sequence + 1
					return "", nil
				}}
			}
			w.visit(task)
			return nil
		})
	}
	if err != nil || w == nil {
		return err
	}
	if err := s.sideEffects(w); err != nil {
		return err
	}
	if w.jobs[j.ID] == nil {
		return nil
	}
	row.Job = *w.jobs[j.ID]
	if row.ProjectRef != 0 {
		row.Spec.Project = ""
	}
	if parent != nil && dependencyReady(j) && parent.DependencyRef != 0 {
		row.DependencyRef = parent.DependencyRef
	}
	if task.Op == settlePieces && j.State == contract.StateSucceeded {
		// A parent owns its original immutable spec. Each newly completed
		// child uses its own completion sequence for its output index.
		if row.SpecRef == 0 {
			return paged.ErrCorrupt
		}
		row.OutputRef = row.SpecRef
		key, err := store.PagedData(s.v, store.Jobs, j.ID)
		if err != nil {
			return err
		}
		s.AggregateRow, s.AggregateFiles = store.RowNumber(key), 0
		s.Phase, s.Child, s.After = jobAggregate, 0, paged.Key{}
	}
	return s.save(*row, before, w.notes[j.ID])
}

// Settle a successful fan-out before walking consumers. Qualify each
// child's immutable name with its piece key. The files themselves never
// enter the parent row or the continuation.
func (s *jobStep) aggregate() error {
	var parent pagedJob
	if err := readJSON(s.v, store.Column(store.Jobs, s.AggregateRow, "data"), &parent); err != nil {
		return err
	}
	if s.Child >= uint64(len(parent.Children)) {
		s.Phase, s.Child, s.After = jobDequeue, 0, paged.Key{}
		return nil
	}
	child, err := loadControl(s.v, parent.Children[s.Child])
	if err != nil {
		return err
	}
	if child.State != contract.StateSucceeded || child.Parent != parent.ID {
		return paged.ErrCorrupt
	}
	owner := child.outputOwner()
	if s.After == (paged.Key{}) {
		s.After = paged.Key{Space: paged.Output, Owner: owner}
	}
	r, err := s.v.Next(s.After)
	if err == io.EOF || err == nil && (r.Space != paged.Output || r.Owner != owner) {
		s.Child++
		s.After = paged.Key{}
		return nil
	}
	if err != nil {
		return err
	}
	var file store.ManifestFile
	if err := readJSON(s.v, r.Key, &file); err != nil {
		return err
	}
	if file.NameRef == nil {
		return paged.ErrCorrupt
	}
	name := paged.Key{Space: paged.Name, Owner: parent.OutputRef, Ordinal: s.AggregateFiles + 1}
	done, err := s.tx.Batch().Compose(s.c, name, paged.Part{Text: child.Piece + "/"}, paged.Part{Key: *file.NameRef})
	if err != nil || !done {
		return err
	}
	record, err := s.v.Seek(name)
	if err != nil || record.Key != name {
		return errors.Join(err, paged.ErrCorrupt)
	}
	file.NameRef = &name
	s.AggregateFiles++
	s.After = r.Key
	key := paged.Key{Space: paged.Output, Owner: parent.OutputRef, Seq: binary.BigEndian.Uint64(record.Digest[:8]), Ordinal: name.Ordinal}
	return putJSON(s.tx.Batch(), key, file)
}

// AttemptID uses decimal text. Give each possible prefix a slot before
// its descendants so the compact index walks 1, 10, 11, ..., 2 just as
// sorted standalone IDs do. Positive attempt numbers have at most 19 digits.
func grantOrder(number int) uint64 {
	var rank uint64
	width := uint64(1_111_111_111_111_111_111)
	for _, digit := range strconv.Itoa(number) {
		rank += 1 + uint64(digit-'0')*width
		width /= 10
	}
	return rank
}

func (s *jobStep) nextAttempt(t *jobTask) (int, error) {
	key, err := s.jobKey(activeAttempt, t.ID)
	if err != nil {
		return 0, err
	}
	key.Ordinal = t.Offset
	r, err := s.v.Next(key)
	if err == io.EOF || err == nil && (r.Space != key.Space || r.Owner != key.Owner || r.Seq != key.Seq) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var a store.PagedAttempt
	if err := readJSON(s.v, r.Key, &a); err != nil {
		return 0, err
	}
	t.Offset = r.Ordinal
	return a.Ref.Attempt, nil
}

func (s *jobStep) stopGrant(task jobTask, row *pagedJob) error {
	key, err := s.jobKey(activeAttempt, task.ID)
	if err != nil {
		return err
	}
	key.Ordinal = grantOrder(task.Attempt)
	var a store.PagedAttempt
	if err := readJSON(s.v, key, &a); err != nil {
		return err
	}
	if a.Ref.Job != task.ID || a.Ref.Attempt != task.Attempt {
		return paged.ErrCorrupt
	}
	j := &row.Job
	q := s.local(j)
	q.legacyPlacement = !s.req.returned
	id := store.AttemptID(a.Ref)
	s.grantContext(q, a)
	// Releasing an unsent grant can immediately settle its job. Supply
	// one other holder, if any, so the shared release sees the same
	// custody as standalone before it schedules the next graph visits.
	var g grantCursor
	var status paged.Key
	if a.Unsent {
		g, status, err = s.grants(j.ID)
		if err != nil {
			return err
		}
		if g.Held != key && g.Held != (paged.Key{}) {
			var other store.PagedAttempt
			if err := readJSON(s.v, g.Held, &other); err != nil {
				return err
			}
			q.attempts[store.AttemptID(other.Ref)] = &other.Attempt
		}
	}
	var use store.Use
	if row.ProjectRef != 0 {
		s.usageKey = store.ProjectKey(row.ProjectRef, false)
		n, done, err := store.FindID(s.v, store.Usage, s.usageKey, s.c)
		if err != nil {
			return err
		}
		if !done {
			return s.push(task)
		}
		s.c.After = paged.Key{}
		s.usageRow = n
		if n != 0 {
			if err := readJSON(s.v, store.Column(store.Usage, n, "data"), &use); err != nil {
				return err
			}
		}
	} else if _, err := pagedRow(s.v, store.Usage, j.Spec.Project, &use); err != nil {
		return err
	}
	q.usage[j.Spec.Project] = use
	w, err := s.stage(q, func(w *txn) error {
		w.visit(task)
		return nil
	})
	if err != nil {
		return err
	}
	if err := s.sideEffects(w); err != nil {
		return err
	}
	data, err := store.PagedData(s.v, store.Attempts, id)
	if err != nil {
		return err
	}
	if err := s.tx.Batch().Link(key, 0, data); err != nil {
		return err
	}
	if g.Held == key && !w.attempts[id].Live() {
		g.Held = paged.Key{}
		if err := putJSON(s.tx.Batch(), status, g); err != nil {
			return err
		}
	}
	if edited := w.jobs[j.ID]; edited != nil {
		before := versionOf(j)
		row.Job = *edited
		return s.save(*row, before, w.notes[j.ID])
	}
	return nil
}

func (s *jobStep) sideEffects(w *txn) error {
	for _, id := range slices.Sorted(maps.Keys(w.attempts)) {
		s.grant.Attempt = *w.attempts[id]
		if err := s.tx.PutAttempt(&s.grant); err != nil {
			return err
		}
	}
	for _, project := range slices.Sorted(maps.Keys(w.usage)) {
		row, err := s.tx.StageUsage(s.usageRow, s.usageKey, project, w.usage[project])
		if err != nil {
			return err
		}
		if err := putJSON(s.tx.Batch(), paged.Key{Space: paged.Work, Owner: dirtyUsage, Seq: uint64(row)}, true); err != nil {
			return err
		}
	}
	for i, o := range w.obs {
		known := s.req.observationRecipes(&o, s.grant, w.observed[i])
		if known && s.grant.KeptRef == 0 {
			if err := appendPaged(s.tx, store.Observations, o, o.At.UnixNano()); err != nil {
				return err
			}
			continue
		}
		if !known {
			if s.req.importedRecipesPending {
				return importedRecipesPending()
			}
			if s.req.importedRecipes != nil {
				return fmt.Errorf("attempt %v has no prepared observation recipes: %w", w.observed[i], paged.ErrCorrupt)
			}
			o.Work = ""
		}
		entry := pagedObservation{Observation: o, GrantRef: s.grant.KeptRef}
		if s.grant.MachineRow != 0 {
			entry.Inventory = true
			src := store.Column(store.Machines, s.grant.MachineRow, "data")
			key := paged.Key{Space: paged.Attempt, Owner: s.grant.KeptRef, Seq: 2}
			if err := s.tx.Batch().Link(key, 0, src); err != nil {
				return err
			}
		}
		raw, err := json.Marshal(entry)
		if err != nil {
			return err
		}
		if _, err := s.tx.Append(store.Observations, int64(len(raw)), bytes.NewReader(raw), o.At.UnixNano()); err != nil {
			return err
		}
	}
	return nil
}
