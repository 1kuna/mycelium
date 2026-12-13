package core

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// The continuation contains a single active job. Frontier entries, visited
// marks and reverse edges are separate private facts. Neither checkpoint
// size nor recursive stack depth depends on the number of descendants.
const (
	jobStart = iota
	jobExtension
	jobNotify
	jobSpec
	jobDefinitions
	jobArchive
	jobCreate
	jobManifest
	jobSelect
	jobReceivers
	jobIndex
	jobAttempts
	jobDequeue
	jobChildren
	jobSettle
	jobDependents
	jobRenew
	jobAttach
	jobFinish
)

const (
	progress = iota + 1
	frontier
	visited
	edges
	familyStatus
	activeAttempt
	selectedFiles
)

var progressKey = paged.Key{Space: paged.Work, Owner: progress}

// Only fixed-width values cross a checkpoint. The frontier, dictionary
// values and response have independent ownership in the private generation.
type jobProgress struct {
	Definition         uint64
	Selection          selection
	Grants             grantCursor
	ResumePhase, Phase uint8
	DependencyRef      uint64
	SelectedRow        int64
	Ambiguous          bool
	Head, Tail         uint64
	Child              uint64
	After              paged.Key
	SpecRef            uint64
	ExtensionRow       int64
	Receivers          [16]int64
	ReceiverCount      uint8
	ReceiverPos        uint8
	DeliveryRow        int64
	LastReceiver       int64
	MoreReceivers      bool
	Files, ArchivePage uint64
	Events             uint64
	PieceNumber        uint64
	ReplyProject       uint64
	KeptAfter          paged.Key
	Family             settlement
}

type jobTask struct {
	ID       string
	Parent   string
	Upstream string
	Resolve  bool
}

type jobStep struct {
	*jobProgress
	req                 *adminCommand
	v                   *paged.View
	tx                  *store.PagedTx
	c                   *paged.Cursor
	f                   command.Facts
	now                 time.Time
	grant               store.PagedAttempt
	usageRow            int64
	usageKey            paged.Key
	Selected, Extension string
	Current             jobTask
}

func (a *adminCommand) jobs(v *paged.View, t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	var state jobProgress
	if err := c.LoadProgram(&state); err != nil {
		return false, err
	}
	step := jobStep{jobProgress: &state, req: a, v: v, tx: t, c: c, f: f, now: time.Unix(0, f.Clock).UTC()}
	if state.Phase == jobFinish {
		for range 32 {
			r, err := v.Next(progressKey)
			if err == io.EOF || err == nil && r.Space != paged.Work {
				if a.op == command.ResolveOpened {
					return true, nil
				}
				if state.ReplyProject != 0 {
					c.After = store.ProjectKey(state.ReplyProject, true)
					c.Phase = receiptProject
					return true, nil
				}
				if err := readJSON(v, progressKey, &a.result); err != nil {
					return false, err
				}
				return true, t.Batch().Delete(progressKey)
			}
			if err != nil {
				return false, err
			}
			if err := t.Batch().Delete(r.Key); err != nil {
				return false, err
			}
		}
	} else {
		if err := step.restore(); err != nil {
			return false, err
		}
		if err := step.advance(); err != nil {
			return false, err
		}
	}
	c.Ordinal++
	return false, c.SaveProgram(state)
}

func (s *jobStep) restore() error {
	if isSubmission(s.req.op) {
		s.Selected = derivedID(s.f.Seed, "job", 0)
		if s.ExtensionRow != 0 {
			var id bytes.Buffer
			if err := store.CopyColumn(s.v, store.Extensions, s.ExtensionRow, "id", &id); err != nil {
				return err
			}
			s.Extension = id.String()
		}
	} else if s.SelectedRow != 0 {
		var id bytes.Buffer
		if err := store.CopyColumn(s.v, store.Jobs, s.SelectedRow, "id", &id); err != nil {
			return err
		}
		s.Selected = id.String()
	}
	if s.Head != 0 && (s.Phase != jobDequeue || s.Selection.Active || s.Grants.After != (paged.Key{})) {
		return readJSON(s.v, s.active(), &s.Current)
	}
	return nil
}

func (s *jobStep) active() paged.Key {
	return paged.Key{Space: paged.Work, Owner: frontier, Seq: s.Head}
}

func (s *jobStep) reply(result any) error {
	return putJSON(s.tx.Batch(), progressKey, result)
}

func (s *jobStep) advance() error {
	switch s.Phase {
	case jobStart:
		return s.start()
	case jobExtension:
		return s.extension()
	case jobNotify:
		return s.notify()
	case jobSpec:
		return s.writeSpec()
	case jobArchive:
		return s.archive()
	case jobDefinitions:
		return s.definitions()
	case jobAttach:
		return s.attach()
	case jobCreate:
		return s.create()
	case jobManifest:
		return s.manifest()
	case jobSelect:
		return s.selectReceivers()
	case jobReceivers:
		return s.receiver()
	case jobIndex:
		return s.index()
	case jobAttempts:
		return s.indexAttempt()
	case jobDequeue:
		return s.dequeue()
	case jobSettle:
		return s.settle()
	case jobChildren:
		return s.children()
	case jobDependents:
		return s.dependents()
	case jobRenew:
		return s.renew()
	}
	return paged.ErrCorrupt
}

// A JSON escape can occupy six bytes. Reserve room for the control
// header, child ids and piece keys on a full fan-out.
func longPause(reason string) bool { return len(reason) > paged.PageSize/24 }

func (j *pagedJob) projectMatches(v *paged.View, project string) (bool, error) {
	if j.ProjectRef == 0 {
		return j.Spec.Project == project, nil
	}
	k := store.ProjectKey(j.ProjectRef, false)
	r, err := v.Seek(k)
	if err != nil || r.Key != k {
		return false, paged.ErrCorrupt
	}
	if r.Size != int64(len(project)) {
		return false, nil
	}
	return v.EqualInput(k, []byte(project))
}

func (s *jobStep) start() error {
	var sub store.Submission
	var input *submissionInput
	switch v := s.req.value.(type) {
	case *submissionInput:
		input = v
		if err := contract.ValidationErrors(v.foldErr, v.keyErr); err != nil {
			return err
		}
		sub.Project, sub.Key = v.submitted.Project, v.submitted.SubmissionKey
	case store.Submission:
		sub = v
	case contract.PauseJobRequest:
		s.Phase = jobIndex
		if longPause(v.Reason) {
			return putJSON(s.tx.Batch(), paged.Key{Space: paged.Pause, Owner: s.f.Sequence + 1}, v.Reason)
		}
		return nil
	default:
		s.Phase = jobIndex
		return nil
	}
	if sub.Key != "" {
		id := store.SubmissionID(sub.Project, sub.Key)
		var old store.Submission
		key, err := store.PagedData(s.v, store.Submissions, id)
		found := err == nil
		if !found && !errors.Is(err, paged.ErrMissing) {
			return err
		}
		if found {
			project, done, err := s.v.ReadMetadata(key, &s.c.Scan, "project", &old)
			if err != nil || !done {
				return err
			}
			if [32]byte(project.Sum(nil)) != sha256.Sum256([]byte(sub.Project)) || old.Key != sub.Key || old.Job == "" && old.CancelledAt == nil {
				return paged.ErrCorrupt
			}
			old.Project = sub.Project
			sub = old
		}
		if sub.Job != "" {
			j, err := loadControl(s.v, sub.Job)
			if err != nil {
				return err
			}
			same, err := j.projectMatches(s.v, sub.Project)
			if err != nil {
				return err
			}
			if !same || j.Spec.SubmissionKey != sub.Key {
				return paged.ErrCorrupt
			}
			if input == nil {
				key, err := store.PagedData(s.v, store.Jobs, sub.Job)
				if err != nil {
					return err
				}
				s.SelectedRow = store.RowNumber(key)
				s.Phase = jobIndex
				return nil
			}
			if sub.CancelledAt == nil && (sub.Legacy != "" && sub.Legacy != input.legacy || sub.Legacy == "" && sub.Fingerprint != input.fp) {
				return apiErr(409, contract.CodeSubmissionConflict, "submission key is already bound to a different job spec")
			}
			s.Phase = jobFinish
			return s.reply(sub.Job)
		}
		if input == nil {
			if !found {
				sub.CancelledAt = &s.now
				if err := writeRow(s.tx, store.Submissions, id, sub); err != nil {
					return err
				}
			}
			release := "not_applicable"
			if len(sub.Project) > store.ProjectInlineLimit {
				s.ReplyProject = s.f.Sequence + 1
				if err := putJSON(s.tx.Batch(), store.ProjectKey(s.ReplyProject, true), sub.Project); err != nil {
					return err
				}
				sub.Project = ""
			}
			s.Phase = jobFinish
			return s.reply(contract.Cancellation{Project: sub.Project, SubmissionKey: &sub.Key, State: "absent", WillNotRun: true, Release: &release, AcknowledgedAt: sub.CancelledAt})
		}
	}
	if err := s.reply(s.Selected); err != nil {
		return err
	}
	if sub.CancelledAt != nil {
		j := store.Job{ID: s.Selected, Spec: contract.Spec{Project: sub.Project, SubmissionKey: sub.Key}, State: contract.StateCancelled, Queued: s.now, CancelledAt: sub.CancelledAt, FinishedAt: &s.now, Reason: "cancelled before submission"}
		if err := s.insert(pagedJob{Job: j}, ""); err != nil {
			return err
		}
		s.Phase = jobFinish
		sub.Job, sub.Fingerprint = s.Selected, input.fp
		return writeRow(s.tx, store.Submissions, store.SubmissionID(sub.Project, sub.Key), sub)
	}
	if input.preflight != nil {
		return input.preflight
	}
	spec := input.spec
	if input.request.QueueReplicas {
		if err := validateReplicas(spec, nil); err != nil {
			return err
		}
	}

	s.Phase = jobNotify
	if spec.Extension != "" || spec.ExtensionDigest != "" {
		s.Phase = jobExtension
	}
	return nil
}

func (s *jobStep) extension() error {
	spec := s.req.value.(*submissionInput).submitted
	name, version, _ := strings.Cut(spec.Extension, "@")
	fields := [][2]string{{"name", name}}
	if version != "" {
		fields = append(fields, [2]string{"version", version})
	}
	if spec.ExtensionDigest != "" {
		fields = [][2]string{{"digest", spec.ExtensionDigest}}
	}
	mask, more, err := store.MatchNext(s.v, store.Extensions, s.c, fields...)
	if err != nil {
		return err
	}
	if more {
		if mask == 1<<len(fields)-1 {
			s.ExtensionRow = store.RowNumber(s.c.After)
		}
		return nil
	}
	if s.ExtensionRow == 0 {
		return fieldErr("extension_unknown", "extension", "extension is not registered")
	}
	s.Phase = jobNotify
	return nil
}

func (s *jobStep) notify() error {
	input := s.req.value.(*submissionInput)
	spec := input.spec
	spec.ExtensionDigest = s.Extension
	if s.Extension == "" {
		if _, err := environment.Variants(spec, nil); err != nil {
			return err
		}
	}
	if target := input.request.NotifyTarget; target != "" {
		r, digest, done, err := scanReceiver(s.v, s.c, spec.Project+"/"+target)
		if err != nil || !done {
			return err
		}
		if digest == "" || r.Event == contract.EventSubmitted {
			return fieldErr(contract.CodeCompletionTargetUnregistered, "notify", "register a completion receiver before submitting")
		}
	}
	// The final receiver page and the immutable input may each occupy
	// half a step. Start the write with a fresh budget.
	s.Phase = jobSpec
	return nil
}

func (s *jobStep) writeSpec() error {
	input := s.req.value.(*submissionInput)
	spec := input.spec
	spec.ExtensionDigest = s.Extension
	raw, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	if spec.FanOut != nil || input.count > 0 || len(input.shared) > 0 || len(input.mapped) > 1 || len(raw) > store.InlineLimit {
		s.SpecRef = s.f.Sequence + 1
		if err := s.tx.Batch().Put(paged.Key{Space: paged.JobSpec, Owner: s.SpecRef}, 0, int64(len(raw)), bytes.NewReader(raw)); err != nil {
			return err
		}
	}
	s.Phase = jobArchive
	return nil
}

func (s *jobStep) archive() error {
	input := s.req.value.(*submissionInput)
	if s.ArchivePage == input.pages {
		s.Phase = jobDefinitions
		return nil
	}
	s.ArchivePage++
	var group uint64
	var raw []byte
	if err := input.files.QueryRow("SELECT g,data FROM archive WHERE n=?", s.ArchivePage).Scan(&group, &raw); err != nil {
		return err
	}
	key := paged.Key{Space: paged.SharedInput, Owner: s.SpecRef, Seq: group, Ordinal: s.ArchivePage}
	return s.tx.Batch().Put(key, 0, int64(len(raw)), bytes.NewReader(raw))
}

// Index one name per checkpoint. A reference to the immutable spec is
// enough to look up a declaration or walk its mappings in canonical order.
func (s *jobStep) definitions() error {
	input := s.req.value.(*submissionInput)
	if s.SpecRef == 0 {
		s.Phase = jobCreate
		return nil
	}
	n := int(s.Definition)
	s.Definition++
	if n < len(input.declared) {
		name := input.declared[n]
		key := store.DeclarationKey(s.SpecRef, name)
		key.Ordinal = uint64(n + 1)
		return s.tx.Batch().Put(key, 0, int64(len(name)), strings.NewReader(name))
	}
	n -= len(input.declared)
	if n < len(input.mapped) {
		name := input.mapped[n]
		return store.PutMapping(s.tx.Batch(), s.SpecRef, uint64(n+1), name, input.submitted.After.Outputs[name])
	}
	n -= len(input.mapped)
	if n < len(input.shared) {
		name := input.shared[n]
		shared := input.submitted.SharedInputs[name]
		if shared.NAS != "" || shared.SHA256 == "" {
			return nil
		}
		key := paged.Key{Space: paged.Manifest, Owner: s.SpecRef, Seq: 257, Ordinal: uint64(n + 1)}
		ref := contract.FileRef{SHA256: shared.SHA256, SizeBytes: shared.SizeBytes}
		if err := putJSON(s.tx.Batch(), key, store.ManifestFile{Name: name, Ref: ref}); err != nil {
			return err
		}
		return s.see(ref)
	}
	s.Phase = jobCreate
	return nil
}

func (s *jobStep) bind() error {
	input := s.req.value.(*submissionInput)
	if input.submitted.SubmissionKey == "" {
		return nil
	}
	sub := store.Submission{Project: input.submitted.Project, Key: input.submitted.SubmissionKey, Job: s.Selected, Fingerprint: input.fp}
	return writeRow(s.tx, store.Submissions, store.SubmissionID(sub.Project, sub.Key), sub)
}

func (s *jobStep) insert(j pagedJob, note string) error {
	if _, err := store.PagedData(s.v, store.Jobs, j.ID); !errors.Is(err, paged.ErrMissing) {
		if err != nil {
			return err
		}
		return command.ErrConflict
	}
	return s.persist(j, "", note, nil)
}

func (s *jobStep) create() error {
	input := s.req.value.(*submissionInput)
	spec := input.spec
	spec.ExtensionDigest = s.Extension
	j := pagedJob{Job: store.Job{ID: derivedID(s.f.Seed, "job", s.Child), Spec: spec, State: contract.StateQueued, Queued: s.now, WaitingSince: s.now}, SpecRef: s.SpecRef, PieceNumber: s.Child}
	if s.SpecRef != 0 {
		j.Spec = store.ControlSpec(spec)
	}
	var pieces []contract.FanOutPiece
	if j.Spec.FanOut != nil {
		pieces = j.Spec.FanOut.Pieces
	}
	var note string
	var err error
	if s.Child == 0 {
		j.Fingerprint, j.Notify = input.fp, input.request.NotifyTarget
		for i := range pieces {
			j.Children = append(j.Children, derivedID(s.f.Seed, "job", uint64(i+1)))
		}
		if spec.After != nil {
			j.Dependency = &contract.DependencyState{State: "blocked"}
			note, err = s.resolve(&j, true)
			if err != nil || s.Selection.Active {
				return err
			}
		}
	} else {
		piece := pieces[s.Child-1]
		j.Spec = pieceSpec(j.Spec, piece)
		j.Parent, j.Piece = s.Selected, piece.Key
		if spec.After != nil {
			parent, err := loadControl(s.v, s.Selected)
			if err != nil {
				return err
			}
			note = s.inherit(&j.Job, &parent.Job)
			j.DependencyRef = parent.DependencyRef
		}
	}
	if len(j.Children) == 0 && spec.After == nil {
		new(Queue).markReady(&txn{now: s.now}, &j.Job)
	}
	if err := s.insert(j, note); err != nil {
		return err
	}
	s.Child++
	if s.Child > uint64(len(pieces)) {
		s.Phase = jobManifest
		s.Child = 0
	}
	if j.Parent == "" && j.DependencyRef != 0 {
		s.startAttach(j.DependencyRef)
	}
	return nil
}

func (s *jobStep) manifest() error {
	input := s.req.value.(*submissionInput)
	if s.Files == input.count {
		s.Phase = jobSelect
		return nil
	}
	name, ref, err := input.file(s.Files + 1)
	if err != nil {
		return err
	}
	s.Files++
	key := paged.Key{Space: paged.Manifest, Owner: s.SpecRef, Ordinal: s.Files}
	if rest, ok := strings.CutPrefix(name, piecePrefix); ok && input.submitted.FanOut != nil {
		piece, dest, _ := strings.Cut(rest, "/")
		key.Seq = pieceNumber(input.submitted.FanOut, piece)
		var shared uint64
		err := input.files.QueryRow("SELECT n FROM ordered WHERE name=?", []byte(dest)).Scan(&shared)
		if err == nil {
			shadow := paged.Key{Space: paged.Shadow, Owner: s.SpecRef, Seq: key.Seq, Ordinal: shared}
			if err := putJSON(s.tx.Batch(), shadow, true); err != nil {
				return err
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		name = dest
	}
	if err := putJSON(s.tx.Batch(), key, store.ManifestFile{Name: name, Ref: ref}); err != nil {
		return err
	}
	return s.see(ref)
}

func (s *jobStep) see(ref contract.FileRef) error {
	if ref.SHA256 == "" {
		return nil
	}
	var file store.File
	ok, err := pagedRow(s.v, store.Files, ref.SHA256, &file)
	if err != nil || ok && !file.Seen.Before(s.now) {
		return err
	}
	return writeRow(s.tx, store.Files, ref.SHA256, store.File{FileRef: ref, Seen: s.now}, s.f.Clock)
}

// Receiver rowids reflect registration order. Keep only the next
// bounded window of IDs in byte order, then resume above its last key.
func (s *jobStep) selectReceivers() error {
	row, more, err := store.NextRow(s.v, store.Receivers, s.After)
	if err != nil {
		return err
	}
	if !more {
		s.Phase = jobReceivers
		s.After = paged.Key{}
		return nil
	}
	key := store.Column(store.Receivers, row, "id")
	advance := func() {
		s.After = store.AfterRow(store.Receivers, row)
		s.ReceiverPos = 0
	}
	if s.ReceiverPos == 0 {
		prefix := s.req.value.(*submissionInput).submitted.Project + "/"
		offset := s.c.Scan.Offset
		var part bytes.Buffer
		done, err := s.v.Reduce(key, &part, &s.c.Scan.ValueScan)
		if err != nil {
			return err
		}
		want := prefix[offset:]
		n := min(len(want), part.Len())
		if string(part.Bytes()[:n]) != want[:n] || done && n != len(want) {
			s.c.Scan = paged.StringScan{}
			advance()
			return nil
		}
		if n < len(want) {
			return nil
		}
		s.c.Scan = paged.StringScan{}
		s.ReceiverPos = 1
	}
	if s.ReceiverPos == 1 {
		if s.LastReceiver != 0 {
			order, done, err := s.v.Compare(key, store.Column(store.Receivers, s.LastReceiver, "id"), s.c)
			if err != nil || !done {
				return err
			}
			if order <= 0 {
				advance()
				return nil
			}
		}
		s.ReceiverPos++
	}
	n := int(s.ReceiverCount)
	i := int(s.ReceiverPos) - 2
	for i < n {
		order, done, err := s.v.Compare(key, store.Column(store.Receivers, s.Receivers[i], "id"), s.c)
		if err != nil || !done {
			return err
		}
		if order < 0 {
			break
		}
		s.ReceiverPos++
		i++
	}
	advance()
	if n == len(s.Receivers) {
		s.MoreReceivers = true
		if i == n {
			return nil
		}
	} else {
		s.ReceiverCount++
	}
	copy(s.Receivers[i+1:], s.Receivers[i:])
	s.Receivers[i] = row
	return nil
}

func (s *jobStep) receiver() error {
	if s.ReceiverCount == 0 {
		if s.MoreReceivers {
			s.Phase = jobSelect
			s.MoreReceivers = false
			return nil
		}
		s.Phase = jobFinish
		return s.bind()
	}
	row := s.Receivers[0]
	advance := func() {
		s.LastReceiver = row
		s.ReceiverCount--
		copy(s.Receivers[:], s.Receivers[1:])
		s.ReceiverPos, s.DeliveryRow = 0, 0
	}
	spec := s.req.value.(*submissionInput).spec
	if s.ReceiverPos == 0 {
		r, _, done, err := readReceiver(s.v, s.c, store.Column(store.Receivers, row, "data"))
		if err != nil || !done {
			return err
		}
		if !r.MatchesSubmission(spec.Class) {
			advance()
			return nil
		}
		s.DeliveryRow, err = s.tx.NewDelivery()
		s.ReceiverPos++
		return err
	}
	done, err := s.submissionDelivery(row, spec)
	if err != nil || !done {
		return err
	}
	advance()
	return s.event(contract.Event{Kind: "submission"})
}

// Both copies of the receiver name in the payload use the same immutable
// escaped string. Generate the surrounding bytes with the public encoder.
func (s *jobStep) submissionDelivery(row int64, spec contract.Spec) (bool, error) {
	b := s.tx.Batch()
	target := store.Column(store.Receivers, row, "id")
	id := paged.Key{Space: paged.Fragment, Owner: uint64(row), Seq: 1}
	d := submissionDelivery(&store.Job{ID: s.Selected, Spec: spec, Queued: s.now}, "")
	var rawName, quotedName paged.Part
	record, err := s.v.Seek(target)
	if err != nil || record.Key != target {
		return false, paged.ErrCorrupt
	}
	if record.Size > store.ReceiverInlineLimit {
		rawName.Key = store.ReceiverName(row, false)
		quotedName.Key = store.ReceiverName(row, true)
	} else {
		var buf bytes.Buffer
		if err := s.v.Copy(target, &buf); err != nil {
			return false, err
		}
		rawName.Text = strings.TrimPrefix(buf.String(), spec.Project+"/")
		escaped, _ := json.Marshal(rawName.Text)
		quotedName.Text = string(escaped[1 : len(escaped)-1])
	}
	switch s.ReceiverPos {
	case 1:
		done, err := b.Compose(s.c, id, paged.Part{Text: d.Payload.ID}, rawName)
		if err != nil || !done {
			return false, err
		}
		if err := s.tx.CreateDelivery(s.DeliveryRow, id, target); err != nil {
			return false, err
		}
		if err := b.Delete(id); err != nil {
			return false, err
		}
	case 2:
		var project paged.Part
		if len(spec.Project) > store.ProjectInlineLimit {
			project.Key = store.ProjectKey(s.f.Sequence+1, true)
		} else {
			quoted, _ := json.Marshal(spec.Project)
			project.Text = string(quoted)
		}
		d.Payload.Project = ""
		raw, err := json.Marshal(d)
		if err != nil {
			return false, err
		}
		first := bytes.Index(raw, []byte(`","event":`))
		end := bytes.LastIndex(raw, []byte(`","outcome":`))
		field := []byte(`"project":`)
		pos := bytes.Index(raw, field)
		if first < 0 || pos <= first || end <= pos {
			return false, paged.ErrCorrupt
		}
		pos += len(field)
		done, err := b.Compose(s.c, store.DeliveryPrefix(s.DeliveryRow),
			paged.Part{Text: string(raw[:first])}, quotedName,
			paged.Part{Text: string(raw[first:pos])}, project,
			paged.Part{Text: string(raw[pos+2 : end])}, quotedName,
			paged.Part{Text: string(raw[end : len(raw)-3])})
		if err != nil || !done {
			return false, err
		}
	default:
		return s.tx.WriteDelivery(s.DeliveryRow, s.c, store.DeliveryControl{SubmittedAt: s.now}, d.Outcome)
	}
	s.ReceiverPos++
	return false, nil
}

func (s *jobStep) event(e contract.Event) error {
	e.At, e.Seq = s.now, s.f.Sequence+1
	e.Index = int(s.Events)
	s.Events++
	return putJSON(s.tx.Batch(), paged.Key{Space: paged.Event, Seq: e.Seq, Ordinal: s.tx.Ordinal() - 1}, e)
}

func (s *jobStep) persist(j pagedJob, before contract.JobState, note string, a *store.Attempt) error {
	j.Revision++
	row := j
	if j.Reason != "" || j.FamilyRef != 0 || s.req.op == command.Resume {
		row.OriginalReason = false
	}
	if j.Diagnostic != "" || before != j.State && j.State.Terminal() || s.req.op == command.Resume && before.Terminal() {
		row.OriginalDiagnostic = false
	}
	if s.req.op == command.Resume && !before.Terminal() {
		row.OriginalNeeds = false
	}
	if row.Pause == nil {
		row.PauseRef = 0
	} else if s.req.op == command.Pause && longPause(row.Pause.Reason) {
		pause := *row.Pause
		pause.Reason = ""
		row.Pause, row.PauseRef = &pause, s.f.Sequence+1
	}
	if j.SpecRef != 0 {
		row.Spec = store.ControlSpec(j.Spec)
	}
	if j.SpecRef >= 1<<63 {
		// The seed-only projection describes the original raw cell. The
		// new history version records the reference in the row itself.
		key := paged.Key{Space: paged.JobSpec, Owner: j.SpecRef, Seq: 1}
		if old, err := s.v.Seek(key); err != nil && err != io.EOF {
			return err
		} else if old.Key == key {
			if err := s.tx.Batch().Delete(key); err != nil {
				return err
			}
		}
	}
	if err := s.tx.PutJob((*store.PagedJob)(&row)); err != nil {
		return err
	}
	if err := s.event(contract.Event{Kind: "job", Job: j.ID, Revision: j.Revision, State: j.State}); err != nil {
		return err
	}
	if err := s.tx.PutCompletion((*store.PagedJob)(&row)); err != nil {
		return err
	}
	if before == j.State && note == "" {
		return nil
	}
	entry := contract.LedgerEntry{At: s.now, Attempt: j.Attempt, Kind: "state", State: string(j.State), Reason: note}
	if a != nil {
		entry.Machine, entry.Session = a.Machine, a.Session
	}
	return s.tx.Ledger((*store.PagedJob)(&row), entry, s.grant.KeptRef)
}
