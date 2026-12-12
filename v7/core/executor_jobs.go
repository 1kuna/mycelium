package core

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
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
	jobFinish
)

const (
	progress = iota + 1
	frontier
	visited
	edges
	familyStatus
	activeAttempt
)

var progressKey = paged.Key{Space: paged.Work, Owner: progress}

type jobProgress struct {
	Siblings      []pieceSummary
	Phase         int
	Selected      string
	Ambiguous     bool
	Head, Tail    uint64
	Current       jobTask
	Child         uint64
	After         paged.Key
	SpecRef       uint64
	Extension     string
	LastFile      string
	ReceiverIDs   []string
	LastReceiver  string
	MoreReceivers bool
	Files         uint64
	Events        int
	Pending       []contract.FileRef
	Binding       *store.Submission
	Result        json.RawMessage
}

type jobTask struct {
	ID       string
	Parent   string
	Upstream string
	Resolve  bool
}

type jobStep struct {
	*jobProgress
	req  *adminCommand
	v    *paged.View
	tx   *store.PagedTx
	c    *paged.Cursor
	f    command.Facts
	now  time.Time
	kept map[string]uint64
}

func (a *adminCommand) jobs(v *paged.View, t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	var state jobProgress
	if c.Ordinal != 0 {
		if err := readJSON(v, progressKey, &state); err != nil {
			return false, err
		}
	}
	step := jobStep{jobProgress: &state, req: a, v: v, tx: t, c: c, f: f, now: time.Unix(0, f.Clock).UTC()}
	if len(state.Pending) > 0 {
		if err := step.see(state.Pending[0]); err != nil {
			return false, err
		}
		state.Pending = state.Pending[1:]
	} else if state.Phase == jobFinish {
		// Drop only private indexes, in bounded key order. The receipt
		// and sequence switch in the same generation as the final edit.
		for range 32 {
			r, err := v.Next(progressKey)
			if err == io.EOF || err == nil && r.Space != paged.Work {
				a.result = state.Result
				return true, t.Batch().Delete(progressKey)
			}
			if err != nil {
				return false, err
			}
			if err := t.Batch().Delete(r.Key); err != nil {
				return false, err
			}
		}
	} else if err := step.advance(); err != nil {
		return false, err
	}
	c.Ordinal++
	return false, putJSON(t.Batch(), progressKey, &state)
}

func (s *jobStep) advance() error {
	switch s.Phase {
	case jobStart:
		return s.start()
	case jobExtension:
		return s.extension()
	case jobNotify:
		return s.notify()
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
	default:
		s.Phase = jobIndex
		return nil
	}
	if sub.Key != "" {
		id := store.SubmissionID(sub.Project, sub.Key)
		var old store.Submission
		found, err := pagedRow(s.v, store.Submissions, id, &old)
		if err != nil {
			return err
		}
		if found {
			if old.Project != sub.Project || old.Key != sub.Key || old.Job == "" && old.CancelledAt == nil {
				return paged.ErrCorrupt
			}
			sub = old
		}
		if sub.Job != "" {
			j, err := loadJob(s.v, sub.Job)
			if err != nil {
				return err
			}
			if j.Spec.Project != sub.Project || j.Spec.SubmissionKey != sub.Key {
				return paged.ErrCorrupt
			}
			if input == nil {
				s.Selected = sub.Job
				s.Phase = jobIndex
				return nil
			}
			if sub.CancelledAt == nil && (sub.Legacy != "" && sub.Legacy != input.legacy || sub.Legacy == "" && sub.Fingerprint != input.fp) {
				return apiErr(409, contract.CodeSubmissionConflict, "submission key is already bound to a different job spec")
			}
			s.Result, _ = json.Marshal(sub.Job)
			s.Phase = jobFinish
			return nil
		}
		if input == nil {
			if !found {
				sub.CancelledAt = &s.now
				if err := writeRow(s.tx, store.Submissions, id, sub); err != nil {
					return err
				}
			}
			release := "not_applicable"
			s.Result, _ = json.Marshal(contract.Cancellation{Project: sub.Project, SubmissionKey: &sub.Key, State: "absent", WillNotRun: true, Release: &release, AcknowledgedAt: sub.CancelledAt})
			s.Phase = jobFinish
			return nil
		}
		s.Binding = &sub
	}
	s.Selected = derivedID(s.f.Seed, "job", 0)
	s.Result, _ = json.Marshal(s.Selected)
	if sub.CancelledAt != nil {
		j := store.Job{ID: s.Selected, Spec: contract.Spec{Project: sub.Project, SubmissionKey: sub.Key}, State: contract.StateCancelled, Queued: s.now, CancelledAt: sub.CancelledAt, FinishedAt: &s.now, Reason: "cancelled before submission"}
		if err := s.insert(pagedJob{Job: j}, ""); err != nil {
			return err
		}
		s.Phase = jobFinish
		return s.bind()
	}
	spec, err := prepare(input.submitted)
	if err := contract.ValidationErrors(input.preflight, err); err != nil {
		return err
	}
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
			var id bytes.Buffer
			if err := store.CopyColumn(s.v, store.Extensions, store.RowNumber(s.c.After), "id", &id); err != nil {
				return err
			}
			s.Extension = id.String()
		}
		return nil
	}
	if s.Extension == "" {
		return fieldErr("extension_unknown", "extension", "extension is not registered")
	}
	s.Phase = jobNotify
	return nil
}

func (s *jobStep) notify() error {
	input := s.req.value.(*submissionInput)
	spec, err := prepare(input.submitted)
	if err != nil {
		return err
	}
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
	raw, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	if spec.FanOut != nil || input.count > 0 || len(raw) > paged.PageSize/2 {
		s.SpecRef = s.f.Sequence + 1
		if err := s.tx.Batch().Put(paged.Key{Space: paged.JobSpec, Owner: s.SpecRef}, 0, int64(len(raw)), bytes.NewReader(raw)); err != nil {
			return err
		}
	}
	s.Phase = jobCreate
	s.retain(refs(stored(spec)))
	return nil
}

func (s *jobStep) bind() error {
	if sub := s.Binding; sub != nil {
		sub.Job, sub.Fingerprint = s.Selected, s.req.value.(*submissionInput).fp
		return writeRow(s.tx, store.Submissions, store.SubmissionID(sub.Project, sub.Key), sub)
	}
	return nil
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
	spec, err := prepare(input.submitted)
	if err != nil {
		return err
	}
	spec.ExtensionDigest = s.Extension
	j := pagedJob{Job: store.Job{ID: derivedID(s.f.Seed, "job", s.Child), Spec: spec, State: contract.StateQueued, Queued: s.now, WaitingSince: s.now}, SpecRef: s.SpecRef, PieceNumber: s.Child}
	var pieces []contract.FanOutPiece
	if spec.FanOut != nil {
		pieces = spec.FanOut.Pieces
	}
	var note string
	if s.Child == 0 {
		j.Fingerprint, j.Notify = input.fp, input.request.NotifyTarget
		for i := range pieces {
			j.Children = append(j.Children, derivedID(s.f.Seed, "job", uint64(i+1)))
		}
		if spec.After != nil {
			j.Dependency = &contract.DependencyState{State: "blocked"}
			note, err = s.resolve(&j.Job, true)
			if err != nil {
				return err
			}
		}
	} else {
		piece := pieces[s.Child-1]
		j.Spec = pieceSpec(spec, piece)
		j.Parent, j.Piece = s.Selected, piece.Key
		if spec.After != nil {
			parent, err := loadJob(s.v, s.Selected)
			if err != nil {
				return err
			}
			note = s.inherit(&j.Job, &parent.Job)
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
	return nil
}

func (s *jobStep) manifest() error {
	input := s.req.value.(*submissionInput)
	if s.Files == input.count {
		s.Phase = jobSelect
		s.LastFile = ""
		return nil
	}
	name, ref, err := input.nextFile(s.LastFile, s.Files == 0)
	if err != nil {
		return err
	}
	s.Files++
	s.LastFile = name
	key := paged.Key{Space: paged.Manifest, Owner: s.SpecRef, Ordinal: s.Files}
	if rest, ok := strings.CutPrefix(name, piecePrefix); ok && input.submitted.FanOut != nil {
		piece, dest, _ := strings.Cut(rest, "/")
		key.Seq = pieceNumber(input.submitted.FanOut, piece)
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
	var id bytes.Buffer
	if err := store.CopyColumn(s.v, store.Receivers, row, "id", &id); err != nil {
		return err
	}
	s.After = store.AfterRow(store.Receivers, row)
	key := id.String()
	input := s.req.value.(*submissionInput)
	if key <= s.LastReceiver || !strings.HasPrefix(key, input.submitted.Project+"/") {
		return nil
	}
	i, _ := slices.BinarySearch(s.ReceiverIDs, key)
	s.ReceiverIDs = slices.Insert(s.ReceiverIDs, i, key)
	if len(s.ReceiverIDs) > 32 {
		s.MoreReceivers = true
		s.ReceiverIDs = s.ReceiverIDs[:32]
	}
	return nil
}

func (s *jobStep) receiver() error {
	if len(s.ReceiverIDs) == 0 {
		if s.MoreReceivers {
			s.Phase = jobSelect
			s.MoreReceivers = false
			return nil
		}
		s.Phase = jobFinish
		return s.bind()
	}
	key := s.ReceiverIDs[0]
	r, _, done, err := scanReceiver(s.v, s.c, key)
	if err != nil || !done {
		return err
	}
	s.LastReceiver, s.ReceiverIDs = key, s.ReceiverIDs[1:]
	spec, err := prepare(s.req.value.(*submissionInput).submitted)
	if err != nil {
		return err
	}
	if !r.MatchesSubmission(spec.Class) {
		return nil
	}
	name := strings.TrimPrefix(key, spec.Project+"/")
	d := submissionDelivery(&store.Job{ID: s.Selected, Spec: spec, Queued: s.now}, name)
	if err := writeRow(s.tx, store.SubmissionDeliveries, d.Payload.ID, d); err != nil {
		return err
	}
	return s.event(contract.Event{Kind: "submission"})
}

func (s *jobStep) event(e contract.Event) error {
	e.At, e.Seq = s.now, s.f.Sequence+1
	e.Index = s.Events
	s.Events++
	return putJSON(s.tx.Batch(), paged.Key{Space: paged.Event, Seq: e.Seq, Ordinal: s.tx.Ordinal() - 1}, e)
}

func (s *jobStep) persist(j pagedJob, before contract.JobState, note string, a *store.Attempt) error {
	j.Revision++
	row := j
	if j.SpecRef != 0 {
		row.Spec = contract.Spec{}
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
	if err := s.tx.PutJob(&j.Job, row); err != nil {
		return err
	}
	if err := s.event(contract.Event{Kind: "job", Job: j.ID, Revision: j.Revision, State: j.State}); err != nil {
		return err
	}
	if j.Notify != "" && j.Parent == "" {
		var old contract.WebhookOutcome
		ok, err := pagedRow(s.v, store.CompletionDeliveries, j.ID, &old)
		if err != nil {
			return err
		}
		if ok || j.State.Terminal() {
			if err := s.tx.PutCompletion(&j.Job, old); err != nil {
				return err
			}
		}
	}
	if before == j.State && note == "" {
		return nil
	}
	entry := contract.LedgerEntry{At: s.now, Attempt: j.Attempt, Kind: "state", State: string(j.State), Reason: note}
	if a != nil {
		entry.Machine, entry.Session = a.Machine, a.Session
	}
	return s.tx.Ledger(j.ID, entry)
}
