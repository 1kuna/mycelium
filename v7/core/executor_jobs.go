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
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// The continuation contains a single active job. Frontier entries, visited
// marks and reverse edges are separate private facts. Neither checkpoint
// size nor recursive stack depth depends on the number of descendants.
const (
	jobStart = iota
	jobLookup
	jobBinding
	jobCheck
	jobLabels
	jobTarget
	jobPauseProject
	jobProducerProject
	jobBind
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
	jobRoots
	jobDequeue
	jobFlush
	jobUsage
	jobReply
	jobReport
	jobRenew
	jobAggregate
	jobAttach
	jobFinish
	jobAdmission
)

const (
	progress = iota + 1
	frontier
	visited
	edges
	familyStatus
	activeAttempt
	selectedFiles
	bindingMetadata
	grantStatus
	dirtyJobs
	dirtyUsage
	resolveRoots
	invalidMappings
)

var progressKey = paged.Key{Space: paged.Work, Owner: progress}

// Only fixed-width values cross a checkpoint. The frontier, dictionary
// values and response have independent ownership in the private generation.
type jobProgress struct {
	Definition         uint64
	KeyRow, TargetRow  int64
	Label              uint8
	Selection          selection
	ResumePhase, Phase uint8
	DependencyRef      uint64
	AggregateRow       int64
	AggregateFiles     uint64
	SelectedRow        int64
	Ambiguous          bool
	Finished           bool  // the walk read finished pieces from the index
	LiveAfter          int64 // last row the indexed walk visited
	ProjectMatched     bool
	Head, Tail         uint64
	Child              uint64
	After              paged.Key
	SpecRef            uint64
	Receivers          [16]int64
	ReceiverCount      uint8
	ReceiverPos        uint8
	DeliveryRow        int64
	LastReceiver       int64
	MoreReceivers      bool
	Files, ArchivePage uint64
	Events             uint64
	ReplyProject       uint64
	KeptAfter          paged.Key
	Renewals           uint64
	RenewJob           int64
	Flushed            uint64
	DropSave, Dropped  uint64 // a save nobody wants again, and how many of its files are let go
}

type jobStep struct {
	*jobProgress
	req      *adminCommand
	v        *paged.View
	tx       *store.PagedTx
	c        *paged.Cursor
	f        command.Facts
	now      time.Time
	grant    store.PagedAttempt
	usageRow int64
	usageKey paged.Key
	Selected string
	pending  []jobTask
}

func (a *adminCommand) workerCommand() bool {
	return a.op == command.Tick || a.op == command.Leave || a.op == command.Sleep || a.op == command.SetHostOff || a.op == command.Checkin || a.op == command.Complete || a.op == command.PublishCheckpoint || a.op == command.LoseMachine || a.op == command.PipelinePull || a.op == command.PipelineSettle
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
				if a.op == command.ResolveOpened || a.op == command.PipelinePull || a.op == command.PipelineSettle {
					return true, nil
				}
				if state.ReplyProject != 0 {
					c.After = store.ProjectKey(state.ReplyProject, true)
					c.Phase = receiptProject
					return true, nil
				}
				if a.largeID {
					c.Phase = receiptJob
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
	} else if s.SelectedRow != 0 {
		var id bytes.Buffer
		if err := store.CopyColumn(s.v, store.Jobs, s.SelectedRow, "id", &id); err != nil {
			return err
		}
		s.Selected = id.String()
	}
	return nil
}

func (s *jobStep) reply(result any) error {
	return putJSON(s.tx.Batch(), progressKey, result)
}

func (s *jobStep) advance() error {
	if s.DropSave != 0 {
		return s.dropSaved()
	}
	switch s.Phase {
	case jobStart:
		return s.start()
	case jobLookup:
		return s.lookup()
	case jobBinding:
		return s.binding()
	case jobCheck:
		return s.checkKey()
	case jobLabels:
		return s.labels()
	case jobTarget:
		return s.target()
	case jobPauseProject, jobProducerProject:
		return s.project()
	case jobBind:
		return s.bind()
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
	case jobAdmission:
		done, err := s.req.planning.apply(s.tx, s.c, s.f)
		if done {
			s.Events += uint64(len(s.req.planning.jobs))
			s.Phase = jobCreate
		}
		return err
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
	case jobRoots:
		return s.roots()
	case jobDequeue:
		return s.dequeue()
	case jobFlush:
		return s.flush()
	case jobUsage:
		return s.flushUsage()
	case jobReply:
		return s.controlReply()
	case jobReport:
		return s.report()
	case jobRenew:
		return s.renewKept()
	case jobAggregate:
		return s.aggregate()
	}
	return paged.ErrCorrupt
}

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

// The raw key is staged once. The lookup, metadata, bound job, project
// and new row each have their own checkpoint. Even equal multi-page keys
// cannot consume the budget needed for the next operation.
var (
	bindingID   = paged.Key{Space: paged.Fragment, Seq: 1}
	bindingData = paged.Key{Space: paged.Fragment, Seq: 2}
	bindingKey  = paged.Key{Space: paged.Work, Owner: bindingMetadata}
)

func (s *jobStep) submission() store.Submission {
	if input, ok := s.req.value.(*submissionInput); ok {
		return store.Submission{Project: input.submitted.Project, Key: input.submitted.SubmissionKey}
	}
	return s.req.value.(store.Submission)
}

func (s *jobStep) start() error {
	switch v := s.req.value.(type) {
	case attachNotifyInput:
		return s.checkAttachment(v)
	case *submissionInput:
		if err := contract.ValidationErrors(v.foldErr, v.keyErr); err != nil {
			return err
		}
	case store.Submission:
	case contract.PauseJobRequest:
		if s.req.upload != nil {
			done, err := s.tx.Batch().Import(s.c, paged.Key{Space: paged.Pause, Owner: s.f.Sequence + 1}, s.req.upload, s.req.uploadDigest)
			if err != nil || !done {
				return err
			}
		}
		s.Phase = jobIndex
		return nil
	default:
		s.Phase = jobIndex
		return nil
	}
	sub := s.submission()
	if sub.Key == "" {
		s.Phase = jobLabels
		return nil
	}
	done, err := s.tx.Batch().Compose(s.c, bindingID, paged.Part{Text: sub.Project}, paged.Part{Text: "\x00" + sub.Key})
	if done {
		s.Phase = jobLookup
	}
	return err
}

func (s *jobStep) lookup() error {
	row, done, err := store.FindID(s.v, store.Submissions, bindingID, s.c)
	if err != nil || !done {
		return err
	}
	s.c.After = paged.Key{}
	s.KeyRow = row
	s.Phase = jobLabels
	if row != 0 {
		s.Phase = jobBinding
	}
	return nil
}

func (s *jobStep) binding() error {
	sub := s.submission()
	var old store.Submission
	key := store.Column(store.Submissions, s.KeyRow, "data")
	project, done, err := s.v.ReadMetadata(key, &s.c.Scan, "project", &old)
	if err != nil || !done {
		return err
	}
	if [32]byte(project.Sum(nil)) != sha256.Sum256([]byte(sub.Project)) || old.Key != sub.Key || old.Job == "" && old.CancelledAt == nil {
		return paged.ErrCorrupt
	}
	s.Phase = jobCheck
	if old.Job == "" {
		s.Phase = jobLabels
	}
	return putJSON(s.tx.Batch(), bindingKey, old)
}

func (s *jobStep) checkKey() error {
	var sub store.Submission
	if err := readJSON(s.v, bindingKey, &sub); err != nil {
		return err
	}
	j, err := loadControl(s.v, sub.Job)
	if err != nil {
		return err
	}
	same, err := j.projectMatches(s.v, s.submission().Project)
	if err != nil {
		return err
	}
	if !same || j.Spec.SubmissionKey != sub.Key {
		return paged.ErrCorrupt
	}
	if err := s.tx.Batch().Delete(bindingID); err != nil {
		return err
	}
	if s.req.op == command.CancelKey {
		key, err := store.PagedData(s.v, store.Jobs, sub.Job)
		if err != nil {
			return err
		}
		s.SelectedRow = store.RowNumber(key)
		s.Phase = jobIndex
		return nil
	}
	input := s.req.value.(*submissionInput)
	if err := checkRetry(&sub, input.fp, input.legacy); err != nil {
		return err
	}
	s.Phase = jobFinish
	return s.reply(sub.Job)
}

func (s *jobStep) labels() error {
	sub := s.submission()
	owner := s.f.Sequence + 1
	if len(sub.Project) > store.ProjectInlineLimit && s.Label < 2 {
		quoted := s.Label == 1
		value := sub.Project
		if quoted {
			value = s.req.projectJSON
		}
		done, err := s.tx.Batch().Compose(s.c, store.ProjectKey(owner, quoted), paged.Part{Text: value})
		if done {
			s.Label++
		}
		return err
	}
	if s.KeyRow != 0 {
		if err := readJSON(s.v, bindingKey, &sub); err != nil {
			return err
		}
		sub.Project = s.submission().Project
	}
	if s.req.op == command.CancelKey {
		s.Phase = jobBind
		if s.KeyRow == 0 {
			sub.CancelledAt = &s.now
		} else {
			if err := s.tx.Batch().Delete(bindingID); err != nil {
				return err
			}
			s.Phase = jobFinish
		}
		if len(sub.Project) > store.ProjectInlineLimit {
			s.ReplyProject = owner
			sub.Project = ""
		}
		return s.reply(absentCancellation(sub))
	}
	if err := s.reply(s.Selected); err != nil {
		return err
	}
	input := s.req.value.(*submissionInput)
	if sub.CancelledAt != nil {
		j := bindCancelled(&sub, s.Selected, input.fp, s.now)
		s.Phase = jobBind
		return s.insert(pagedJob{Job: *j}, "")
	}
	if input.preflight != nil {
		return input.preflight
	}
	spec := input.spec
	if input.request.QueueReplicas || input.request.Replicas {
		if err := validateReplicas(spec, nil); err != nil {
			return err
		}
	}
	s.Phase = jobTarget
	return nil
}

func (s *jobStep) checkAttachment(r attachNotifyInput) error {
	j, err := loadControl(s.v, s.req.key)
	if errors.Is(err, paged.ErrMissing) {
		return apiErr(404, contract.CodeJobUnknown, "job is unknown")
	}
	if err != nil {
		return err
	}
	matches, err := j.projectMatches(s.v, r.Project)
	if err != nil {
		return err
	}
	bound := j.Notify != "" || j.TargetRef != 0
	same := j.Notify == r.Target
	if matches && j.TargetRef != 0 {
		same, err = s.v.EqualInput(paged.Key{Space: paged.Target, Owner: j.TargetRef}, []byte(r.Project+"/"+r.Target))
		if err != nil {
			return err
		}
	}
	if err := checkAttachment(&j.Job, r.AttachNotifyRequest, matches, bound, same, s.now, r.Retention); err != nil {
		return err
	}
	if bound {
		s.Phase = jobFinish
		return s.reply(contract.CompletionID(j.ID))
	}
	s.Phase = jobTarget
	return nil
}

func (s *jobStep) completionReceiver() (string, string) {
	if r, ok := s.req.value.(attachNotifyInput); ok {
		return r.Project, r.Target
	}
	input := s.req.value.(*submissionInput)
	return input.spec.Project, input.request.NotifyTarget
}

func (s *jobStep) target() error {
	project, name := s.completionReceiver()
	if name == "" {
		s.Phase = jobNotify
		return nil
	}
	key := paged.Key{Space: paged.Target, Owner: s.f.Sequence + 1}
	if s.Label < 3 {
		done, err := s.tx.Batch().Compose(s.c, key, paged.Part{Text: project}, paged.Part{Text: "/"}, paged.Part{Text: name})
		if done {
			s.Label = 3
		}
		return err
	}
	row, done, err := store.FindID(s.v, store.Receivers, key, s.c)
	if err != nil || !done {
		return err
	}
	s.c.After = paged.Key{}
	s.TargetRow = row
	if len(project) <= store.ProjectInlineLimit && len(name) <= store.ProjectInlineLimit {
		if err := s.tx.Batch().Delete(key); err != nil {
			return err
		}
	}
	s.Phase = jobNotify
	return nil
}

func (s *jobStep) notify() error {
	project, target := s.completionReceiver()
	if target != "" {
		if s.TargetRow == 0 {
			return completionTarget(project, target, contract.Receiver{}, false)
		}
		r, digest, done, err := readReceiver(s.v, s.c, store.Column(store.Receivers, s.TargetRow, "data"))
		if err != nil || !done {
			return err
		}
		if err := completionTarget(project, target, r, digest != ""); err != nil {
			return err
		}
	}
	if s.req.op == command.AttachNotify {
		j, err := loadControl(s.v, s.req.key)
		if err != nil {
			return err
		}
		if len(project) > store.ProjectInlineLimit || len(target) > store.ProjectInlineLimit {
			j.TargetRef = s.f.Sequence + 1
		} else {
			j.Notify = target
		}
		// Retire a migrated job's seed projection before publishing its new control row.
		if _, err := s.tx.StageJob((*store.PagedJob)(j)); err != nil {
			return err
		}
		if err := s.persist(*j, versionOf(&j.Job), "", nil, j.PauseRef); err != nil {
			return err
		}
		s.Phase = jobFinish
		return s.reply(contract.CompletionID(j.ID))
	}
	s.Phase = jobSpec
	if s.req.value.(*submissionInput).spec.After != nil {
		s.Phase = jobProducerProject
	}
	return nil
}

// Compare a large project once per command, before any grant writes or
// mapping probes. A resumed selection reuses only the verified verdict.
func (s *jobStep) project() error {
	id := s.Selected
	var project string
	next := uint8(jobAttempts)
	if s.Phase == jobProducerProject {
		input := s.req.value.(*submissionInput)
		id, project, next = input.spec.After.Job, input.spec.Project, jobSpec
	} else if r, ok := s.req.value.(contract.PriorityRequest); ok {
		project = r.Project
	} else {
		project = s.req.value.(contract.PauseJobRequest).Project
	}
	j, err := loadControl(s.v, id)
	if errors.Is(err, paged.ErrMissing) && s.Phase == jobProducerProject {
		s.Phase = next
		return nil
	}
	if err != nil {
		return err
	}
	s.ProjectMatched, err = j.projectMatches(s.v, project)
	s.Phase = next
	return err
}

func (s *jobStep) writeSpec() error {
	if len(s.req.pipelineJobs) != 0 {
		s.Phase = jobCreate
		return nil
	}
	input := s.req.value.(*submissionInput)
	spec := input.spec

	if input.encoded == "" {
		raw, err := json.Marshal(spec)
		if err != nil {
			return err
		}
		input.encoded = string(raw)
	}
	if spec.FanOut != nil || input.count > 0 || len(input.shared) > 0 || len(input.mapped) > 1 || len(input.encoded) > store.InlineLimit {
		s.SpecRef = s.f.Sequence + 1
		done, err := s.tx.Batch().Compose(s.c, paged.Key{Space: paged.JobSpec, Owner: s.SpecRef}, paged.Part{Text: input.encoded})
		if err != nil || !done {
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
	// order splits even a single oversized dictionary entry into pages.
	if err := s.v.ReserveInput(paged.PageSize); err != nil {
		return err
	}
	s.ArchivePage++
	var group uint64
	var raw []byte
	if err := input.files.QueryRow("SELECT g,data FROM archive WHERE n=?", s.ArchivePage).Scan(&group, &raw); err != nil {
		return err
	}
	if len(raw) == 0 || len(raw) > paged.PageSize {
		return paged.ErrCorrupt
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
	if input.request.Replicas {
		s.Phase = jobAdmission
	}
	return nil
}

func (s *jobStep) bind() error {
	sub := s.submission()
	if sub.Key == "" {
		s.Phase = jobFinish
		return nil
	}
	if s.KeyRow != 0 {
		if err := readJSON(s.v, bindingKey, &sub); err != nil {
			return err
		}
	}
	if s.req.op == command.CancelKey {
		sub.CancelledAt = &s.now
	} else {
		sub.Job, sub.Fingerprint = s.Selected, s.req.value.(*submissionInput).fp
	}
	sub.Project = ""
	raw, err := json.Marshal(sub)
	if err != nil {
		return err
	}
	// Keep the project out of the re-encoded metadata, including its
	// escapes. The exact quoted input is reused on every continuation.
	pos := bytes.Index(raw, []byte(`""`))
	if pos < 0 {
		return paged.ErrCorrupt
	}
	done, err := s.tx.Batch().Compose(s.c, bindingData, paged.Part{Text: string(raw[:pos])}, paged.Part{Text: s.req.projectJSON}, paged.Part{Text: string(raw[pos+2:])})
	if err != nil || !done {
		return err
	}
	if _, err := s.tx.BindIndexed(store.Submissions, s.KeyRow, bindingID, bindingData); err != nil {
		return err
	}
	if err := s.tx.Batch().Delete(bindingID); err != nil {
		return err
	}
	s.Phase = jobFinish
	return s.tx.Batch().Delete(bindingData)
}

func (s *jobStep) insert(j pagedJob, note string) error {
	var grant *store.Attempt
	if j.Attempt != 0 && s.req.op == command.Replicas {
		grant = s.req.planning.write.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})]
	}
	if err := s.insertRow(j, note, grant); err != nil {
		return err
	}
	key, err := store.PagedData(s.v, store.Jobs, j.ID)
	if err != nil {
		return err
	}
	spec := s.req.value.(*submissionInput).spec
	if j.State.Terminal() {
		spec = j.Spec
	}
	return store.PutLinks(s.tx.Batch(), store.RowNumber(key), store.References((*store.PagedJob)(&j), spec.Supersedes))
}

func (s *jobStep) insertRow(j pagedJob, note string, grant *store.Attempt) error {
	if _, err := store.PagedData(s.v, store.Jobs, j.ID); !errors.Is(err, paged.ErrMissing) {
		if err != nil {
			return err
		}
		return command.ErrConflict
	}
	if len(j.Notify) > store.ProjectInlineLimit || j.Notify != "" && len(j.Spec.Project) > store.ProjectInlineLimit {
		j.TargetRef, j.Notify = s.f.Sequence+1, ""
	}
	if len(j.Spec.Project) > store.ProjectInlineLimit {
		if j.ProjectRef == 0 {
			j.ProjectRef = s.f.Sequence + 1
		}
		j.Spec.Project = ""
	}
	if j.Spec.After != nil && !pipelineTask(&j.Job) {
		return s.save(j, jobVersion{}, note)
	}
	return s.persist(j, jobVersion{}, note, grant, 0)
}

func (s *jobStep) create() error {
	if jobs := s.req.pipelineJobs; len(jobs) != 0 {
		d := jobs[s.Child]
		done, err := d.write(s)
		if err != nil || !done {
			return err
		}
		if err := s.insertPipelineJob(d.row, ""); err != nil {
			return err
		}
		s.Child++
		s.c.After.Seq = 0
		if s.Child == uint64(len(jobs)) {
			s.Phase = jobSelect
		}
		return nil
	}
	input := s.req.value.(*submissionInput)
	spec := input.spec

	if s.SpecRef != 0 {
		spec = store.ControlSpec(spec)

	}
	id := func(i int) string { return derivedID(s.f.Seed, "job", uint64(i)) }
	j := pagedJob{SpecRef: s.SpecRef, PieceNumber: s.Child}
	if s.Child == 0 {
		j.Job = *submissionJob(spec, input.fp, input.request.NotifyTarget, id)
	} else {
		j.Job = *submissionPiece(spec, s.Selected, id(int(s.Child)), int(s.Child-1))
	}
	new(Queue).initialize(&txn{now: s.now}, &j.Job)
	var note string
	if input.request.Replicas {
		admitted := s.req.planning
		planned := admitted.write.jobs[j.ID]
		j.State, j.Attempt = planned.State, planned.Attempt
		note = admitted.write.notes[j.ID]
	}
	if err := s.insert(j, note); err != nil {
		return err
	}
	s.Child++
	if spec.FanOut == nil || s.Child > uint64(len(spec.FanOut.Pieces)) {
		s.Phase = jobManifest
		s.Child = 0
		if spec.After != nil {
			s.Phase = jobDequeue
			return s.push(jobTask{ID: s.Selected, Op: resolveDependency})
		}
	}
	return nil
}

func (s *jobStep) manifest() error {
	input := s.req.value.(*submissionInput)
	if s.Files == input.count {
		s.Phase = jobSelect
		return nil
	}
	name, ref, err := input.file(s.v, s.Files+1)
	if err != nil {
		return err
	}
	s.Files++
	key := paged.Key{Space: paged.Manifest, Owner: s.SpecRef, Ordinal: s.Files}
	var shadowed int64
	if rest, ok := strings.CutPrefix(name, piecePrefix); ok && input.submitted.FanOut != nil {
		piece, dest, _ := strings.Cut(rest, "/")
		key.Seq = pieceNumber(input.submitted.FanOut, piece)
		var shared uint64
		if err := s.v.ReserveInput(int64(len(dest)) + 8); err != nil {
			return err
		}
		err := input.files.QueryRow("SELECT n FROM ordered WHERE name=?", []byte(dest)).Scan(&shared)
		if err == nil {
			_, original, err := input.file(s.v, shared)
			if err != nil {
				return err
			}
			shadowed = original.SizeBytes
			shadow := paged.Key{Space: paged.Shadow, Owner: s.SpecRef, Seq: key.Seq, Ordinal: shared}
			if err := putJSON(s.tx.Batch(), shadow, true); err != nil {
				return err
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		name = dest
	}
	file := store.ManifestFile{Name: name, Ref: ref}
	if err := putJSON(s.tx.Batch(), key, file); err != nil {
		return err
	}
	if err := store.ExtendLaunchRange(s.tx.Batch(), key, file, shadowed); err != nil {
		return err
	}
	return s.see(ref)
}

func (s *jobStep) see(ref contract.FileRef) error {
	if ref.SHA256 == "" {
		return nil
	}
	if s.req != nil && s.req.op != command.FileStored && s.f.Callback != command.FileStored {
		if err := requireUnexpiredFile(s.v, ref.SHA256); err != nil {
			return err
		}
		switch s.req.op {
		case command.Complete, command.PublishCheckpoint, command.Submit, command.SubmitNotify, command.Replicas, command.QueueReplicas:
			token, err := reuseGeneration(s.v, ref.SHA256)
			if err != nil {
				return err
			}
			if token > s.f.Generation {
				return reupload("file")
			}
		}
	}
	return renewFileIndex(s.v, s.tx, ref, s.f.Clock)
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
		s.Phase = jobBind
		return nil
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

func (s *jobStep) persist(j pagedJob, before jobVersion, note string, a *store.Attempt, pauseRef uint64) error {
	write := projectJob(s.now, store.PagedJob(j), before, note, a, pauseRef)
	row := &write.row
	if err := s.tx.PutJob(row); err != nil {
		return err
	}
	if err := s.recordPayloads((*pagedJob)(row)); err != nil {
		return err
	}
	if err := s.event(contract.Event{Kind: "job", Job: row.ID, Revision: row.Revision, State: row.State}); err != nil {
		return err
	}
	if err := s.tx.PutCompletion(row); err != nil {
		return err
	}
	if !write.changed {
		return nil
	}
	return s.tx.Ledger(row, write.entry, s.grant.KeptRef)
}
