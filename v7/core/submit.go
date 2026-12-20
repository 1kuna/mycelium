package core

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

var (
	keyPattern   = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	piecePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
	priorities   = []string{"production", "deadline", "experiment"}
	platforms    = []string{"cuda", "xpu", "metal", "cpu", "fake"}
)

// piecePrefix names a piece's own stored files in a fan-out spec.
const piecePrefix = ".myce-pieces/"

// Submit creates a job, or returns the one already bound to its
// (project, submission_key). The binding is committed before the reply.
func (q *Queue) Submit(ctx context.Context, r contract.SubmitRequest) (contract.Job, error) {
	a := foldSubmission(r)
	if a.submitted.Pipeline != nil {
		return q.submitPipeline(ctx, a)
	}
	local := q.local()
	q.mu.Lock()
	if j, err := local.replay(a); j != nil || err != nil {
		return local.readJob(j, err)
	}
	q.mu.Unlock()
	if err := q.prepareSubmission(ctx, a); err != nil {
		return contract.Job{}, err
	}
	if r.Replicas {
		q.planMu.Lock()
		defer q.planMu.Unlock()
	}
	for {
		rows, err := local.producerRows(a.spec.After)
		if err != nil {
			return contract.Job{}, err
		}
		if r.Replicas {
			q.lockForPlan()
		} else {
			q.mu.Lock()
		}
		j, err := local.admit(a, rows)
		if err != errProducerChanged {
			return local.readJob(j, err)
		}
		q.mu.Unlock()
	}
}

type admission struct {
	request         contract.SubmitRequest
	submitted       contract.Spec
	fp              string
	foldErr, keyErr error

	spec      contract.Spec
	variants  []contract.Variant
	files     contract.FileManifest
	epoch     uint64
	preflight error
	jobs      []*store.Job
}

func foldSubmission(r contract.SubmitRequest) *admission {
	// A keyed repeat wins over every preparation error, as in r6.77: fold
	// and check the key, answer a bound key, and only then validate.
	submitted := r.Spec
	foldErr := submitted.FoldAdvanced(nil)
	if table := submitted.PlacementCost; table != nil && (!(r.Replicas || r.QueueReplicas) || !validPlacementCost(table)) {
		foldErr = contract.ValidationErrors(foldErr, fieldErr("job_spec_invalid", "placement_cost",
			"replicas require distinct measured ranges in microseconds (v1), or one exclusive card with consecutive host peer counts from zero (v2)"))
	}
	if seconds := submitted.ReplicaDrainSeconds; seconds != 0 &&
		(!(r.Replicas || r.QueueReplicas) || submitted.Resumable || seconds < 0 || seconds > 1800) {
		foldErr = contract.ValidationErrors(foldErr, fieldErr("job_spec_invalid", "replica_drain_seconds",
			"drain requires non-saving replicas and 1 to 1800 seconds"))
	}
	var keyErr error
	if submitted.SubmissionKey != "" && !keyPattern.MatchString(submitted.SubmissionKey) {
		keyErr = &contract.APIError{Status: 400, Code: contract.CodeSubmissionInvalid, Message: "submission key must be 1-128 characters from A-Z, a-z, 0-9, dot, underscore, colon or hyphen"}
	}
	fp := submissionFingerprint(r, store.Fingerprint(submitted))
	return &admission{request: r, submitted: submitted, fp: fp, foldErr: foldErr, keyErr: keyErr}
}

func submissionFingerprint(r contract.SubmitRequest, fp string) string {
	if r.Replicas {
		return replicaPrefix + fp
	}
	if r.QueueReplicas {
		return replicaPrefix + "queue:" + fp
	}
	return fp
}

func (q *Queue) prepareSubmission(ctx context.Context, a *admission) error {
	err := q.preflightSubmission(ctx, a)
	if err == nil && a.preflight == nil {
		a.jobs = prepareJobs(a.spec, a.fp, a.request.NotifyTarget)
	}
	return err
}

func (q *Queue) preflightSubmission(ctx context.Context, a *admission) error {
	r, submitted, foldErr, keyErr := a.request, a.submitted, a.foldErr, a.keyErr
	spec, specErr := prepare(submitted)
	q.mu.Lock()
	ext, extErr := q.resolveExtension(&spec)
	epoch := q.epoch
	q.mu.Unlock()

	// The independent checks all run, and filesystem work stays outside q.mu.
	var variants []contract.Variant
	var variantsErr error
	if extErr == nil {
		variants, variantsErr = q.cfg.Variants(spec, ext)
	}
	var feasibleErr error
	// Immediate admission checks placement under the commit lock with learned
	// peaks. A static check here would reject jobs on first-run hints alone.
	if !r.Replicas && foldErr == nil && specErr == nil && extErr == nil && variantsErr == nil && len(variants) > 0 {
		q.mu.Lock()
		feasibleErr = q.checkFeasible(spec, variants)
		q.mu.Unlock()
	}
	files := stored(spec)
	filesErr := q.statAll(ctx, "files", false, files)
	if fileStoreUnavailable(filesErr) {
		return filesErr
	}
	var inputErrs []error
	if q.cfg.CheckInputs != nil {
		inputErrs = q.cfg.CheckInputs(ctx, spec)
	}
	preflight := contract.ValidationErrors(append([]error{foldErr, keyErr, specErr, extErr, variantsErr, feasibleErr, filesErr}, inputErrs...)...)
	if r.Replicas || r.QueueReplicas {
		if err := validateReplicas(spec, preflight); err != nil {
			return err
		}
	} else if spec.After == nil && r.NotifyTarget == "" && preflight != nil {
		return preflight
	}
	a.spec, a.variants, a.files, a.epoch, a.preflight = spec, variants, files, epoch, preflight
	return nil
}

var errProducerChanged = errors.New("producer finished during admission")

func (q decision) admit(a *admission, rows map[string]*store.Job) (*store.Job, error) {
	if j, err := q.replay(a); j != nil || err != nil {
		return j, err
	}
	if !q.rowsCurrent(rows) {
		return nil, errProducerChanged
	}
	spec, r, fp := a.spec, a.request, a.fp
	var j *store.Job
	err := q.change(func(w *txn) error {
		w.rows = rows
		// Check the current registration under the same lock as the job
		// commit, since a receiver can change its event type.
		notifyErr := q.checkCompletionTarget(spec.Project, r.NotifyTarget)
		var producerErr error
		if spec.After != nil {
			producerErr = q.checkProducer(w, spec)
		}
		if err := contract.ValidationErrors(a.preflight, notifyErr, producerErr); err != nil {
			return err
		}
		if err := q.fenced("files", a.epoch, a.files); err != nil {
			return err
		}
		j = q.createJobs(w, a.jobs)
		if r.Replicas {
			if err := q.grantReplicas(w, a.jobs, a.variants); err != nil {
				return err
			}
		}
		w.extra = append(w.extra, func(tx *store.Tx) error {
			return enqueueSubmissionDeliveries(tx, j)
		})
		if spec.SubmissionKey != "" {
			w.extra = append(w.extra, func(tx *store.Tx) error {
				return tx.PutSubmission(&store.Submission{Project: spec.Project, Key: spec.SubmissionKey, Fingerprint: fp, Job: j.ID})
			})
		}
		return nil
	})
	return j, err
}

func (q queueView) checkCompletionTarget(project, target string) error {
	if target == "" {
		return nil
	}
	receiver, err := q.receiver(project, target)
	var api *contract.APIError
	if err != nil && !(errors.As(err, &api) && api.Status == 404) {
		return err
	}
	return completionTarget(project, target, receiver, err == nil)
}

func completionTarget(project, target string, receiver contract.Receiver, registered bool) error {
	if !registered || receiver.Event == contract.EventSubmitted {
		return fieldErr(contract.CodeCompletionTargetUnregistered, "notify",
			fmt.Sprintf("register %q as a completion receiver for project %q before submitting", target, project))
	}
	return nil
}

// producerRows reads, without q.mu, the rows an `after:` edge resolves
// against once its producer has left memory: the producer and, when that
// fan-out has finished, the piece the edge selects. A live producer is
// read from memory instead.
func (q queueView) producerRows(a *contract.PieceDependency) (map[string]*store.Job, error) {
	rows := map[string]*store.Job{}
	if a == nil {
		return rows, nil
	}
	return rows, q.read(func(tx *store.Tx) error {
		return readProducer(tx, a, rows)
	})
}

// readProducer adds an edge's stored producer rows to rows.
func readProducer(tx *store.Tx, a *contract.PieceDependency, rows map[string]*store.Job) error {
	p, err := tx.Job(a.Job)
	if err != nil || p == nil {
		return err
	}
	rows[p.ID] = p
	if a.Piece == "" || !p.State.Terminal() {
		return nil
	}
	for _, id := range p.Children {
		c, err := tx.Job(id)
		if err != nil {
			return err
		}
		if c != nil && c.Piece == a.Piece {
			rows[id] = c
			return nil
		}
	}
	return nil
}

// rowsCurrent reports rows read before the lock that still say what memory
// would: each is finished (a finished row never changes) or live in memory,
// which a write reads first. Caller holds q.mu.
func (q *Queue) rowsCurrent(rows map[string]*store.Job) bool {
	for id, r := range rows {
		if !r.State.Terminal() && q.jobs[id] == nil {
			return false
		}
	}
	return true
}

// replay finds the job a keyed submit whose key is already bound or
// reserved answers with. spec is the folded spec as submitted. A binding
// imported from r6.77 is matched by r6.77's own as-submitted fingerprint.
func (q decision) replay(a *admission) (*store.Job, error) {
	spec, fp := a.submitted, a.fp
	if a.keyErr != nil || a.foldErr != nil || spec.SubmissionKey == "" {
		return nil, nil
	}
	sub, j, err := q.submission(spec.Project, spec.SubmissionKey)
	switch {
	case err != nil || sub == nil:
		return nil, err
	case j == nil:
		// Cancelled before submission: the key binds to a cancelled job.
		err = q.change(func(w *txn) error {
			j = bindCancelled(sub, newID(), fp, w.now)
			w.create(j)
			w.extra = append(w.extra, func(tx *store.Tx) error { return tx.PutSubmission(sub) })
			return nil
		})
	default:
		var legacy string
		if sub.CancelledAt == nil && sub.Legacy != "" {
			legacy = q.cfg.LegacyFingerprint(spec)
		}
		if err := checkRetry(sub, fp, legacy); err != nil {
			return nil, err
		}
	}
	return j, err
}

func checkRetry(sub *store.Submission, fp, legacy string) error {
	if sub.CancelledAt == nil && (sub.Legacy != "" && sub.Legacy != legacy || sub.Legacy == "" && sub.Fingerprint != fp) {
		return apiErr(409, contract.CodeSubmissionConflict, "submission key is already bound to a different job spec")
	}
	return nil
}

func bindCancelled(sub *store.Submission, id, fp string, now time.Time) *store.Job {
	sub.Job, sub.Fingerprint = id, fp
	return &store.Job{ID: id, Spec: contract.Spec{Project: sub.Project, SubmissionKey: sub.Key}, State: contract.StateCancelled,
		Queued: now, CancelledAt: sub.CancelledAt, FinishedAt: tptr(now), Reason: "cancelled before submission"}
}

// submission resolves a key and its exact job in one snapshot. Only an
// absent row permits a new binding. A reservation has no job yet.
func (q queueView) submission(project, key string) (*store.Submission, *store.Job, error) {
	var s *store.Submission
	var j *store.Job
	err := q.read(func(tx *store.Tx) error {
		var err error
		s, err = tx.Submission(project, key)
		if err != nil || s == nil || s.Job == "" {
			return err
		}
		j = q.jobs[s.Job]
		if j == nil {
			j, err = tx.Job(s.Job)
		}
		return err
	})
	switch {
	case errors.Is(err, store.ErrDecode):
		return nil, nil, err
	case err != nil:
		return nil, nil, apiErr(503, "submission_unavailable", "the queue could not read the submission; retry with the same key")
	case s == nil:
		return nil, nil, nil
	case s.Project != project || s.Key != key || s.Job == "" && s.CancelledAt == nil:
		return nil, nil, errors.New("invalid submission binding")
	case s.Job != "" && (j == nil || j.ID != s.Job || j.Spec.Project != project || j.Spec.SubmissionKey != key):
		return nil, nil, errors.New("submission binding does not match its job")
	}
	return s, j, nil
}

// resolveExtension binds `extension: name@version` to its registered digest.
func (q *Queue) resolveExtension(s *contract.Spec) (*contract.Extension, error) {
	return resolveExtension(s, func(name, version string) (string, error) {
		if version == "" {
			return q.latestExt[name], nil
		}
		for _, e := range q.exts {
			if e.Name == name && e.Version == version {
				return e.Digest, nil
			}
		}
		return "", nil
	}, func(digest string) (*contract.Extension, error) {
		e, ok := q.exts[digest]
		if !ok {
			return nil, nil
		}
		return &e, nil
	})
}

func resolveExtension(s *contract.Spec, registered func(string, string) (string, error), load func(string) (*contract.Extension, error)) (*contract.Extension, error) {
	if s.ExtensionDigest == "" {
		if s.Extension == "" {
			return nil, nil
		}
		name, version, _ := strings.Cut(s.Extension, "@")
		digest, err := registered(name, version)
		if err != nil {
			return nil, err
		}
		s.ExtensionDigest = digest
	}
	if s.ExtensionDigest != "" {
		ext, err := load(s.ExtensionDigest)
		if err != nil || ext != nil {
			return ext, err
		}
	}
	return nil, unknownExtension(*s)
}

func unknownExtension(s contract.Spec) error {
	return fieldErr("extension_unknown", "extension", fmt.Sprintf("extension %q is not registered", cmp.Or(s.Extension, s.ExtensionDigest)))
}

func fileStoreUnavailable(err error) bool {
	var e *contract.APIError
	return errors.As(err, &e) && (e.Code == contract.CodeFileStoreUnavailable || e.Code == contract.CodeFileReconciliationPending)
}

// statAll checks that every file is in the store. A file the store never
// had is refused for good. A worker report (held) names files the worker
// uploaded and still has: when retention removed them since, the worker is
// told to upload them again and retry. Call without q.mu.
func (q *Queue) statAll(ctx context.Context, field string, held bool, files contract.FileManifest) error {
	return statAll(ctx, q.cfg.Blobs, field, held, files)
}

func statAll(ctx context.Context, blobs contract.Blobs, field string, held bool, files contract.FileManifest) error {
	if blobs == nil {
		if len(files) > 0 {
			return fieldErr(contract.CodeArtifactUnknown, field, "the queue has no file store")
		}
		return nil
	}
	var findings []error
	for _, name := range slices.Sorted(maps.Keys(files)) {
		ref := files[name]
		ok, err := blobs.Stat(ctx, ref)
		if err != nil {
			if held || fileStoreUnavailable(err) {
				return err
			}
			findings = append(findings, fieldErr(contract.CodeArtifactUnknown, field, fmt.Sprintf("file %q (%s) could not be verified", name, ref.SHA256)))
			continue
		}
		if ok {
			continue
		}
		if held {
			expired, err := blobs.Expired(ctx, ref)
			if err != nil {
				return err
			}
			if expired {
				return reupload(field)
			}
			return fieldErr(contract.CodeArtifactUnknown, field, "file "+name+" is not in the store; upload it first")
		}
		findings = append(findings, fieldErr(contract.CodeArtifactUnknown, field, fmt.Sprintf("file %q (%s) is not in the store; upload it first", name, ref.SHA256)))
	}
	return contract.ValidationErrors(findings...)
}

// fenced refuses, as retryable, files that retention condemned or whose
// condemnation changed since epoch. The caller checked their bytes outside
// the lock, where the sweep may have removed them since; the sender uploads
// them again and retries. Caller holds q.mu.
func (q *Queue) fenced(field string, epoch uint64, files ...contract.FileManifest) error {
	for _, m := range files {
		for _, ref := range m {
			if q.condemned[ref.SHA256] || q.fence[ref.SHA256] > epoch {
				return reupload(field)
			}
		}
	}
	return nil
}

// reupload is the retryable refusal of named bytes retention removed or is
// removing: the sender uploads them again and retries.
func reupload(field string) error {
	return &contract.APIError{Status: 503, Code: contract.CodeFileStoreBusy, Field: field, RetryAfter: time.Second,
		Message: "a named file was removed by retention or is being removed; upload it again and retry"}
}

// prepareJobs freezes each piece's execution identity before taking q.mu.
func prepareJobs(spec contract.Spec, fp, notify string) []*store.Job {
	return prepareJobsWithIDs(spec, fp, notify, func(int) string { return newID() })
}

func prepareJobsWithIDs(spec contract.Spec, fp, notify string, id func(int) string) []*store.Job {
	sib := spec.SiblingRecipe()
	j := submissionJob(spec, fp, notify, id)
	j.WorkRecipe, j.MemoryRecipe = sib, spec.MemoryRecipe()
	jobs := []*store.Job{j}
	for i := range j.Children {
		child := submissionPiece(spec, j.ID, j.Children[i], i)
		child.Spec.Files = pieceFiles(spec.Files, child.Piece)
		child.WorkRecipe, child.MemoryRecipe = sib, child.Spec.MemoryRecipe()
		jobs = append(jobs, child)
	}
	return jobs
}

// The ID source and manifest storage differ. The job graph and execution
// overrides are identical, including the declared order of the children.
func submissionJob(spec contract.Spec, fp, notify string, id func(int) string) *store.Job {
	j := &store.Job{ID: id(0), Spec: spec, Fingerprint: fp, Notify: notify}
	if spec.FanOut != nil {
		for i := range spec.FanOut.Pieces {
			j.Children = append(j.Children, id(i+1))
		}
	}
	return j
}

func submissionPiece(spec contract.Spec, parent, id string, i int) *store.Job {
	p := spec.FanOut.Pieces[i]
	return &store.Job{ID: id, Spec: pieceSpec(spec, p), Parent: parent, Piece: p.Key}
}

// createJobs records all prepared jobs together before resolving dependencies.
func (q *Queue) createJobs(w *txn, jobs []*store.Job) *store.Job {
	for _, j := range jobs {
		q.initialize(w, j)
		w.create(j)
	}
	parent := jobs[0]
	w.see = append(w.see, refs(stored(parent.Spec))...)
	if parent.Spec.After != nil {
		w.walk(jobTask{ID: parent.ID, Op: resolveDependency})
	}
	return parent
}

func (q *Queue) initialize(w *txn, j *store.Job) {
	j.Priority = j.Spec.JobPriority
	j.State, j.Queued, j.WaitingSince = contract.StateQueued, w.now, w.now
	if j.Spec.After != nil {
		j.Dependency = &contract.DependencyState{State: "blocked"}
	} else if len(j.Children) == 0 {
		q.markReady(w, j)
	}
}

// markReady starts a production job's start window when its caller set one:
// paused and `after:` waits never count against it. Without one, production
// waits for room like any job.
func (q *Queue) markReady(w *txn, j *store.Job) {
	if j.Spec.Class != "production" || j.StartBy != nil {
		return
	}
	if j.Spec.StartBy != nil {
		j.StartBy = j.Spec.StartBy
		return
	}
	if d, err := time.ParseDuration(j.Spec.StartWindow); err == nil && d > 0 {
		j.StartBy = tptr(w.now.Add(d))
	}
}

// startBy is a production job's start deadline as of now. The relative
// window is suspended while the plan waits for capacity or a required build
// is progressing.
func (q *Queue) startBy(j *store.Job, now time.Time) *time.Time {
	if j.StartBy == nil || j.StartWait == nil {
		return j.StartBy
	}
	if build := j.StartBuildWait; build != nil {
		m := q.machines[build.Machine]
		if m == nil {
			return j.StartBy
		}
		until := j.BuildProgress(m.rec.Preparation)
		if until == nil {
			return j.StartBy
		}
		if until.Before(now) {
			now = *until
		}
	}
	return tptr(j.StartBy.Add(max(0, now.Sub(*j.StartWait))))
}

// endStartWait ends a capacity wait, keeping the deadline it moved to.
func (q *Queue) endStartWait(j *store.Job, now time.Time) {
	j.StartBy, j.StartWait, j.StartBuildWait = q.startBy(j, now), nil, nil
}

// capacityWait names the plan's waits that pause a relative start window:
// room held by other work (including a project limit or a machine an
// operator took off), or a release in progress. A route that can't start
// at all, a silent machine and a slow launch still count against it.
func capacityWait(code string) bool {
	switch code {
	case contract.ReasonWaitingForRoom, contract.ReasonBehindHigher, contract.ReasonFasterElsewhere,
		contract.ReasonReleasing, contract.ReasonProjectLimit, contract.ReasonMachineOff, contract.ReasonExtensionDeviceHold, contract.ReasonCustodyUnconfirmed,
		contract.ReasonDarwinRepair, contract.ReasonDarwinJobCleanup:
		return true
	}
	return false
}

func pieceSpec(spec contract.Spec, p contract.FanOutPiece) contract.Spec {
	c := spec
	c.FanOut, c.SubmissionKey, c.AuthoringOrigin = nil, "", "fan_out_child"
	switch {
	case spec.ExtensionDigest != "":
		c.Args = append(slices.Clone(spec.Args), p.Args...)
	case spec.Execution != nil:
		execution := *spec.Execution
		execution.Main.Command = append(slices.Clone(execution.Main.Command), p.Args...)
		c.Execution = &execution
	default:
		c.Run.Command = append(slices.Clone(spec.Run.Command), p.Args...)
	}

	return c
}

func pieceFiles(files contract.FileManifest, key string) contract.FileManifest {
	out := contract.FileManifest{}
	for name, ref := range files {
		if rest, ok := strings.CutPrefix(name, piecePrefix+key+"/"); ok {
			out[rest] = ref
		} else if !strings.HasPrefix(name, piecePrefix) {
			if _, overridden := out[name]; !overridden {
				out[name] = ref
			}
		}
	}
	return out
}

// stored is every file a spec names in the queue's store: its uploaded
// files and each shared input kept there (no NAS path, a digest). All are
// held, verified and indexed alike.
func stored(s contract.Spec) contract.FileManifest {
	out := contract.FileManifest{}
	for name, ref := range s.Files {
		out[name] = ref
	}
	for name, in := range s.SharedInputs {
		if in.NAS == "" && in.SHA256 != "" {
			out["shared_inputs/"+name] = contract.FileRef{SHA256: in.SHA256, SizeBytes: in.SizeBytes}
		}
	}
	return out
}

func refs(m contract.FileManifest) []contract.FileRef {
	out := make([]contract.FileRef, 0, len(m))
	for _, name := range slices.Sorted(maps.Keys(m)) {
		out = append(out, m[name])
	}
	return out
}

// checkProducer validates an `after:` edge against its producer.
func (q *Queue) checkProducer(w *txn, s contract.Spec) error {
	a := s.After
	p := w.view(a.Job)
	if p == nil || p.Spec.Project != s.Project || p.Parent != "" {
		return fieldErr(contract.CodeRequestInvalid, "after", "after.job must be the full ID of a job in the same project, not a piece")
	}
	var findings []error
	if a.Piece != "" && (p.Spec.FanOut == nil || !slices.ContainsFunc(p.Spec.FanOut.Pieces, func(x contract.FanOutPiece) bool { return x.Key == a.Piece })) {
		findings = append(findings, fieldErr(contract.CodeRequestInvalid, "after", fmt.Sprintf("after.piece %q is not declared by the producer", a.Piece)))
	}
	for _, dest := range slices.Sorted(maps.Keys(a.Outputs)) {
		source := a.Outputs[dest]
		if _, ok := p.Spec.Outputs[declaredOutput(p, a, source)]; !ok {
			findings = append(findings, undeclaredOutput(source))
		}
	}
	return contract.ValidationErrors(findings...)
}

func declaredOutput(producer *store.Job, a *contract.PieceDependency, source string) string {
	if producer.Spec.FanOut != nil && a.Piece == "" {
		_, source, _ = strings.Cut(source, "/")
	}
	return source
}

func undeclaredOutput(source string) error {
	return fieldErr(contract.CodeRequestInvalid, "after", fmt.Sprintf("after output %q is not declared by the producer", source))
}

// ---- validation ------------------------------------------------------------

// prepare normalizes and validates a folded spec. It reads nothing but the
// spec.
func prepare(s contract.Spec) (contract.Spec, error) {
	s.FoldDiagnostics()
	classErr := normalizeClass(&s)
	var priorityErr error
	if s.JobPriority != "" {
		priorityErr = validatePriority(s, s.JobPriority)
	}
	return s, contract.ValidationErrors(classErr, priorityErr, validate(s))
}

func normalizeClass(s *contract.Spec) error {
	if strings.TrimSpace(s.Project) == "" || strings.Contains(s.Project, "/") {
		return fieldErr("job_project_invalid", "project", "project is required and cannot contain a slash")
	}
	if s.Priority != "" && !slices.Contains(priorities, s.Priority) {
		return fieldErr("job_priority_invalid", "priority", "priority must be production, deadline or experiment")
	}
	if s.Class != "" && s.Priority != "" && s.Class != s.Priority {
		return fieldErr("job_class_invalid", "class", "class and priority must agree")
	}
	s.Class = s.EffectiveClass()
	classes := contract.JobClasses()
	if !slices.Contains(classes, s.Class) {
		return fieldErr("job_class_invalid", "class", "class must be one of "+strings.Join(classes, ", "))
	}
	if s.Priority == "" && slices.Contains(priorities, s.Class) {
		s.Priority = s.Class
	}
	return nil
}

func validate(s contract.Spec) error {
	var findings []error
	extension := s.Extension != "" || s.ExtensionDigest != ""
	if s.VerifiedOnly && len(s.Reference) == 0 {
		findings = append(findings, fieldErr("job_reference_invalid", "verified_only", "supply a reference for the result"))
	}
	if t := s.Trial; t != nil && (!contract.ValidSHA(t.Scope) || !contract.ValidSHA(t.Revision) || len(s.Reference) == 0 || s.VerifiedOnly ||
		len(s.AllowedMachines) != 1 || len(s.Targets) != 1 || s.SubmissionKey == "") {
		findings = append(findings, fieldErr("job_reference_invalid", "trial", "use the identity from qualification for a keyed reference trial on one machine and target"))
	}
	if len(s.Reference) != 0 {
		if extension || s.Execution != nil || s.After != nil || s.Pipeline != nil || s.FanOut != nil ||
			len(s.Args) != 0 || len(s.SharedInputs) != 0 || len(s.ModelSnapshots) != 0 || s.Resumable || s.EffectiveClass() == "production" {
			findings = append(findings, fieldErr("job_reference_invalid", "reference", "use a single non-production command with frozen file inputs, or an adapter with native qualification and separate production approval"))
		}
		for name, ref := range s.Reference {
			if !ref.Valid() || s.Outputs[name] == "" || !filepath.IsLocal(name) || strings.ContainsAny(name, "*?[") || path.Clean(name) != name {
				findings = append(findings, fieldErr("job_reference_invalid", "reference", "each reference must identify one declared output file by SHA-256 and size"))
				break
			}
		}
	}
	hasRun, hasExec := len(s.Run.Command) > 0, s.Execution != nil && len(s.Execution.Main.Command) > 0
	if hasRun && hasExec || !hasRun && !hasExec && !extension {
		findings = append(findings, fieldErr("job_execution_invalid", "run", "run or execution must describe one command"))
	}
	workdirs := []string{s.Run.Workdir}
	if s.Execution != nil {
		workdirs = append(workdirs, s.Execution.Main.Workdir)
	}
	for _, wd := range workdirs {
		if wd != "" && !filepath.IsAbs(wd) && !filepath.IsLocal(wd) {
			findings = append(findings, fieldErr("workdir_invalid", "run.workdir", fmt.Sprintf("working directory %q leaves the staged source", wd)))
		}
	}
	switch s.Isolation {
	case "", "sandboxed", "ci":
	case "unsandboxed":
		if strings.TrimSpace(s.Reason) == "" {
			findings = append(findings, fieldErr("job_execution_invalid", "isolation", "isolation: unsandboxed needs a reason"))
		}
	default:
		findings = append(findings, fieldErr("job_execution_invalid", "isolation", "isolation must be sandboxed, ci or unsandboxed"))
	}
	individual := s.Resumable && !extension && s.FanOut == nil && s.After == nil && s.WorkerData == ""
	if !(individual && s.CheckpointPolicy == "local_files" || !individual && s.CheckpointPolicy == "") {
		findings = append(findings, fieldErr(contract.CodeCheckpointPolicy, "checkpoint", "a resumable individual plain command declares advanced.checkpoint: local_files; other jobs declare no checkpoint"))
	}
	switch s.WorkerData {
	case "":
	case contract.WorkerDataEphemeral:
		if s.Resumable {
			findings = append(findings, fieldErr("job_worker_data_unsupported", "worker_data", "ephemeral worker data requires non-resumable work"))
		}
	default:
		findings = append(findings, fieldErr("job_worker_data_unsupported", "worker_data", "worker_data must be ephemeral"))
	}
	p := s.Needs.Platform
	for _, name := range append(slices.Clone(p.Required), p.Preferred...) {
		if !slices.Contains(platforms, name) {
			findings = append(findings, fieldErr("job_platform_invalid", "needs.platform", "unknown platform "+name))
		}
	}
	if p.Any && len(p.Required) > 0 || len(p.Required) > 0 && len(p.Preferred) > 0 {
		findings = append(findings, fieldErr("job_platform_invalid", "needs.platform", "needs.platform takes one of a platform, required, preferred or any"))
	}
	for _, tool := range s.Needs.Tools {
		if strings.TrimSpace(tool) == "" {
			findings = append(findings, fieldErr("job_platform_invalid", "needs.tools", "each required tool must have a name"))
		}
	}
	if field, message := s.Needs.GPU.Invalid(); field != "" {
		findings = append(findings, fieldErr("gpu_selector_invalid", "needs.gpu."+field, message))
	}
	if s.AllowCPUFallback && (extension || s.Needs.MinDeviceMemoryGB > 0 || s.Needs.GPU != nil && len(s.Needs.GPU.Devices) > 0) {
		findings = append(findings, fieldErr("job_placement_invalid", "allow_cpu_fallback", "allow_cpu_fallback applies to plain commands without a device minimum or device pin"))
	}
	for _, v := range []struct{ field, text string }{{"wall_time", s.WallTime}, {"checkpoint_grace", s.CheckpointGrace}, {"start_window", s.StartWindow}} {
		field, text := v.field, v.text
		if text == "" {
			continue
		}
		d, err := time.ParseDuration(text)
		if err != nil || d <= 0 {
			findings = append(findings, fieldErr(contract.CodeRequestInvalid, field, field+" must be a positive duration"))
		}
	}
	if s.MemoryLimitGB != nil && *s.MemoryLimitGB <= 0 {
		findings = append(findings, fieldErr(contract.CodeRequestInvalid, "memory_limit_gb", "memory_limit_gb must be positive"))
	}
	if f := s.FanOut; f != nil {
		// The persisted demand membership encodes the parent and up to
		// 256 pieces. Concurrency can never exceed the pieces available.
		if len(f.Pieces) == 0 || len(f.Pieces) > 256 {
			findings = append(findings, fieldErr(contract.CodeRequestInvalid, "pieces", "pieces takes 1 to 256 pieces"))
		}
		if f.MaxConcurrency < 0 {
			findings = append(findings, fieldErr(contract.CodeRequestInvalid, "max_concurrency", "max_concurrency must be nonnegative"))
		}
		seen := map[string]bool{}
		for _, p := range f.Pieces {
			if !piecePattern.MatchString(p.Key) || seen[p.Key] {
				findings = append(findings, fieldErr(contract.CodeRequestInvalid, "pieces", "piece keys must be unique lowercase names"))
			}
			seen[p.Key] = true
		}
		for _, name := range slices.Sorted(maps.Keys(s.Files)) {
			if rest, ok := strings.CutPrefix(name, piecePrefix); ok {
				key, dest, _ := strings.Cut(rest, "/")
				if !seen[key] || dest == "" {
					findings = append(findings, fieldErr(contract.CodeRequestInvalid, "files", "stored piece file "+name+" must be "+piecePrefix+"KEY/DEST"))
				}
			}
		}
	}
	if a := s.After; a != nil {
		if a.Job == "" || len(a.Outputs) == 0 || s.FanOut != nil && a.Piece != "" {
			findings = append(findings, fieldErr(contract.CodeRequestInvalid, "after", "after names one producer job and maps its outputs; a fan-out consumer takes the whole producer"))
		}
		for _, local := range slices.Sorted(maps.Keys(a.Outputs)) {
			source := a.Outputs[local]
			if !cleanName(local) || !cleanName(source) {
				findings = append(findings, fieldErr(contract.CodeRequestInvalid, "after", fmt.Sprintf("after mapping %q -> %q needs clean relative names", local, source)))
			}
			if _, ok := s.Files[local]; ok {
				findings = append(findings, fieldErr(contract.CodeRequestInvalid, "after", "after input "+local+" overlaps a job file"))
			}
		}
	}
	return contract.ValidationErrors(findings...)
}

func cleanName(name string) bool {
	return name != "" && !path.IsAbs(name) && path.Clean(name) == name && name != "." && !strings.HasPrefix(name, "../") && name != ".."
}

func pinsOf(s contract.Spec) (host, device string) {
	if s.RequirementReasons["host"] != "" && len(s.AllowedMachines) == 1 {
		host = s.AllowedMachines[0]
	}
	if s.RequirementReasons["device"] != "" && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) == 1 {
		device = s.Needs.GPU.Devices[0]
	}
	return host, device
}

// staticJob and staticMachine expose registered capacity to the same
// compatibility checks used by placement. Caller holds q.mu.
func (q *Queue) staticJob(s contract.Spec) contract.JobView {
	host, device := pinsOf(s)
	v := contract.JobView{ResidentStage: s.AuthoringOrigin == "pipeline_replica", Allowed: q.policy.AllowedMachines(s), Excluded: s.ExcludedMachines, PinHost: host, PinDevice: device}
	v.LegacyPlan = q.legacyPlacement
	setDisk(&v, &store.Job{Spec: s})
	return v
}

func (q *Queue) staticMachine(m *machine) contract.MachineView {
	inv := admissionInventory(&m.rec)
	mv := contract.MachineView{ID: m.rec.ID, Inventory: inv, Sample: m.sample.WithInteractiveReserve(m.rec.InteractiveReserveGB), Role: inv.Role}
	// Use the same image evidence as placement when checking the storage
	// ceiling. Legacy replay predates the isolated image selection here.
	if !q.legacyPlacement {
		mv.Ready, mv.BuildStaging = m.ready, m.buildStaging
	}
	return mv
}

func (q *Queue) checkFeasible(s contract.Spec, variants []contract.Variant) error {
	j := q.staticJob(s)
	if _, classRestricted := q.policy.ClassAllow[s.Project][s.EffectiveClass()]; classRestricted &&
		!slices.ContainsFunc(j.Allowed, func(m string) bool { return !slices.Contains(j.Excluded, m) }) {
		return apiErr(400, contract.CodeNoQualifiedTarget, "no machine satisfies the job and project machine restrictions")
	}
	reasons := map[string]bool{}
	if len(q.machines) == 0 {
		if !slices.ContainsFunc(variants, func(v contract.Variant) bool { return v.Environment.LockedWheels() }) {
			return nil
		}
		reasons["no worker registered with verified wheel image support"] = true
	}
	for _, m := range q.machines {
		mv := q.staticMachine(m)
		for i := range variants {
			_, why := plan.StaticFit(&j, &variants[i], &mv)
			if why == "" {
				return nil
			}
			reasons[why] = true
		}
	}
	msg := "no registered machine can run this job: " + strings.Join(slices.Sorted(maps.Keys(reasons)), ". ")
	return &contract.APIError{Status: 400, Code: contract.CodeNoQualifiedTarget, Message: msg}
}

func gibBytes(b uint64) string { return fmt.Sprintf("%.1f GiB", float64(b)/(1<<30)) }
