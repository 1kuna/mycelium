package core

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/pour"
	"mycelium/v7/store"
)

const piecePrefix = contract.PiecePrefix

// Submit creates a job, or returns the one already bound to its
// (project, submission_key). The binding is committed before the reply.
func (q *Queue) Submit(ctx context.Context, r contract.SubmitRequest) (contract.Job, error) {
	a := foldSubmission(r)
	if a.submitted.Needs.Translate != "" {
		if err := a.submitted.ValidateTranslation(); err != nil {
			return contract.Job{}, err
		}
		if r.Replicas || r.QueueReplicas {
			return contract.Job{}, fieldErr("job_translation_invalid", "needs.translate", "CUDA translation is unavailable for resident replicas")
		}
	}
	if a.submitted.Pipeline != nil {
		return q.submitPipeline(ctx, a)
	}
	q.mu.Lock()
	if j, err := q.replay(a); j != nil || err != nil {
		return q.readJob(j, err)
	}
	a.epoch = q.beginFileCheck()
	defer q.endFileCheck(a.epoch)
	q.mu.Unlock()
	if err := q.prepareSubmission(ctx, a); err != nil {
		return contract.Job{}, err
	}
	if r.Replicas {
		q.planMu.Lock()
		defer q.planMu.Unlock()
	}
	for {
		rows, err := q.producerRows(a.spec.After)
		if err != nil {
			return contract.Job{}, err
		}
		if r.Replicas {
			q.lockForPlan()
		} else {
			q.mu.Lock()
		}
		j, err := q.admit(a, rows)
		if err != errProducerChanged {
			// A receipt normally precedes the first plan. When a hold might
			// matter, let the planner test every route before naming a cause.
			if err == nil && !r.Replicas && j.State == contract.StateQueued && q.holdMayDelay(j, a.variants) {
				id := j.ID
				q.mu.Unlock()
				_ = q.planPass() // acceptance already committed, even if planning fails
				return q.Job(ctx, id)
			}
			return q.readJob(j, err)
		}
		q.mu.Unlock()
	}
}

// Check the same static restrictions as placement before paying for a
// synchronous plan. A hold on an unrelated machine cannot explain a wait.
func (q *Queue) holdMayDelay(job *store.Job, variants []contract.Variant) bool {
	s := job.Spec
	if len(q.hostHolds) == 0 || s.After != nil && !dependencyReady(job) {
		return false
	}
	now := q.clock.Now()
	for id, holds := range q.hostHolds {
		m := q.machines[id]
		if m == nil || m.rec.Off != "" || m.rec.Leaving || holds.Active(now).Blocking(s.Project, s.EffectiveClass()) == nil {
			continue
		}
		j, mv := q.staticJob(s), q.staticMachine(m)
		j.Class, j.Variants = s.EffectiveClass(), variants
		for i := range variants {
			if why, _ := j.Never(&variants[i], &mv, true); why == "" {
				return true
			}
		}
	}
	return false
}

type admission struct {
	request         contract.SubmitRequest
	submitted       contract.Spec
	fp              string
	foldErr, keyErr error

	spec        contract.Spec
	variants    []contract.Variant
	lockTargets []contract.ExecutionTarget
	files       contract.FileManifest
	epoch       uint64
	preflight   error
	jobs        []*store.Job
	inputs      store.SharedInputs // what a.jobs have in common, if anything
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
	if submitted.ReplicaSpare && !(r.Replicas || r.QueueReplicas) && !(submitted.JobPriority == "low" && submitted.Preemptible) {
		foldErr = contract.ValidationErrors(foldErr, fieldErr("job_spec_invalid", "replica_spare",
			"only replicas and low, preemptible jobs can be limited to spare room"))
	}
	keyErr := submitted.ValidateSubmissionKey()
	fp := submissionFingerprint(r, contract.SubmissionFingerprint(submitted))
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
		for _, j := range a.jobs {
			j.LockTargets = a.lockTargets
		}
		a.inputs, err = shareInputs(a.jobs)
	}
	return err
}

func (q *Queue) preflightSubmission(ctx context.Context, a *admission) error {
	r, submitted, foldErr, keyErr := a.request, a.submitted, a.foldErr, a.keyErr
	spec, specErr := submitted.PrepareJob()
	q.mu.RLock()
	ext, extErr := q.resolveExtension(&spec)
	q.mu.RUnlock()

	// The independent checks all run, and filesystem work stays outside q.mu.
	var variants []contract.Variant
	var variantsErr error
	if extErr == nil {
		variants, variantsErr = q.cfg.Variants(spec, ext)
		if variantsErr == nil {
			a.lockTargets = environment.FrozenLockTargets(spec)
			environment.ApplyLockTargets(variants, a.lockTargets)
			variantsErr = spec.ValidateResumeCompatibility(variants)
		}
	}
	var feasibleErr error
	// Immediate admission checks placement under the commit lock with learned
	// peaks. A static check here would reject jobs on first-run hints alone.
	if !r.Replicas && foldErr == nil && specErr == nil && extErr == nil && variantsErr == nil && len(variants) > 0 {
		q.mu.RLock()
		feasibleErr = q.checkPossible(spec, variants)
		if feasibleErr == nil && r.QueueReplicas {
			feasibleErr = q.checkLoadable(spec, variants)
		}
		q.mu.RUnlock()
	}
	files := stored(spec)
	if err := q.mayKeep(spec, files); err != nil {
		return err
	}
	filesErr := q.statAll(ctx, "files", false, files)
	if fileStoreUnavailable(filesErr) {
		return filesErr
	}
	if filesErr != nil {
		files = nil
	}
	inputErrs, err := q.checkFiles(ctx, spec, files, spec)
	if err != nil {
		return err
	}
	preflight := contract.ValidationErrors(append([]error{foldErr, keyErr, specErr, extErr, variantsErr, feasibleErr, filesErr}, inputErrs...)...)
	if notYet(preflight) {
		return preflight
	}
	if r.Replicas || r.QueueReplicas {
		if err := validateReplicas(spec, preflight); err != nil {
			return err
		}
	} else if spec.After == nil && r.NotifyTarget == "" && preflight != nil {
		return preflight
	}
	a.spec, a.variants, a.files, a.preflight = spec, variants, files, preflight
	return nil
}

var errProducerChanged = errors.New("producer finished during admission")

func (q *Queue) admit(a *admission, rows map[string]*store.Job) (*store.Job, error) {
	if j, err := q.replay(a); j != nil || err != nil {
		return j, err
	}
	if !q.rowsCurrent(rows) {
		return nil, errProducerChanged
	}
	spec, r, fp := a.spec, a.request, a.fp
	if spec.Needs.Translate != "" {
		if err := contract.ValidationErrors(a.preflight, q.policy.ValidateTranslation(spec)); err != nil {
			return nil, err
		}
		job := q.staticJob(spec)
		canTranslate := false
		for _, m := range q.machines {
			mv := q.staticMachine(m)
			if slices.ContainsFunc(a.variants, func(v contract.Variant) bool {
				why, _ := job.Never(&v, &mv, true)
				return why == ""
			}) {
				canTranslate = true
				break
			}
		}
		if !canTranslate {
			return nil, apiErr(400, contract.CodeNoQualifiedTarget, "no eligible Apple silicon worker supports opt-in CUDA translation; update the Mac worker and check placement restrictions")
		}
	}
	if !r.Replicas && !r.QueueReplicas && a.preflight == nil {
		if err := q.checkRequiredCapabilities(spec, a.variants); err != nil {
			return nil, err
		}
	}
	var j *store.Job
	err := q.tx(func(w *txn) error {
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
		if a.inputs.ID != "" {
			w.extra = append(w.extra, func(tx *store.Tx) error { return tx.PutInputs(a.inputs) })
		}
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

func (q *Queue) checkCompletionTarget(project, target string) error {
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
func (q *Queue) producerRows(a *contract.PieceDependency) (map[string]*store.Job, error) {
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
// reserved answers with. spec is the folded spec as submitted.
func (q *Queue) replay(a *admission) (*store.Job, error) {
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
		err = q.tx(func(w *txn) error {
			j = bindCancelled(sub, newID(), fp, w.now)
			w.create(j)
			w.extra = append(w.extra, func(tx *store.Tx) error { return tx.PutSubmission(sub) })
			return nil
		})
	default:
		if sub.CancelledAt == nil && sub.Fingerprint != fp {
			return nil, apiErr(409, contract.CodeSubmissionConflict, fmt.Sprintf("submission key is already bound to a different job spec, job %s: "+
				"its command, settings or files differ, or another version of myce packed the same files. "+
				"Use a new --key to run this one, or myce wait %s for the result of that one", j.ID, j.ID))
		}
		if made := j.MadeRebuilt(); spec.OnlyPlatform && len(made) > 0 {
			return nil, apiErr(409, contract.CodeSubmissionConflict, rebuiltResult(j.ID, made))
		}
	}
	return j, err
}

func bindCancelled(sub *store.Submission, id, fp string, now time.Time) *store.Job {
	sub.Job, sub.Fingerprint = id, fp
	return &store.Job{ID: id, Spec: contract.Spec{Project: sub.Project, SubmissionKey: sub.Key}, State: contract.StateCancelled,
		Queued: now, CancelledAt: sub.CancelledAt, FinishedAt: tptr(now), Reason: "cancelled before submission"}
}

// submission resolves a key and its exact job in one snapshot. Only an
// absent row permits a new binding. A reservation has no job yet.
func (q *Queue) submission(project, key string) (*store.Submission, *store.Job, error) {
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

// notYet reports a finding that says nothing about the job, only that the
// file store can't answer yet, so the sender asks again.
func notYet(err error) bool {
	var e *contract.APIError
	return errors.As(err, &e) && (e.Code == contract.CodeFileStoreUnavailable || e.Code == contract.CodeFileCopyPending)
}

// fileStoreUnavailable reports that the store can't give a file now. It may
// answer later, or wants the file uploaded again.
func fileStoreUnavailable(err error) bool {
	var e *contract.APIError
	return errors.As(err, &e) && (e.Code == contract.CodeFileStoreUnavailable || e.Code == contract.CodeFileStoreBusy)
}

// statAll checks that every file is in the store. A file the store never
// had is refused for good. A worker report (held) names files the worker
// uploaded and still has: when retention removed them since, the worker is
// told to upload them again and retry. Call without q.mu.
func (q *Queue) statAll(ctx context.Context, field string, held bool, files contract.FileManifest) error {
	return statAll(ctx, q.cfg.Blobs, field, held, files)
}

// copyKeeper is a file store that keeps second copies on other machines.
type copyKeeper interface {
	Named([]contract.OwnedFile)
	UsePolicy(contract.Policy)
	Protect(context.Context, []contract.OwnedFile) error
	Takes(owners map[string]int) error
}

// mayKeep refuses files that s is about to hold if nothing in reach may keep
// them, and lets go of those that were already sent. Call without q.mu.
func (q *Queue) mayKeep(s contract.Spec, files contract.FileManifest) error {
	b, ok := q.cfg.Blobs.(copyKeeper)
	if !ok || len(files) == 0 {
		return nil
	}
	err := b.Takes(s.FileOwners())
	if err != nil {
		err = errors.Join(err, q.letGo(files))
	}
	return err
}

// letGo has the next sweep remove uploads that nothing else named.
func (q *Queue) letGo(files contract.FileManifest) error {
	sent := refs(files)
	var drop []contract.FileRef
	err := q.read(func(tx *store.Tx) error {
		for _, f := range sent {
			var row store.File
			ok, err := tx.Get(store.Files, f.SHA256, &row)
			if err != nil {
				return err
			}
			if ok && len(row.For) == 0 && row.For != nil && !row.Seen.Equal(store.Dropped) {
				drop = append(drop, f)
			}
		}
		return nil
	})
	if err != nil || len(drop) == 0 {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.tx(func(w *txn) error { w.drop = append(w.drop, drop...); return nil })
}

// checkHeld checks the files a worker reports for s, and waits until they would
// survive the queue's machine. Call without q.mu.
func (q *Queue) checkHeld(ctx context.Context, field string, s contract.Spec, files contract.FileManifest) error {
	err := q.mayKeep(s, files)
	if err == nil {
		err = q.statAll(ctx, field, true, files)
	}
	if err == nil {
		err = q.protect(ctx, s, files)
	}
	return err
}

// holdLocal secures the checkpoint parts before the decision that names them.
func (q *Queue) holdLocal(ctx context.Context, s contract.Spec, files contract.FileManifest) (func(), []contract.FileRef, error) {
	b, ok := q.cfg.Blobs.(interface {
		HoldLocal(context.Context, map[string]int, []contract.FileRef) (func(), []contract.FileRef, error)
	})
	if !ok || len(files) == 0 {
		return func() {}, nil, nil
	}
	return b.HoldLocal(ctx, s.FileOwners(), refs(files))
}

// specOf is a live job's spec. Caller holds q.mu.
func (q *Queue) specOf(id string) contract.Spec {
	if j := q.jobs[id]; j != nil {
		return j.Spec
	}
	return contract.Spec{}
}

// protect returns once files, which s is about to hold, would survive the
// queue's machine. Call without q.mu, before the decision that names them.
func (q *Queue) protect(ctx context.Context, s contract.Spec, files contract.FileManifest) error {
	err := q.protectFor(ctx, s.FileOwners(), refs(files))
	var api *contract.APIError
	if errors.As(err, &api) && api.Code == contract.CodeFileStaysHome {
		err = errors.Join(err, q.letGo(files))
	}
	return err
}

// checkFiles waits for second copies of owner's files while it checks what the
// specs' inputs need. Those can include wheels, which wait for copies too, and a
// submission has one time limit for all of it.
func (q *Queue) checkFiles(ctx context.Context, owner contract.Spec, files contract.FileManifest, specs ...contract.Spec) (findings []error, err error) {
	all := make([][]error, len(specs))
	var wg sync.WaitGroup
	if q.cfg.CheckInputs != nil {
		for i, s := range specs {
			wg.Go(func() { all[i] = q.cfg.CheckInputs(ctx, s) })
		}
	}
	err = q.protect(ctx, owner, files)
	wg.Wait()
	return slices.Concat(all...), err
}

func (q *Queue) protectFor(ctx context.Context, owners map[string]int, files []contract.FileRef) error {
	b, ok := q.cfg.Blobs.(copyKeeper)
	if !ok || len(files) == 0 {
		return nil
	}
	named := make([]contract.OwnedFile, 0, len(files))
	for _, ref := range files {
		named = append(named, contract.OwnedFile{FileRef: ref, For: owners})
	}
	return b.Protect(ctx, named)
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
				return reupload(field, name, ref)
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
		for name, ref := range m {
			if q.fileFenced(ref, epoch) {
				return reupload(field, name, ref)
			}
		}
	}
	return nil
}

// Caller holds q.mu.
func (q *Queue) fileFenced(ref contract.FileRef, epoch uint64) bool {
	return q.condemned[ref.SHA256] || q.fence[ref.SHA256] > epoch
}

// reupload is the retryable refusal of named bytes retention removed or is
// removing: the sender uploads them again and retries.
func reupload(field, name string, ref contract.FileRef) error {
	return &contract.APIError{Status: 503, Code: contract.CodeFileStoreBusy, Field: field, RetryAfter: time.Second,
		Message: fmt.Sprintf("file %q (%s) was removed by retention or is being removed; upload it again (myce file put) and retry", name, ref.SHA256)}
}

// prepareJobs freezes each piece's execution identity before taking q.mu.
func prepareJobs(spec contract.Spec, fp, notify string) []*store.Job {
	return prepareJobsWithIDs(spec, fp, notify, func(int) string { return newID() })
}

// shareInputs stores the files a fan-out's jobs have in common once.
func shareInputs(jobs []*store.Job) (store.SharedInputs, error) {
	parent := jobs[0]
	common, _ := splitFiles(parent.Spec.Files)
	if len(jobs) == 1 || len(common) == 0 {
		return store.SharedInputs{}, nil
	}
	shared, err := store.ShareInputs(common)
	if err != nil {
		return shared, err
	}
	private := contract.FileManifest{}
	for name, ref := range parent.Spec.Files {
		if strings.HasPrefix(name, piecePrefix) {
			private[name] = ref
		}
	}
	parent.TakeInputs(shared, private)
	for _, j := range jobs[1:] {
		j.TakeInputs(shared, j.OwnInputs)
	}
	return shared, nil
}

func prepareJobsWithIDs(spec contract.Spec, fp, notify string, id func(int) string) []*store.Job {
	sib, program := spec.SiblingRecipe(), spec.ProgramRecipe()
	j := submissionJob(spec, fp, notify, id)
	j.WorkRecipe, j.Program, j.MemoryRecipe = sib, program, spec.MemoryRecipe()
	j.CheckoutMemoryRecipe = checkoutMemoryRecipe(j)
	j.NameEnvironment()
	jobs := []*store.Job{j}
	files, own := splitFiles(spec.Files)
	common := store.SharedInputs{Files: &contract.SharedFiles{Files: files}}
	for i := range j.Children {
		child := submissionPiece(spec, j.ID, j.Children[i], i)
		child.TakeInputs(common, own[child.Piece])
		child.WorkRecipe, child.MemoryRecipe = sib, child.Spec.MemoryRecipe()
		child.EnvironmentID = j.EnvironmentID
		child.Program = child.Spec.PieceProgram(program, pieceArgs(child.Spec, spec), child.OwnInputs)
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
	w.name(parent.Spec, refs(stored(parent.Spec))...)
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
// window is suspended for as long as the wait is Mycelium's to end.
func (q *Queue) startBy(j *store.Job, now time.Time) *time.Time {
	if j.StartBy == nil || j.StartWait == nil {
		return j.StartBy
	}
	return tptr(j.StartBy.Add(max(0, now.Sub(*j.StartWait))))
}

// endStartWait ends such a wait, keeping the deadline it moved to.
func (q *Queue) endStartWait(j *store.Job, now time.Time) {
	j.StartBy, j.StartWait = q.startBy(j, now), nil
}

// pausesWindow names the plan's waits that pause a relative start window:
// an environment or check not ready yet, room or disk held by other work
// (including a fan-out limit or a machine an operator took off), or a release
// in progress. A route that can't start at all, a silent machine and a slow
// launch still count against it.
func pausesWindow(code string) bool {
	switch code {
	case contract.ReasonPreparing, contract.ReasonDiskHeadroom,
		contract.ReasonWaitingForRoom, contract.ReasonBehindHigher, contract.ReasonFasterElsewhere,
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

// pieceArgs is what a piece adds to its parent's command or arguments.
func pieceArgs(piece, parent contract.Spec) []string {
	args := func(s contract.Spec) []string {
		switch {
		case s.ExtensionDigest != "":
			return s.Args
		case s.Execution != nil:
			return s.Execution.Main.Command
		}
		return s.Run.Command
	}
	return args(piece)[min(len(args(parent)), len(args(piece))):]
}

// splitFiles separates the files every piece gets from those named for one.
func splitFiles(files contract.FileManifest) (common contract.FileManifest, own map[string]contract.FileManifest) {
	common, own = contract.FileManifest{}, map[string]contract.FileManifest{}
	for name, ref := range files {
		rest, private := strings.CutPrefix(name, piecePrefix)
		if !private {
			common[name] = ref
			continue
		}
		piece, rest, _ := strings.Cut(rest, "/")
		if own[piece] == nil {
			own[piece] = contract.FileManifest{}
		}
		own[piece][rest] = ref
	}
	return common, own
}

// inputsHeld reports whether j's live parent holds the files they share. It
// also keeps them for retention when it finishes, so a fan-out names them
// once and not once per piece.
func inputsHeld(j, parent *store.Job) bool {
	return j.Inputs != "" && parent != nil && !parent.State.Terminal() && parent.Inputs == j.Inputs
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
	if len(findings) == 0 && s.EffectiveClass() == "production" {
		made, source := q.upstream(w, a).rebuilt, p.ID
		if p.Trial != nil || !p.State.Terminal() && a.Piece == "" {
			made = p.RebuiltIn(a.Outputs, q.pieces[p.ID].rebuilt) // some of it is known before it ends
		}
		if p.Trial != nil {
			source = p.Trial.Source
		}
		if len(made) > 0 {
			return apiErr(409, contract.CodeResultRebuilt, rebuiltResult(source, made))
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
	v := contract.JobView{ResidentStage: s.AuthoringOrigin == "pipeline_replica", Allowed: q.policy.AllowedMachines(s), Excluded: s.ExcludedMachines,
		Closed: q.policy.Closed(s.EffectiveClass()), PinHost: host, PinDevice: device, NeedsNAS: s.NeedsNAS()}
	setDisk(&v, &store.Job{Spec: s})
	return v
}

func (q *Queue) staticMachine(m *machine) contract.MachineView {
	inv := admissionInventory(&m.rec)
	mv := contract.MachineView{ID: m.rec.ID, Inventory: inv, Sample: m.sample.WithInteractiveReserve(m.rec.InteractiveReserveGB), Role: inv.Role}
	// Use the same image evidence as placement when checking the storage
	// ceiling.
	mv.Ready, mv.BuildStaging = m.ready, m.buildStaging
	return mv
}

// checkPossible refuses requests contradicting themselves or project policy.
func (q *Queue) checkPossible(s contract.Spec, variants []contract.Variant) error {
	j := q.staticJob(s)
	if j.Allowed != nil && !slices.ContainsFunc(j.Allowed, func(m string) bool { return !slices.Contains(j.Excluded, m) }) {
		why := "no machine satisfies the job and project machine restrictions"
		for _, m := range s.AllowedMachines {
			if j.Closed[m] != "" {
				why += "; " + j.Closed[m]
			}
		}
		return apiErr(400, contract.CodeNoQualifiedTarget, why)
	}
	if !slices.ContainsFunc(variants, func(v contract.Variant) bool { return !v.PlatformConflict }) {
		return apiErr(400, contract.CodeNoQualifiedTarget, "needs.platform excludes every way to run this job")
	}
	return nil
}

// Refuse only when each compatible route reports a missing prerequisite.
func (q *Queue) checkRequiredCapabilities(s contract.Spec, variants []contract.Variant) error {
	checkTools := s.EffectiveClass() != "production" && s.After == nil &&
		slices.ContainsFunc(variants, func(v contract.Variant) bool { return len(v.Tools) > 0 })
	if !checkTools && !s.NeedsNAS() {
		return nil
	}
	j := q.staticJob(s)
	j.Class = s.EffectiveClass()
	missing, now := map[string]bool{}, q.clock.Now()
	missingNAS := false
	for _, m := range q.machines {
		mv := q.staticMachine(m)
		for i := range variants {
			v := &variants[i]
			switch why, _ := j.Never(v, &mv, true); why {
			case contract.NASRootRequired:
				missingNAS = true
				continue
			case "":
			default:
				continue
			}
			if !checkTools {
				return nil
			}
			why, _ := j.Never(v, &mv, false)
			tool, absent := strings.CutPrefix(why, "missing tool ")
			if !absent || !q.machineView(m, now, nil).Fresh {
				return nil // available, not checked, blocked for another reason, or offline and may return with it
			}
			missing[tool] = true
		}
	}
	var findings []string
	if missingNAS {
		findings = append(findings, contract.NASRootRequired)
	}
	switch {
	case len(missing) == 1 && missing["xcodebuild"]:
		findings = append(findings, "No compatible computer reports full Xcode; retry when one is available or ask whoever runs the computers")
	case len(missing) > 0:
		findings = append(findings, "No compatible computer reports the required tools: "+strings.Join(slices.Sorted(maps.Keys(missing)), ", ")+
			"; add them to the project lock or send them with the job, or ask whoever runs the computers to install them")
	}
	if len(findings) == 0 {
		return nil
	}
	return apiErr(400, contract.CodeNoQualifiedTarget, strings.Join(findings, ". "))
}

// checkLoadable refuses a model that no registered machine can hold. Its
// caller can use another model instead of waiting for a machine.
func (q *Queue) checkLoadable(s contract.Spec, variants []contract.Variant) error {
	j := q.staticJob(s)
	reasons := map[string]bool{}
	for _, m := range q.machines {
		mv := q.staticMachine(m)
		for i := range variants {
			_, why := pour.StaticFit(&j, &variants[i], &mv)
			if why == "" {
				return nil
			}
			reasons[why] = true
		}
	}
	if len(reasons) == 0 {
		return nil
	}
	return apiErr(400, contract.CodeNoQualifiedTarget,
		"no registered machine can run this job: "+strings.Join(slices.Sorted(maps.Keys(reasons)), ". "))
}

func gibBytes(b uint64) string { return fmt.Sprintf("%.1f GiB", float64(b)/(1<<30)) }
