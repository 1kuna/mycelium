//go:build queuecore

package myce

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strings"
	"time"

	core "mycelium/internal/queue"
)

type coreTx = core.Tx[coreRecord]

type coreSubmitConfig struct {
	corePlanningConfig
	clock            Clock
	checkpointRoot   string
	checkpointShards bool
	fileTransport    bool
	deliveryRoot     string
	files            *coreFiles
	bundles          *FileStore
	webhooks         map[string]map[string]string
}

var errCoreAdmissionChanged = errors.New("queue admission evidence changed")

func submitCore(ctx context.Context, writer *core.Queue[coreRecord], store *core.Store, config coreSubmitConfig, submitted Spec) (*Job, error) {
	if err := authorizeScopedSpec(ctx, submitted); err != nil {
		return nil, err
	}
	submitted = cloneJob(&Job{Spec: submitted}).Spec
	if _, err := submitted.FoldAdvanced(); err != nil {
		return nil, err
	}
	if submitted.SubmissionKey != "" {
		if err := validateSubmissionKey(submitted.SubmissionKey); err != nil {
			return nil, err
		}
	}
	fingerprint, err := submissionFingerprint(submitted)
	if err != nil {
		return nil, err
	}
	id, target := ID(), CompletionTarget(ctx)
	if submitted.SubmissionKey != "" {
		_, err := store.ReadRecord(ctx, coreSubmissionKey(submissionDigest(submitted.Project, submitted.SubmissionKey)).ID)
		if err == nil {
			var reused *Job
			err = writer.Write(ctx, func(tx *coreTx) error {
				var err error
				reused, err = replayCoreSubmission(tx, submitted, fingerprint, target, id)
				return err
			})
			if err != nil || reused != nil {
				return deliverCoreSubmission(config, reused, err)
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return nil, err
		}
	}

	files := submissionFiles(submitted)
	refs := make(map[FileRef]bool, len(files))
	for _, ref := range files {
		refs[ref] = true
	}
	var verifyErr error
	if config.filesBlocked && len(files) != 0 {
		verifyErr = sharedFileStoreUnready()
	} else {
		release, err := config.files.protectCoreInputs(ctx, files)
		verifyErr = err
		if release != nil {
			defer release()
		}
	}
	for {
		view, at := writer.View(), config.clock.Now()
		job, err := prepareCoreSubmittedJob(ctx, store, view, config, submitted, id, target, files, verifyErr, at)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var claimIDs []string
		var children map[string]*Job
		if err == nil {
			claimIDs, err = prepareCoreInputClaims(ctx, store, submitted.Project, refs)
			children = prepareCorePieces(config, job)
		}
		preparationErr := err
		var answer *Job
		err = writer.Write(ctx, func(tx *coreTx) error {
			var err error
			answer, err = replayCoreSubmission(tx, submitted, fingerprint, target, id)
			if err != nil || answer != nil {
				return err
			}
			if submitted.StartBy != nil && submitted.StartBy.Before(tx.Now()) {
				return rejectFieldRule("job_deadline_invalid", errors.New("start_by is already past"))
			}
			if coreSubmissionNeedsFreshView(view, tx, submitted, job, files) {
				return errCoreAdmissionChanged
			}
			if preparationErr != nil {
				return preparationErr
			}
			if err := commitCorePreparedJob(tx, job, children, fingerprint, refs, claimIDs); err != nil {
				return err
			}
			answer = job
			return nil
		})
		if errors.Is(err, errCoreAdmissionChanged) {
			continue
		}
		return deliverCoreSubmission(config, answer, err)
	}
}

func deliverCoreSubmission(config coreSubmitConfig, answer *Job, err error) (*Job, error) {
	if err != nil {
		var rule *rejectionError
		if errors.As(err, &rule) {
			message := rejectionMessages[rule.code]
			var field *fieldRuleError
			if errors.As(err, &field) {
				message = field.Error()
			}
			detail := pathDiagnostic(err)
			if detail != nil {
				message = detail.String()
			}
			err = &HTTPError{Status: 400, Code: rule.code, Message: message, PathDiagnostic: detail}
		}
		return nil, err
	}
	if answer == nil {
		return nil, errors.New("submission committed without a receipt")
	}
	copy := cloneJob(answer)
	if config.filesBlocked {
		return &copy, nil
	}
	return &copy, config.bundles.hydrateJob(&copy)
}

func coreSubmissionNeedsFreshView(view *core.View[coreRecord], tx *coreTx, s Spec, job *Job, files FileManifest) bool {
	before, _ := view.Get(coreRootKey)
	after, _ := tx.Get(coreRootKey)
	policy := after.root.Policies[s.Project]
	if !reflect.DeepEqual(before.root.Policies[s.Project], policy) ||
		!reflect.DeepEqual(before.root.PriorityPolicy, after.root.PriorityPolicy) ||
		!reflect.DeepEqual(before.root.ComponentExclusions, after.root.ComponentExclusions) {
		return true
	}
	if s.After != nil || s.ephemeral() || s.RequireTarget || s.extensionJob() || len(s.AllowedMachines) != 0 ||
		len(s.SharedInputs) != 0 || len(files) != 0 || s.Disk != nil || len(policy.AllowedMachines) != 0 ||
		policy.MaxRetainedFileBytes != 0 || policy.MaxAddedFileBytes24h != 0 ||
		(job != nil && nativeNetworkRequired(job)) {
		return !tx.UnchangedSince(view.Sequence())
	}
	return false
}

func prepareCoreSubmittedJob(ctx context.Context, store *core.Store, view *core.View[coreRecord], config coreSubmitConfig,
	submitted Spec, id, target string, files FileManifest, verificationErr error, at time.Time) (*Job, error) {
	if target != "" && config.webhooks[submitted.Project][target] == "" {
		return nil, &HTTPError{Status: 400, Code: "completion_target_unknown", Message: "completion target is not registered for the submitting project"}
	}
	s, _ := corePlacementInputs(view)
	q := &Queue{s: s, clock: observationClock{at}, root: config.checkpointRoot,
		models: config.models, environments: config.environments, memoryEvidence: config.memory,
		nasAvailable: config.nasAvailable, sharedFilesBlocked: config.filesBlocked, detachedRead: true,
		files: config.bundles, deliveryRoot: config.deliveryRoot, fileCheckpoints: config.fileTransport}
	q.shards.ready.Store(config.checkpointShards)
	if err := q.validateMachineNames(submitted.AllowedMachines); err != nil {
		return nil, err
	}
	if verificationErr != nil {
		var api *HTTPError
		if errors.As(verificationErr, &api) {
			return nil, api
		}
		return nil, reject("job_files_invalid", verificationErr)
	}
	spec := cloneJob(&Job{Spec: submitted}).Spec
	if err := q.defaultMemory(&spec); err != nil {
		return nil, specRejection(err)
	}
	submitted = cloneJob(&Job{Spec: spec}).Spec
	extensions, err := q.resolveExtensions(&spec)
	if err != nil {
		return nil, rejectFieldRule("job_program_invalid", err)
	}
	if err := q.validateAutomaticExtensionCheck(spec, extensions); err != nil {
		return nil, err
	}
	if spec.After != nil && q.s.Jobs[spec.After.Job] == nil {
		producer, err := readCoreJob(ctx, store, spec.After.Job)
		if err != nil {
			return nil, err
		}
		if producer != nil {
			q.s.Jobs[producer.ID] = producer
		}
	}
	submitted.Class = spec.Class
	if err := q.validatePieceSource(submitted); err != nil {
		if isResultExpired(err) {
			return nil, err
		}
		return nil, rejectFieldRule("job_files_invalid", err)
	}
	if err := submitted.Validate(); err != nil {
		return nil, specRejection(err)
	}
	if err := loadCoreCheckpointInputs(ctx, store, q, spec); err != nil {
		return nil, err
	}
	inputExpiries := q.checkpointInputExpiries(spec)
	for _, expiry := range inputExpiries {
		if !expiry.ExpiredAt.IsZero() {
			return nil, &HTTPError{Status: 410, Code: checkpointInputExpired, Message: expiry.removedMessage() + ". To run, " + checkpointInputReplacement + "."}
		}
	}
	if spec.ephemeral() {
		if err := coreEphemeralAdmission(q, spec, extensions, config.files); err != nil {
			return nil, err
		}
	}
	if spec.OutputDelivery == asyncNAS {
		if err := checkCoreASyncAdmission(ctx, q, spec); err != nil {
			return nil, err
		}
	}
	if err := q.validateJobExclusions(spec); err != nil {
		return nil, rejectFieldRule("job_placement_invalid", err)
	}
	if spec.hardHostPin() {
		if err := q.validateProjectPlacement(spec.Project, spec.AllowedMachines); err != nil {
			return nil, rejectFieldRule("job_placement_invalid", err)
		}
	}
	if err := normalizeJobClass(&spec); err != nil {
		return nil, specRejection(err)
	}
	if err := coreSubmissionQuota(ctx, store, q, spec, files); err != nil {
		return nil, err
	}
	limits, err := q.modelLimits(spec)
	if err != nil {
		return nil, err
	}
	if err := normalizeResources(&spec); err != nil {
		return nil, err
	}
	if !spec.extensionJob() {
		if err := lowerExecution(&spec); err != nil {
			return nil, specRejection(err)
		}
	}
	recipes, err := config.environments.resolveEnvironment(spec.Environment)
	if err != nil {
		return nil, reject("job_environment_invalid", err)
	}
	sidecars, err := config.environments.resolveSidecarEnvironments(spec)
	if err != nil {
		return nil, reject("job_environment_invalid", err)
	}
	discovery, err := deriveCommandDiscovery(spec, recipes, sidecars)
	if err != nil {
		return nil, rejectFieldRule("job_environment_invalid", err)
	}
	coverage := deriveEntryCoverage(spec, recipes, discovery)
	lockTargets, lockTargetsKnown := frozenCommandLockCoverage(spec, recipes, sidecars)
	lock := environmentLock(recipes)
	if recipesNeedFreeze(recipes) ||
		slices.ContainsFunc(slices.Collect(maps.Values(sidecars)), recipesNeedFreeze) {
		if config.filesBlocked || config.bundles == nil {
			return nil, sharedFileStoreUnready()
		}
	}
	verified := map[FileRef]bool{}
	if err := config.bundles.freezeRecipes(recipes, verified, ctx); err != nil {
		return nil, reject("job_environment_invalid", err)
	}
	for _, side := range sidecars {
		if err := config.bundles.freezeRecipes(side, verified, ctx); err != nil {
			return nil, reject("job_environment_invalid", err)
		}
	}
	if !environmentPlatformsMatch(spec.Needs, recipes) {
		return nil, reject("job_environment_platform_mismatch", nil)
	}
	spec.AuthoringOrigin = submittedOrigin(submitted)
	job := &Job{ID: id, Spec: spec, State: "queued", Queued: at, Checkpoint: q.checkpointPath(id),
		EntryCoverage: coverage, CommandDiscovery: discovery, PriorityPolicy: q.priorityMatch(spec),
		FileTransport: config.fileTransport || spec.localFirst(), Extensions: extensions,
		EnvironmentRecipes: recipes, SidecarEnvironmentRecipes: sidecars, EnvironmentLock: lock,
		ModelLimits: limits, CheckpointInputExpiries: inputExpiries, Ledger: &JobLedgerInfo{Complete: true}}
	if target != "" {
		job.Completion = &CompletionState{WebhookTarget: target}
	}
	job.Spec.Environment.Files = nil
	job.PlacementIntent = submissionPlacementIntent(submitted, job)
	if lockTargetsKnown {
		job.PlacementIntent.Environment.State, job.PlacementIntent.Environment.Targets = commandLockTargets, lockTargets
	}
	if submitted.Needs.Memory == "auto" {
		hint := submitted
		_ = normalizeResources(&hint)
		job.MemoryFallback = &SizeHint{MemoryGB: max(hint.Needs.MemoryGB, submitted.SizeHint.MemoryGB),
			HostMemoryGB: max(hint.Needs.HostMemoryGB, submitted.SizeHint.HostMemoryGB)}
	}
	if err := q.sharedInputCapacityRefusal(job); err != nil {
		return nil, err
	}
	if reason := q.diskCapacityRefusal(job); reason != "" {
		return nil, &HTTPError{Status: 409, Code: "disk_headroom", Message: reason}
	}
	if coverage != nil && q.entryCoverageProduction(job) {
		return nil, rejectFieldRule("job_placement_invalid", errors.New("production entries declare explicit targets (MY-19 parity); only non-production entries may omit them"))
	}
	job.preparePlanningIdentities()
	if spec.RequireTarget || nativeNetworkRequired(job) {
		q.refreshHostMemory()
		if ok, reason := q.qualifiedTarget(job); !ok {
			return nil, &HTTPError{Status: 409, Code: "no_qualified_target", Message: reason + "; intent retained locally"}
		}
	}
	if !spec.RequireTarget {
		if err := q.validateProjectCapacity(job); err != nil {
			return nil, rejectFieldRule("job_capacity_invalid", err)
		}
	}
	return job, nil
}

func checkCoreASyncAdmission(ctx context.Context, q *Queue, s Spec) error {
	if q.deliveryRoot == "" {
		return &HTTPError{Status: 409, Code: "output_delivery_unavailable", Message: "async_nas requires queue --output-delivery-root"}
	}
	if q.files == nil || q.sharedFilesBlocked {
		return sharedFileStoreUnready()
	}
	if s.Disk == nil {
		return reject("job_files_invalid", nil)
	}
	view := q.files.snapshotCapacity(ctx)
	defer view.release()
	q.files.mu.Lock()
	capacity, payloads := view.current()
	q.files.mu.Unlock()
	need := addDiskBytes(q.outputReservations(payloads, ""), s.Disk.OutputBytes)
	protected := q.outputReservationsFor(payloads, "", true)
	return q.fileStoreAdmissionRefusal(WithFileStoreSubmission(ctx, s), capacity, payloads, need, s.Disk.OutputBytes, protected, q.priorityMatch(s).Tier == "production")
}

func coreEphemeralAdmission(q *Queue, s Spec, extensions []Extension, files *coreFiles) error {
	if err := validateEphemeralExtensions(s, extensions); err != nil {
		return rejectFieldRule("job_worker_data_unsupported", err)
	}
	if files == nil {
		return rejectFieldRule("job_worker_data_unsupported", errors.New("ephemeral worker data requires a queue file store"))
	}
	refusals := make(map[string]bool)
	for _, m := range q.s.Machines {
		if m.Gone || !s.allowsMachine(m.ID) || !q.projectAllows(s.Project, m.ID) {
			continue
		}
		refusal := ephemeralWorkerRefusal(s, m)
		if refusal == "" {
			return nil
		}
		refusals[refusal] = true
	}
	if len(refusals) == 0 {
		refusals[ephemeralRequirements] = true
	}
	return rejectFieldRule("job_worker_data_unsupported", errors.New("no permitted worker advertises "+s.ephemeralRequiredCapability()+": "+strings.Join(slices.Sorted(maps.Keys(refusals)), "; ")))
}

func prepareCorePieces(config coreSubmitConfig, job *Job) map[string]*Job {
	if job.Spec.FanOut == nil {
		return nil
	}
	job.FanOut = &FanOutProgress{Results: map[string]PieceResult{}}
	if !job.Spec.childFanOut() || job.Spec.extensionJob() {
		return nil
	}
	editor := &Queue{root: config.checkpointRoot, fileCheckpoints: config.fileTransport,
		clock: observationClock{job.Queued}, s: state{Jobs: map[string]*Job{job.ID: job}}}
	editor.shards.ready.Store(config.checkpointShards)
	editor.materializePlainPieces(job)
	delete(editor.s.Jobs, job.ID)
	return editor.s.Jobs
}

func commitCorePreparedJob(tx *coreTx, job *Job, children map[string]*Job, fingerprint string, refs map[FileRef]bool, claims []string) error {
	job.Queued, job.WaitingSince = tx.Now(), tx.Now()
	explicit := job.Spec.StartBy != nil
	job.StartByExplicit = &explicit
	if job.Spec.Priority == "production" {
		job.StartWindow = productionStartWindow(job.Spec)
		if explicit {
			job.StartWindow = job.Spec.StartBy.Sub(job.Queued)
		}
		if job.Spec.After == nil {
			initializeStartDeadline(job, job.Queued)
		}
	}
	if job.Spec.ExtensionCheck != nil && job.Spec.ExtensionCheck.Timeout != "" {
		initializeStartDeadline(job, job.Queued)
	}
	if after := job.Spec.After; after != nil {
		job.WaitingSince = time.Time{}
		job.Dependency = &PieceBinding{Job: after.Job, Piece: after.Piece, State: "blocked"}
		producer, err := coreJobInTx(tx, after.Job)
		if err != nil {
			return err
		}
		if err := bindCoreDependency(tx, job, producer); err != nil {
			return err
		}
	}
	if err := putCoreSubmission(tx, job, fingerprint); err != nil {
		return err
	}
	for _, child := range children {
		child.Queued, child.WaitingSince = job.Queued, job.WaitingSince
		child.StartByExplicit, child.StartWindow = job.StartByExplicit, job.StartWindow
		child.Spec.StartBy = job.Spec.StartBy
		child.Dependency = job.Dependency
		if terminal(job.State) {
			child.State, child.Reason, child.FinishedAt = job.State, job.Reason, job.FinishedAt
			child.CancelledAt, child.DiagnosticCode = job.CancelledAt, job.DiagnosticCode
		}
		child.preparePlanningIdentities()
		tx.Set(coreJobKey(child.ID), &coreRecord{job: child})
	}
	return settleCoreInputClaims(tx, job.Spec.Project, refs, claims)
}

func readCoreJob(ctx context.Context, store *core.Store, id string) (*Job, error) {
	data, err := store.ReadRecord(ctx, "jobs/"+id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	j, err := decodeCoreJob(data)
	if err == nil && j.ID != id {
		err = errors.New("invalid queue job identity")
	}
	return j, err
}

func loadCoreCheckpointInputs(ctx context.Context, store *core.Store, q *Queue, spec Spec) error {
	seen := make(map[string]bool)
	load := func(id string) error {
		if id == "" || seen[id] || q.s.Jobs[id] != nil {
			return nil
		}
		seen[id] = true
		j, err := readCoreJob(ctx, store, id)
		if j != nil {
			rebaseCheckpoint(q.root, j)
			q.s.Jobs[id] = j
		}
		return err
	}
	for _, input := range spec.SharedInputs {
		for _, path := range []string{input.NAS, input.ManifestFile} {
			folder, rest, _ := strings.Cut(path, "/")
			if err := load(folder); err != nil {
				return err
			}
			id, _, _ := strings.Cut(rest, "/")
			if id != "" && checkpointShard(id) == folder {
				if err := load(id); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func coreJobInTx(tx *coreTx, id string) (*Job, error) {
	key := coreJobKey(id)
	if record, revision := tx.Get(key); revision != 0 {
		if record == nil {
			return nil, nil
		}
		return record.job, nil
	}
	data, err := tx.ReadLocal("jobs/" + id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	j, err := decodeCoreJob(data)
	if err == nil && j.ID != id {
		err = errors.New("invalid queue job identity")
	}
	return j, err
}

func editCoreJob(tx *coreTx, id string) (*Job, error) {
	key := coreJobKey(id)
	if record := tx.Edit(key); record != nil {
		return record.job, nil
	}
	j, err := coreJobInTx(tx, id)
	if err != nil || j == nil {
		return nil, err
	}
	tx.Set(key, &coreRecord{job: j})
	return tx.Edit(key).job, nil
}

func coreSubmissionInTx(tx *coreTx, digest string) (*submissionRecord, error) {
	key := coreSubmissionKey(digest)
	if record, revision := tx.Get(key); revision != 0 {
		if record == nil {
			return nil, nil
		}
		return record.submission, nil
	}
	data, err := tx.ReadLocal(key.ID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var record *submissionRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, err
	}
	return record, nil
}

// replayCoreSubmission runs before using a prepared submit. A reservation or
// an existing binding wins even if preparation for a new job failed.
func replayCoreSubmission(tx *coreTx, s Spec, fingerprint, target, jobID string) (*Job, error) {
	if s.SubmissionKey == "" {
		return nil, nil
	}
	digest := submissionDigest(s.Project, s.SubmissionKey)
	record, err := coreSubmissionInTx(tx, digest)
	if err != nil || record == nil {
		return nil, err
	}
	switch record.Kind {
	case submissionExpired:
		return nil, submissionFailure(true)
	case submissionReservation:
		if record.Created == nil {
			return nil, errors.New("submission reservation missing creation time")
		}
		cancelled := *record.Created
		j := &Job{
			ID: jobID, State: "cancelled", Reason: "cancelled before submission", Queued: cancelled,
			CancelledAt: &cancelled, FinishedAt: &cancelled,
			Spec: Spec{AuthoringOrigin: submittedOrigin(s), Project: record.Project, SubmissionKey: record.Key},
		}
		if target != "" {
			return nil, coreCompletionConflict()
		}
		tx.Set(coreJobKey(j.ID), &coreRecord{job: j})
		binding := *record
		binding.Kind, binding.JobID, binding.Fingerprint, binding.CancelledAt = submissionBinding, j.ID, fingerprint, &cancelled
		tx.Set(coreSubmissionKey(digest), &coreRecord{submission: &binding})
		reply := cloneJob(j)
		reply.SubmissionReused = true
		return &reply, nil
	case submissionBinding:
		if record.CancelledAt == nil && record.Fingerprint != fingerprint {
			return nil, submissionFailure(false)
		}
	default:
		return nil, errors.New("invalid submission receipt")
	}
	j, err := coreJobInTx(tx, record.JobID)
	if err != nil {
		return nil, err
	}
	if j == nil {
		j = record.Job
	}
	if j == nil {
		return nil, errors.New("submission binding missing durable answer")
	}
	if target != "" && (j.Completion == nil || j.Completion.WebhookTarget != target) {
		return nil, coreCompletionConflict()
	}
	reply := cloneJob(j)
	reply.SubmissionReused = true
	return &reply, nil
}

func coreCompletionConflict() error {
	return &HTTPError{Status: 409, Code: "completion_target_conflict", Message: "this submission key already belongs to a different completion binding"}
}

// putCoreSubmission records the prepared job, any supersession and its
// stable receipt together. Call after replayCoreSubmission wins no binding.
func putCoreSubmission(tx *coreTx, job *Job, fingerprint string) error {
	if id := job.Spec.Supersedes; id != "" {
		old, err := editCoreJob(tx, id)
		if err != nil {
			return err
		}
		if old == nil {
			return &HTTPError{Status: 404, Code: "job_unknown", Message: "job is unknown"}
		}
		if id == job.ID || old.Spec.Project != job.Spec.Project {
			return &HTTPError{Status: 409, Code: "job_supersedes_invalid", Message: "supersedes must name a different job in the same project"}
		}
		completionState(old).SupersededBy = job.ID
	}
	if job.Spec.SubmissionKey != "" {
		created := tx.Now()
		receipt := &submissionRecord{
			Kind: submissionBinding, Project: job.Spec.Project, Key: job.Spec.SubmissionKey,
			Fingerprint: fingerprint, JobID: job.ID, Created: &created,
		}
		tx.Set(coreSubmissionKey(submissionDigest(receipt.Project, receipt.Key)), &coreRecord{submission: receipt})
	}
	tx.Set(coreJobKey(job.ID), &coreRecord{job: job})
	markCoreJobChange(tx, job)
	return nil
}
