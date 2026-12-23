package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/shared"
	"mycelium/v7/store"
)

// Project from one immutable generation, including retained jobs and
// attempts. Only the private image is locked by the shared reply builders.
func (m *Member) projection(v *paged.View, placement bool) (queueView, *plannerState, error) {
	f, err := m.choices(v.Root().Term, 0)
	if err != nil {
		return queueView{}, nil, err
	}
	// Samples carry the term of the decision that wrote them; a view reads
	// them at its own committed term, or every machine looks silent.
	f.Term = v.Root().Term
	// Resolve and idle handback need the same committed observations as
	// placement, even without a warm projection. A job lookup does not.
	state, err := m.exec.plannerAt(v, f.Term, placement)
	if err != nil {
		return queueView{}, nil, err
	}
	q, _, _ := m.exec.controlPlanImage(state, f)
	q.cfg.Portability = environment.JobPortability
	return queueView{Queue: q, pin: v, finished: &m.exec.finished}, state, nil
}

func resolveJob(v *paged.View, id string) (string, error) {
	if id != "" {
		if _, err := store.PagedData(v, store.Jobs, id); err == nil {
			return id, nil
		} else if !errors.Is(err, paged.ErrMissing) {
			return "", err
		}
		var found string
		err := planRows(v, store.Jobs, func(v *paged.View, row int64) error {
			var key bytes.Buffer
			if err := store.CopyColumn(v, store.Jobs, row, "id", &key); err != nil {
				return err
			}
			if strings.HasPrefix(key.String(), id) {
				if found != "" {
					return apiErr(409, contract.CodeJobAmbiguous, "job ID prefix is ambiguous; use a longer ID")
				}
				found = key.String()
			}
			return nil
		})
		if err != nil || found != "" {
			return found, err
		}
	}
	return "", apiErr(404, contract.CodeJobUnknown, "job is unknown")
}

func (q queueView) pinnedJob(id string) (*store.Job, error) {
	full, err := resolveJob(q.pin, id)
	if err != nil {
		return nil, err
	}
	if j := q.jobs[full]; j != nil {
		return j, nil
	}
	j, err := loadJob(q.pin, full)
	if err != nil {
		return nil, err
	}
	if j.SpecRef != 0 {
		j.Spec.Files, err = planManifests{}.files(q.pin, j)
		if err != nil {
			return nil, err
		}
	}
	return &j.Job, nil
}

func (q queueView) pinnedRetained(cutoff int64, visit func(*store.Job) error) error {
	return q.finished.retained(q.pin, cutoff, func(_ int64, id string) error {
		// Views read names, projects, classes and checkpoints, never a
		// finished job's input manifest.
		j, err := q.finished.expanded(q.pin, id, func() (*store.Job, error) {
			j, err := loadWorkerJob(q.pin, id)
			if err != nil {
				return nil, err
			}
			return &j.Job, nil
		})
		if err != nil || !j.State.Terminal() || j.FinishedAt == nil || j.FinishedAt.UnixNano() < cutoff {
			return err
		}
		return visit(j)
	})
}

func (q queueView) jobAttempts(id string, visit func(*store.Attempt) error) error {
	if q.pin == nil {
		return q.read(func(tx *store.Tx) error { return tx.Attempts("job = ?", []any{id}, visit) })
	}
	return store.LookupRows(q.pin, store.Attempts, "job", id, func(row int64) error {
		var raw bytes.Buffer
		if err := store.CopyColumn(q.pin, store.Attempts, row, "data", &raw); err != nil {
			return err
		}
		data, err := loadAttempt(q.pin, raw.Bytes())
		if err != nil {
			return err
		}
		var a store.Attempt
		if err := json.Unmarshal(data, &a); err != nil {
			return err
		}
		return visit(&a)
	})
}

func (m *Member) jobAt(v *paged.View, id string) (contract.Job, error) {
	q, _, err := m.projection(v, false)
	if err != nil {
		return contract.Job{}, err
	}
	return m.exec.jobAt(v, q, id)
}

// jobAt reads one job from a projection. The plan image loads only live
// jobs' extensions, so a finished job's own registration is read here; its
// status names the extension it ran exactly as it did while running (#2050).
func (e *executor) jobAt(v *paged.View, q queueView, id string) (contract.Job, error) {
	if !e.returned || v.Projection() != nil {
		q.statusPeaks = &e.statusPeaks
	}
	j, err := q.find(id)
	if err != nil {
		return contract.Job{}, err
	}
	if digest := j.Spec.ExtensionDigest; digest != "" && q.exts[digest].Digest == "" {
		ext, err := demandExtension(v, digest)
		if err != nil {
			return contract.Job{}, err
		}
		q.exts[digest] = *ext
	}
	if !j.State.Terminal() {
		if q.obs, err = e.finishedRuns(v); err != nil {
			return contract.Job{}, err
		}
	}
	for _, child := range j.Children {
		if q.jobs[child] == nil {
			c, err := q.pinnedJob(child)
			if err != nil {
				return contract.Job{}, err
			}
			q.jobs[child] = c
		}
	}
	q.mu.Lock()
	return q.readJob(j, nil)
}

// Observations without a sibling key read their source job, parent,
// spec, files and project label. Keep one selection index per immutable
// set of recipe inputs. Older pins retain their own index during a swap.
type statusPeakIndex struct {
	mu      sync.Mutex
	sources [5][32]byte
	rows    *indexedRows[contract.Observation]
}

func (cache *statusPeakIndex) forPin(v *paged.View) (*indexedRows[contract.Observation], error) {
	jobs, indexed, err := rowStamp(v, store.Jobs, math.MinInt64, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	if !indexed {
		return new(indexedRows[contract.Observation]), nil
	}
	sources := [5][32]byte{jobs[0], jobs[1]}
	for i, space := range []paged.Space{paged.Manifest, paged.Target} {
		first := paged.Key{Space: space}
		last := paged.Key{Space: space, Owner: math.MaxUint64, Seq: math.MaxUint64, Ordinal: math.MaxUint64}
		sources[i+2], _, err = v.RangeDigest(first, last)
		if err != nil {
			return nil, err
		}
	}
	// An observation loses its source at logical detachment, before
	// the underlying columns change.
	sources[4], _, err = v.RangeDigest(store.DetachingFamily, store.DetachingFamily)
	if err != nil {
		return nil, err
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.rows == nil || cache.sources != sources {
		cache.sources = sources
		cache.rows = new(indexedRows[contract.Observation])
	}
	return cache.rows, nil
}

// Detailed status only needs clean sibling peaks for portability advice.
// Rebuild the affected observation groups once, without reconstructing
// inventory, attempts or memory recipes used exclusively by placement.
func (q queueView) reportPeaks(work contract.WorkKey) (learn.PoolPeaks, []contract.Observation, error) {
	var learned struct {
		CleanPeaks map[contract.WorkKey]learn.PoolPeaks `json:"clean_peaks"`
	}
	if _, err := pagedRow(q.pin, store.Settings, learnedSetting, &learned); err != nil {
		return learn.PoolPeaks{}, nil, err
	}
	recipes := map[string]contract.WorkKey{}
	index, err := q.statusPeaks.forPin(q.pin)
	if err != nil {
		return learn.PoolPeaks{}, nil, err
	}
	rows, err := index.read(q.pin, store.Observations, func(v *paged.View, row int64) (contract.Observation, bool, error) {
		var o contract.Observation
		if err := readJSON(v, store.Column(store.Observations, row, "data"), &o); err != nil {
			return o, false, err
		}
		if !o.Peaks["ram"].Clean && !o.Peaks["card"].Clean {
			return o, false, nil
		}
		if !isWorkRecipe(o.Work) && o.Job != "" {
			var err error
			o.Work, err = statusRecipe(v, recipes, o.Job)
			if errors.Is(err, paged.ErrMissing) {
				return o, false, nil
			}
			if err != nil {
				return o, false, err
			}
		}
		return contract.Observation{Work: o.Work, Peaks: o.Peaks}, true, nil
	})
	return learned.CleanPeaks[work], rows, err
}

// Every piece uses its parent's sibling recipe. Keep just its digest
// across observations. A seed already holds the original files in the
// source cell. Native specs keep the input dictionary separately.
func statusRecipe(v *paged.View, recipes map[string]contract.WorkKey, id string) (contract.WorkKey, error) {
	if work, ok := recipes[id]; ok {
		return work, nil
	}
	j, err := loadControl(v, id)
	if err != nil {
		return "", err
	}
	if j.Parent != "" {
		id = j.Parent
		if work, ok := recipes[id]; ok {
			return work, nil
		}
		j, err = loadControl(v, id)
		if err != nil {
			return "", err
		}
	}
	key := paged.Key{Space: paged.JobSpec, Owner: j.SpecRef}
	spec := j.Spec
	switch {
	case j.SpecRef >= 1<<63:
		var source struct{ Spec contract.Spec }
		if err := readJSON(v, key, &source); err != nil {
			return "", err
		}
		spec = source.Spec
	case j.SpecRef != 0:
		spec = contract.Spec{}
		if err := readJSON(v, key, &spec); err != nil {
			return "", err
		}
		j.Spec = spec
		spec.Files, err = planManifests{}.files(v, j)
		if err != nil {
			return "", err
		}
	case j.ProjectRef != 0:
		if err := readJSON(v, store.ProjectKey(j.ProjectRef, true), &spec.Project); err != nil {
			return "", err
		}
	}
	recipes[id] = spec.SiblingRecipe()
	return recipes[id], nil
}

func (m *Member) Job(ctx context.Context, id string) (out contract.Job, err error) {
	err = m.bulkRead(ctx, func(v *paged.View) error {
		var err error
		out, err = m.jobAt(v, id)
		return err
	})
	return out, err
}

// CheckpointForMirror reads the file manifest omitted from the compact view.
// A newer generation or a detached job supersedes the mirror's snapshot.
func (m *Member) CheckpointForMirror(ctx context.Context, id string, generation int64) (out *contract.FileCheckpoint, err error) {
	err = m.bulkRead(ctx, func(v *paged.View) error {
		j, err := loadControl(v, id)
		if errors.Is(err, paged.ErrMissing) {
			return nil
		}
		if err != nil {
			return err
		}
		c := j.Checkpoint
		if c == nil || c.Generation != generation ||
			(j.State.Terminal() && j.FinishedAt != nil && m.clock.Now().After(j.FinishedAt.Add(DefaultFileRetention))) {
			return nil
		}
		files := c.Files
		if j.CheckpointRef != 0 {
			files, err = readFileRange(v, paged.Key{Space: paged.Checkpoint, Owner: j.CheckpointRef})
			if err != nil {
				return err
			}
		}
		out = &contract.FileCheckpoint{Generation: c.Generation, Files: files}
		return nil
	})
	return out, err
}

func (m *Member) jobRequest(ctx context.Context, req command.Request, body any) (out contract.Job, err error) {
	err = m.request(ctx, req, body, 0, false, func(v *paged.View, r decisionReceipt, _ *paged.Root) error {
		var id string
		if err := json.Unmarshal(r.Result, &id); err != nil {
			return err
		}
		var err error
		out, err = m.jobAt(v, id)
		return err
	})
	return out, err
}

// Record the configured window so replay never consults a peer's local settings.
type attachNotifyInput struct {
	contract.AttachNotifyRequest
	Retention time.Duration
}

func (m *Member) AttachNotify(ctx context.Context, id string, r contract.AttachNotifyRequest) (string, error) {
	// Check existing replacements against the committed delivery index outside
	// the writer. A concurrent replacement still suppresses the original POST.
	if err := m.bulkRead(ctx, func(v *paged.View) error {
		idx := &m.exec.deliveries
		links, err := idx.replacements.read(v, store.Jobs, idx.replacementJob)
		if err != nil {
			return err
		}
		cutoff := m.clock.Now().Add(-max(m.config.FileRetention, contract.WebhookRetention))
		for _, link := range links {
			if link.id != id || link.finished != nil && link.finished.Before(cutoff) {
				continue
			}
			j, err := loadControl(v, id)
			if errors.Is(err, paged.ErrMissing) {
				return nil
			}
			if err != nil {
				return err
			}
			if j.Notify != "" || j.TargetRef != 0 {
				return nil
			}
			matches, err := j.projectMatches(v, r.Project)
			if err != nil {
				return err
			}
			if matches {
				return supersededCompletion()
			}
			break
		}
		return nil
	}); err != nil {
		return "", err
	}
	var delivery string
	input := attachNotifyInput{r, m.config.FileRetention}
	err := m.request(ctx, command.Request{Op: command.AttachNotify, First: id}, input, 0, false, receiptValue(&delivery))
	return delivery, err
}

func (m *Member) Reprioritize(ctx context.Context, id string, r contract.PriorityRequest) (contract.Job, error) {
	return m.jobRequest(ctx, command.Request{Op: command.Reprioritize, First: id}, r)
}

func (m *Member) Pause(ctx context.Context, id string, r contract.PauseJobRequest) (contract.Job, error) {
	return m.jobRequest(ctx, command.Request{Op: command.Pause, First: id}, r)
}

// The job digest binds the immutable input, checkpoint and dependency
// manifests. The expiry revision proves their ordered availability checks
// still hold. A newer revision requires rechecking the job outside the writer.
type resumeInput struct {
	contract.ResumeJobRequest
	JobDigest      [32]byte `json:"job_digest,omitempty"`
	ExpiryRevision uint64   `json:"expiry_revision,omitempty"`
	term           uint64   // leadership that verified the bytes and tracked overlapping expiry
}

var errResumeExpiryMoved = errors.New("file expiry advanced during resume verification")

func readFileExpiryRevision(v *paged.View) (uint64, error) {
	var revision uint64
	err := readJSON(v, maintenanceKey(fileExpiryRevision, 0), &revision)
	if errors.Is(err, paged.ErrMissing) {
		err = nil
	}
	return revision, err
}

func (r resumeInput) check(v *paged.View, id string) error {
	key, err := controlJobKey(v, id)
	if err != nil {
		if errors.Is(err, paged.ErrMissing) {
			return apiErr(409, "job_pause_revision_conflict", "the job changed during resume verification")
		}
		return err
	}
	digest, err := store.DataDigest(v, key)
	if err != nil {
		return err
	}
	if digest != r.JobDigest {
		return apiErr(409, "job_pause_revision_conflict", "the job changed during resume verification")
	}
	revision, err := readFileExpiryRevision(v)
	if err == nil && revision != r.ExpiryRevision {
		return errResumeExpiryMoved
	}
	return err
}

type resumeFile struct {
	ref        contract.FileRef
	checkpoint bool
}

func readResumeInput(v *paged.View, id string, request contract.ResumeJobRequest) (resumeInput, map[string]resumeFile, error) {
	input := resumeInput{ResumeJobRequest: request}
	row, err := loadControl(v, id)
	if err != nil || !recoverableCheckpoint(&row.Job) || row.PauseRevision != request.IfRevision {
		return input, nil, err
	}
	key, err := controlJobKey(v, id)
	if err != nil {
		return input, nil, err
	}
	input.JobDigest, err = store.DataDigest(v, key)
	if err != nil {
		return input, nil, err
	}
	required, err := resumeRequiredFiles(v, row)
	if err != nil {
		return input, nil, err
	}
	input.ExpiryRevision, err = readFileExpiryRevision(v)
	if err != nil {
		return input, nil, err
	}
	for sha := range required {
		if err := checkRecoveryFile(v, sha); err != nil {
			return input, nil, err
		}
	}
	return input, required, nil
}

func resumeRequiredFiles(v *paged.View, row *pagedJob) (map[string]resumeFile, error) {
	job, err := expandJob(v, row, true)
	if err != nil {
		return nil, err
	}
	required := map[string]resumeFile{}
	add := func(file contract.FileRef, checkpoint bool) {
		if file.SHA256 != "" {
			required[file.SHA256] = resumeFile{file, checkpoint || required[file.SHA256].checkpoint}
		}
	}
	if err := job.streamFiles(v, func(_ string, file contract.FileRef) error {
		add(file, false)
		return nil
	}); err != nil {
		return nil, err
	}
	manifests := []contract.FileManifest{stored(job.Spec)}
	if job.Dependency != nil {
		manifests = append(manifests, job.Dependency.Files)
	}
	for _, manifest := range manifests {
		for _, file := range manifest {
			add(file, false)
		}
	}
	add(job.Checkpoint.Marker, true)
	for _, file := range job.Checkpoint.Files {
		add(file, true)
	}
	return required, nil
}

func (m *Member) verifyResume(ctx context.Context, id string, request contract.ResumeJobRequest) (string, resumeInput, map[string]resumeFile, error) {
	var full string
	var input resumeInput
	var required map[string]resumeFile
	err := m.bulkRead(ctx, func(v *paged.View) error {
		var err error
		full, err = resolveJob(v, id)
		if err == nil {
			input, required, err = readResumeInput(v, full, request)
		}
		return err
	})
	if err != nil || len(required) == 0 {
		return full, input, required, err
	}
	if m.config.Blobs == nil {
		return "", input, nil, apiErr(410, contract.CodeResultExpired, "files required to resume this job are unavailable")
	}
	for _, sha := range slices.Sorted(maps.Keys(required)) {
		file := required[sha]
		check := m.config.Blobs.Stat
		if file.checkpoint {
			check = m.config.Blobs.VerifyCheckpoint
		}
		present, err := check(ctx, file.ref)
		if err != nil {
			return "", input, nil, err
		}
		if !present {
			return "", input, nil, apiErr(410, contract.CodeResultExpired, "files required to resume this job are unavailable")
		}
	}
	return full, input, required, nil
}

func checkRecoveryFile(v *paged.View, sha string) error {
	generation, err := currentGeneration(v, sha)
	if err != nil {
		return err
	}
	if generation == removedGeneration {
		return apiErr(410, contract.CodeResultExpired, "files required to resume this job have expired")
	}
	return requireReconciledFile(v, sha)
}

// Track the expiry batches overlapping a verification. The gate orders
// their publication against resume admission while check-ins keep using
// the ordinary writer. Resume verifies manifests and blobs before taking the gate.
type resumeCheck struct {
	touched map[string]bool
}

func (m *Member) expireFileRequest(ctx context.Context, op command.Op, body any, items []sweepItem) error {
	m.fileExpiry.Lock()
	defer m.fileExpiry.Unlock()
	if err := m.request(ctx, command.Request{Op: op}, body, 0, true, nil); err != nil {
		return err
	}
	select {
	case m.fileReclaimSignal() <- struct{}{}:
	default:
	}
	for check := range m.resumeChecks {
		for _, item := range items {
			check.touched[item.File.SHA256] = true
		}
	}
	return nil
}

func (m *Member) resumeVerified(ctx context.Context, id string, r contract.ResumeJobRequest) (contract.Job, error) {
	term := m.LeaderTerm()
	if term == 0 {
		return contract.Job{}, shared.ErrUnavailable
	}
	check := &resumeCheck{touched: map[string]bool{}}
	m.fileExpiry.Lock()
	if m.resumeChecks == nil {
		m.resumeChecks = make(map[*resumeCheck]struct{})
	}
	m.resumeChecks[check] = struct{}{}
	m.fileExpiry.Unlock()
	full, input, required, err := m.verifyResume(ctx, id, r)
	m.fileExpiry.Lock()
	defer m.fileExpiry.Unlock()
	delete(m.resumeChecks, check)
	if err != nil {
		return contract.Job{}, err
	}
	if m.LeaderTerm() != term {
		return contract.Job{}, shared.ErrUnavailable
	}
	input.term = term
	if input.JobDigest != [32]byte{} && len(check.touched) != 0 {
		for sha := range check.touched {
			if _, used := required[sha]; used {
				return contract.Job{}, errResumeExpiryMoved
			}
		}
		// No referenced digest was touched. Bind the original verification
		// to the newer revision without rereading its manifest or blobs.
		if err := m.read(ctx, func(v *paged.View) error {
			input.ExpiryRevision, err = readFileExpiryRevision(v)
			return err
		}); err != nil {
			return contract.Job{}, err
		}
	}
	return m.jobRequest(ctx, command.Request{Op: command.Resume, First: full}, input)
}

func (m *Member) Resume(ctx context.Context, id string, r contract.ResumeJobRequest) (contract.Job, error) {
	for {
		job, err := m.resumeVerified(ctx, id, r)
		if !errors.Is(err, errResumeExpiryMoved) {
			return job, err
		}
		if err := ctx.Err(); err != nil {
			return contract.Job{}, err
		}
	}
}

func (m *Member) Cancel(ctx context.Context, id string) (contract.Cancellation, error) {
	var out contract.Cancellation
	err := m.request(ctx, command.Request{Op: command.Cancel, First: id}, nil, 0, false, receiptValue(&out))
	return out, err
}

func (m *Member) WithdrawReplica(ctx context.Context, id string) (contract.Cancellation, error) {
	var out contract.Cancellation
	err := m.request(ctx, command.Request{Op: command.WithdrawReplica, First: id}, nil, 0, false, receiptValue(&out))
	return out, err
}

func (m *Member) CancelKey(ctx context.Context, project, key string) (contract.Cancellation, error) {
	var out contract.Cancellation
	err := m.request(ctx, command.Request{Op: command.CancelKey}, map[string]string{"project": project, "submission_key": key}, 0, false, receiptValue(&out))
	return out, err
}

func (m *Member) Logs(ctx context.Context, id string, after int64) (out []contract.Log, err error) {
	err = m.bulkRead(ctx, func(v *paged.View) error {
		full, err := resolveJob(v, id)
		if err != nil {
			return err
		}
		out, err = queueView{pin: v}.logs(full, after)
		return err
	})
	return out, err
}

func (m *Member) Ledger(ctx context.Context, id string, after, highWater, limit int) (out contract.LedgerPage, err error) {
	err = m.bulkRead(ctx, func(v *paged.View) error {
		full, err := resolveJob(v, id)
		if err != nil {
			return err
		}
		j, err := loadControl(v, full)
		if err != nil {
			return err
		}
		out, err = queueView{pin: v}.ledger(full, j.Queued, after, highWater, limit)
		return err
	})
	return out, err
}

// Key lookup precedes external checks. A bound retry may arrive after its
// files have expired. The executor validates the binding again at commit.
func (m *Member) verifySubmission(ctx context.Context, r contract.SubmitRequest) (uint64, error) {
	a := foldSubmission(r)
	var q *Queue
	var seq uint64
	err := m.bulkRead(ctx, func(v *paged.View) error {
		seq = v.Root().Sequence
		if key := a.submitted.SubmissionKey; key != "" {
			_, err := store.PagedData(v, store.Submissions, store.SubmissionID(a.submitted.Project, key))
			if !errors.Is(err, paged.ErrMissing) {
				return err
			}
		}
		cfg := m.config
		cfg.Clock = m.clock
		q = queueImage(cfg)
		if err := readPolicy(v, q); err != nil {
			return err
		}
		if err := readPlanMachines(v, q.machines, v.Root().Term); err != nil {
			return err
		}
		return m.exec.extensions.read(v, q)
	})
	if err != nil || q == nil {
		return seq, err
	}
	q.cfg.Variants = q.submissionCompiler(func(keys []string) error {
		return m.exec.data.Read(ctx, func(v *paged.View) error {
			return materializeStagingKeys(v, q, keys, nil)
		})
	})
	if r.Spec.Pipeline != nil {
		_, files, findings := q.preparePipeline(ctx, a, func(int) string { return "" })
		return seq, contract.ValidationErrors(findings, q.statAll(ctx, "pipeline.files", false, files))
	}
	if err := q.preflightSubmission(ctx, a); err != nil {
		return 0, err
	}
	return seq, a.preflight
}

func (m *Member) Submit(ctx context.Context, r contract.SubmitRequest) (contract.Job, error) {
	if r.Spec.Pipeline != nil && !m.exec.returned {
		return contract.Job{}, apiErr(400, "pipeline_unavailable", pipelineRestriction)
	}
	req := command.Request{Op: command.Submit}
	switch {
	case r.Replicas:
		req.Op = command.Replicas
	case r.QueueReplicas:
		req.Op = command.QueueReplicas
	case r.NotifyTarget != "":
		req.Op, req.First = command.SubmitNotify, r.NotifyTarget
	}
	return m.jobRequest(ctx, req, r)
}

func (m *Member) AddExtension(ctx context.Context, x contract.Extension) (contract.ExtensionRegistration, error) {
	var out contract.ExtensionRegistration
	err := m.request(ctx, command.Request{Op: command.AddExtension}, x, 0, false, receiptValue(&out))
	return out, err
}

func (m *Member) Extension(ctx context.Context, id string) (out contract.Extension, err error) {
	err = m.bulkRead(ctx, func(v *paged.View) error {
		q := queueImage(m.config)
		if err := m.exec.extensions.read(v, q); err != nil {
			return err
		}
		var err error
		out, err = q.extension(id)
		return err
	})
	return out, err
}

func (m *Member) Extensions(ctx context.Context) (out []contract.Extension, err error) {
	err = m.bulkRead(ctx, func(v *paged.View) error {
		q := queueImage(m.config)
		if err := m.exec.extensions.read(v, q); err != nil {
			return err
		}
		var err error
		out, err = q.Extensions(ctx)
		return err
	})
	return out, err
}
