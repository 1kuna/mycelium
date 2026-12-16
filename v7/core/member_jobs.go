package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"sync"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/store"
)

// Project from one immutable generation, including retained jobs and
// attempts. Only the private image is locked by the shared reply builders.
func (m *Member) projection(v *paged.View) (queueView, error) {
	f, err := m.choices(v.Root().Term, 0)
	if err != nil {
		return queueView{}, err
	}
	// Samples carry the term of the decision that wrote them; a view reads
	// them at its own committed term, or every machine looks silent.
	f.Term = v.Root().Term
	q, _, _, err := m.exec.planImage(v, f)
	if err != nil {
		return queueView{}, err
	}
	q.cfg.Portability = environment.JobPortability
	return queueView{Queue: q, pin: v, finished: &m.exec.finished}, nil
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
	q, err := m.projection(v)
	if err != nil {
		return contract.Job{}, err
	}
	return m.exec.jobAt(v, q, id)
}

// jobAt reads one job from a projection. The plan image loads only live
// jobs' extensions, so a finished job's own registration is read here; its
// status names the extension it ran exactly as it did while running (#2050).
func (e *executor) jobAt(v *paged.View, q queueView, id string) (contract.Job, error) {
	q.statusPeaks = &e.statusPeaks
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
	recipes[id] = siblingRecipe(spec)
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

func (m *Member) Reprioritize(ctx context.Context, id string, r contract.PriorityRequest) (contract.Job, error) {
	return m.jobRequest(ctx, command.Request{Op: command.Reprioritize, First: id}, r)
}

func (m *Member) Pause(ctx context.Context, id string, r contract.PauseJobRequest) (contract.Job, error) {
	return m.jobRequest(ctx, command.Request{Op: command.Pause, First: id}, r)
}

// Recovering a terminal job acquires custody again. Verify the released
// files on a pin and let admission reject a concurrent expiry.
func (m *Member) verifyResume(ctx context.Context, id string, r contract.ResumeJobRequest) (string, uint64, error) {
	var seq uint64
	var full string
	var required []contract.FileRef
	err := m.bulkRead(ctx, func(v *paged.View) error {
		var err error
		full, err = resolveJob(v, id)
		if err != nil {
			return err
		}
		row, err := loadControl(v, full)
		if err != nil {
			return err
		}
		if !recoverableCheckpoint(&row.Job) || row.PauseRevision != r.IfRevision {
			return nil
		}
		seq = v.Root().Sequence
		job, err := loadJob(v, full)
		if err != nil {
			return err
		}
		required = append(required, job.Checkpoint.Marker)
		manifests := []contract.FileManifest{stored(job.Spec), job.Checkpoint.Files}
		if job.Dependency != nil {
			manifests = append(manifests, job.Dependency.Files)
		}
		for _, manifest := range manifests {
			required = append(required, refs(manifest)...)
		}
		for _, file := range required {
			if err := checkRecoveryFile(v, file.SHA256); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil || len(required) == 0 {
		return full, seq, err
	}
	if m.config.Blobs == nil {
		return "", 0, apiErr(410, contract.CodeResultExpired, "files required to resume this job are unavailable")
	}
	checked := map[contract.FileRef]bool{}
	for _, file := range required {
		if file.SHA256 == "" || checked[file] {
			continue
		}
		checked[file] = true
		present, err := m.config.Blobs.Stat(ctx, file)
		if err != nil {
			return "", 0, err
		}
		if !present {
			return "", 0, apiErr(410, contract.CodeResultExpired, "files required to resume this job are unavailable")
		}
	}
	return full, seq, nil
}

func checkRecoveryFile(v *paged.View, sha string) error {
	generation, err := currentGeneration(v, sha)
	if err != nil {
		return err
	}
	if generation == removedGeneration {
		return apiErr(410, contract.CodeResultExpired, "files required to resume this job have expired")
	}
	return nil
}

func (m *Member) Resume(ctx context.Context, id string, r contract.ResumeJobRequest) (contract.Job, error) {
	return m.jobRequest(ctx, command.Request{Op: command.Resume, First: id}, r)
}
func (m *Member) Cancel(ctx context.Context, id string) (contract.Cancellation, error) {
	var out contract.Cancellation
	err := m.request(ctx, command.Request{Op: command.Cancel, First: id}, nil, 0, false, receiptValue(&out))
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
		cfg.Variants = environment.Variants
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
	if err := q.preflightSubmission(ctx, a); err != nil {
		return 0, err
	}
	return seq, a.preflight
}

func (m *Member) Submit(ctx context.Context, r contract.SubmitRequest) (contract.Job, error) {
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
