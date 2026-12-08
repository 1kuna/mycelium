package myce

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"mycelium/internal/jobfiles"
)

// AttemptFilesRequest identifies an exact worker copy, including legacy folders
// whose cleared actor no longer records the session. Attempt numbers are unique
// within a job; neither a job prefix nor a status-page omission is authority.
type AttemptFilesRequest struct {
	Checkpoint       bool     `json:"checkpoint,omitempty"`
	CheckpointMarker *FileRef `json:"checkpoint_marker,omitempty"`
	Execution
	Machine string `json:"machine"`
}

type AttemptFilesDisposition struct {
	Reclaim bool       `json:"reclaim"`
	Reason  string     `json:"reason"`
	Until   *time.Time `json:"until,omitempty"`
	// RetainedSince is when the job finished, sent only when a positive
	// file-retention window alone keeps the files. Only then may the
	// worker's sweep reclaim them early to hold its disk floor, oldest
	// first. A zero hold, checkpoint grace or an older queue never sends it.
	RetainedSince *time.Time `json:"retained_since,omitempty"`
}

func (a API) registerAttemptFiles(mux *requestMux) {
	mux.HandleFunc("POST /api/workers/attempt-files", func(w http.ResponseWriter, r *http.Request) {
		var request AttemptFilesRequest
		if !decode(w, r, &request) {
			return
		}
		if request.ID == "" || request.Attempt < 1 || request.Machine == "" {
			respondOperation(w, nil, errors.New("exact job, attempt and machine required"), "attempt_files_invalid")
			return
		}
		q := a.Queue
		settled, err := q.settledAttemptJobs(r.Context(), []Execution{request.Execution})
		if err != nil {
			respondOperation(w, nil, err, "attempt_files_invalid")
			return
		}
		unlock, err := q.lockUploadRead(r.Context())
		if err != nil {
			respondOperation(w, nil, err, "attempt_files_invalid")
			return
		}
		disposition := q.attemptFilesDispositionWithReleaseCheck(request, settled, q.jobReleasePending)
		unlock()
		respondOperation(w, disposition, nil, "attempt_files_invalid")
	})
	// One retention pass takes one queue turn. All answers use the same
	// committed custody state, and the worker still checks its local marker
	// before removing anything.
	mux.HandleFunc("POST /api/workers/attempt-files/batch", func(w http.ResponseWriter, r *http.Request) {
		var request AttemptFilesBatchRequest
		if !decode(w, r, &request) {
			return
		}
		if request.Machine == "" || slices.ContainsFunc(request.Attempts, func(e Execution) bool { return e.ID == "" || e.Attempt < 1 }) {
			respondOperation(w, nil, errors.New("exact jobs, attempts and machine required"), "attempt_files_invalid")
			return
		}
		reply, err := a.Queue.attemptFilesBatch(r.Context(), request)
		respondOperation(w, reply, err, "attempt_files_invalid")
	})
}

// AttemptFilesBatchRequest asks about every listed attempt folder of one worker
// in one request. Dispositions come back in request order.
type AttemptFilesBatchRequest struct {
	Machine  string      `json:"machine"`
	Attempts []Execution `json:"attempts"`
}

type AttemptFilesBatchReply struct {
	Dispositions []AttemptFilesDisposition `json:"dispositions"`
}

func (q *Queue) attemptFilesBatch(ctx context.Context, request AttemptFilesBatchRequest) (AttemptFilesBatchReply, error) {
	reply := AttemptFilesBatchReply{Dispositions: make([]AttemptFilesDisposition, 0, len(request.Attempts))}
	if len(request.Attempts) == 0 {
		return reply, nil
	}
	settled, err := q.settledAttemptJobs(ctx, request.Attempts)
	if err != nil {
		return AttemptFilesBatchReply{}, err
	}
	unlock, err := q.lockUploadRead(ctx)
	if err != nil {
		return AttemptFilesBatchReply{}, err
	}
	defer unlock()
	var custody *Queue
	releasePending := func(j *Job) bool {
		if custody == nil {
			// Build the same custody relationships once for the batch. A
			// per-attempt lookup would rescan every retained job and receipt.
			custody = q.cancellationObservation()
		}
		return custody.jobReleasePending(j)
	}
	for _, e := range request.Attempts {
		if err := ctx.Err(); err != nil {
			return AttemptFilesBatchReply{}, err
		}
		reply.Dispositions = append(reply.Dispositions, q.attemptFilesDispositionWithReleaseCheck(AttemptFilesRequest{Execution: e, Machine: request.Machine}, settled, releasePending))
	}
	return reply, nil
}

// settledAttemptJobs reads, outside q.mu, the committed rows of the named jobs
// that are not resident. One retention pass names thousands of folders, and
// reading them under the lock would hold check-ins behind it.
func (q *Queue) settledAttemptJobs(ctx context.Context, attempts []Execution) (map[string]*Job, error) {
	unlock, err := q.lockUploadRead(ctx)
	if err != nil {
		return nil, err
	}
	settled := map[string]*Job{}
	for _, e := range attempts {
		if q.s.Jobs[e.ID] == nil {
			settled[e.ID] = nil
		}
	}
	reader := q.committedReader()
	unlock()
	if reader == nil {
		return settled, nil
	}
	for id := range settled {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		_, j, err := readCommittedJob(reader, id)
		if err != nil {
			return nil, err
		}
		settled[id] = j
	}
	return settled, nil
}

// q.mu held; metadata only. A positive file policy is the existing operator's
// expiry authority. Zero and unknown history never grant deletion by age.
// settled holds the committed rows read before the lock.
func (q *Queue) attemptFilesDispositionWithReleaseCheck(r AttemptFilesRequest, settled map[string]*Job, releasePending func(*Job) bool) AttemptFilesDisposition {
	keep := func(reason string) AttemptFilesDisposition { return AttemptFilesDisposition{Reason: reason} }
	j := q.s.Jobs[r.ID]
	if j == nil {
		j = settled[r.ID]
	}
	if _, read := settled[r.ID]; j == nil && read && q.records != nil {
		// No committed row: only a removed job's keyed answer remains.
		if answer := q.s.Submissions[q.records.bindings[r.ID]]; answer != nil && answer.Kind == submissionBinding && answer.JobID == r.ID {
			j = answer.Job
		}
	} else if j == nil {
		j = q.retainedJob(r.ID)
	}
	if j == nil {
		return keep("unknown_job")
	}
	released := false
	if j.Attempt == r.Attempt && j.Machine == r.Machine {
		released = j.ReleaseConfirmed
	}
	for _, copy := range j.Copies {
		if copy.Attempt == r.Attempt && copy.Machine == r.Machine {
			released = copy.ReleaseConfirmed || released
		}
	}
	if !released {
		return keep("unresolved_custody")
	}
	if r.Checkpoint {
		if j.Spec.localFiles() && r.CheckpointMarker != nil && r.Attempt < j.Attempt &&
			!j.FilesExpired {
			for _, save := range j.FileCheckpoints {
				if marker, ok := save.Files[generationMarker]; ok && marker == *r.CheckpointMarker {
					return AttemptFilesDisposition{Reclaim: true, Reason: "superseded_file_generation"}
				}
			}
		}
		if !j.Spec.localFirst() || !terminal(j.State) || releasePending(j) || checkpointMirrorsPending(j) || j.FinishedAt == nil {
			return keep("checkpoint_custody")
		}
		if q.jobFileRetention(j) == 0 {
			return keep("unique_unreleased") // A zero hold outlasts the checkpoint grace.
		}
		until := j.FinishedAt.Add(q.expiryGrace())
		return AttemptFilesDisposition{Reclaim: !q.clock.Now().Before(until), Reason: "checkpoint_retention", Until: &until}
	}
	// A released attempt the job has moved past (interrupted, yielded, preempted,
	// requeued) can never be accepted: results, delivery and partial-output
	// recovery belong to the current attempt. Checkpoints live in the checkpoint
	// root or queue file store, and diagnostics and pending uploads keep local
	// custody until the queue has them, so its scratch is disposable now rather
	// than after the terminal file-retention window. Repeated requeues otherwise
	// pile one scratch copy per attempt onto the worker disk.
	if r.Attempt < j.Attempt {
		for _, copy := range j.Copies {
			if copy.Attempt == r.Attempt && copy.Machine == r.Machine && copy.Recoverable {
				return keep("recoverable_attempt")
			}
		}
		return AttemptFilesDisposition{Reclaim: true, Reason: "superseded_attempt"}
	}
	if j.Attempt == r.Attempt && j.Machine == r.Machine && j.State == "succeeded" {
		return AttemptFilesDisposition{Reclaim: true, Reason: "accepted_result"}
	}
	if !terminal(j.State) || releasePending(j) {
		return keep("unresolved_custody")
	}
	if j.FilesExpired {
		return AttemptFilesDisposition{Reclaim: true, Reason: "files_released"}
	}
	retention := q.jobFileRetention(j)
	if retention == 0 || j.FinishedAt == nil {
		return keep("unique_unreleased")
	}
	until := j.FinishedAt.Add(retention)
	d := AttemptFilesDisposition{Reclaim: !q.clock.Now().Before(until), Reason: "file_retention", Until: &until}
	// Local checkpoint jobs get at least the checkpoint grace even under a
	// zero hold; their scratch may hold the only save. Never shrink it.
	if !j.Spec.localFirst() {
		finished := *j.FinishedAt
		d.RetainedSince = &finished
	}
	return d
}

// Allocated bytes are measured off the queue mutex and heartbeat path. As with
// other cache reports, hardlinks can overstate the space a deletion will free.
type AttemptFilesCollection struct {
	RetainedBytes  int64            `json:"retained_bytes"`
	ReclaimedBytes int64            `json:"reclaimed_bytes"`
	Reasons        map[string]int64 `json:"retained_bytes_by_reason"`
}

type attemptFilesCollector struct {
	ctx         context.Context
	dir         string
	mountPoints func() ([]string, error)
	resolve     func(string, int) (AttemptFilesDisposition, error)
	checkpoint  func(string, int) (AttemptFilesDisposition, error)
	// batch answers a whole pass at once; prefetch fills known from it so
	// disposition needs no request per folder.
	batch  func([]Execution) ([]AttemptFilesDisposition, error)
	known  map[attemptFolder]AttemptFilesDisposition
	report AttemptFilesCollection
	// Failed attempts' folders kept only by the file-retention window.
	retained []diskBudgetCandidate
}

type attemptFolder struct {
	job     string
	attempt int
}

// prefetch asks the queue once about every folder that needs its authority.
// On failure every queried folder stays, reported once as queue_unavailable.
func (c *attemptFilesCollector) prefetch(queries []Execution) error {
	if c == nil || c.batch == nil || len(queries) == 0 {
		return nil
	}
	c.known = make(map[attemptFolder]AttemptFilesDisposition, len(queries))
	answers, err := c.batch(queries)
	if err == nil && len(answers) != len(queries) {
		err = errors.New("attempt files batch reply does not match the request")
	}
	for i, e := range queries {
		d := AttemptFilesDisposition{Reason: "queue_unavailable"}
		if err == nil {
			d = answers[i]
		}
		c.known[attemptFolder{e.ID, e.Attempt}] = d
	}
	return err
}

func (c *attemptFilesCollector) record(dir cleanupDir, name, reason string) (int64, error) {
	if c == nil {
		return 0, nil
	}
	bytes, err := dir.allocatedBytes(c.ctx, name)
	c.report.RetainedBytes += bytes
	c.report.Reasons[reason] += bytes
	return bytes, err
}

// retainedCandidate lets any disk demand shrink file retention once no
// rebuildable cache nobody needs is left: the folder is a finished, released
// attempt that only a positive retention window keeps. Its age is when the job finished, so the
// oldest failure goes first whatever its window.
func (c *attemptFilesCollector) retainedCandidate(folder, id, name string, finished time.Time, bytes int64) diskBudgetCandidate {
	return diskBudgetCandidate{path: filepath.Join(c.dir, folder, id, name), used: finished, bytes: uint64(max(0, bytes)),
		evict: func(context.Context) (bool, error) {
			removed, err := removeRetainedAttemptFiles(c.dir, folder, id, name, c.mountPoints, func() (bool, error) {
				d, err := c.fresh(id, name)
				return err == nil && (d.Reclaim || d.Reason == "file_retention" && d.RetainedSince != nil), err
			})
			if removed {
				c.report.Reasons["file_retention"] -= bytes
				if err != nil {
					c.report.Reasons["collection_failed"] += bytes
				} else {
					c.report.RetainedBytes -= bytes
					c.report.ReclaimedBytes += bytes
				}
			}
			return removed, err
		}}
}

// retainWorkerFiles applies the queue's release and retention authority to
// every attempt folder and returns the collector, whose retained folders the
// sweep may still reclaim under disk pressure.
func (w Worker) retainWorkerFiles(ctx context.Context, dir string, now time.Time) (*attemptFilesCollector, error) {
	c := &attemptFilesCollector{ctx: ctx, dir: dir, report: AttemptFilesCollection{Reasons: map[string]int64{}}}
	c.batch = func(attempts []Execution) ([]AttemptFilesDisposition, error) {
		var reply AttemptFilesBatchReply
		err := w.Client.Call(ctx, "POST", "/api/workers/attempt-files/batch", AttemptFilesBatchRequest{Machine: w.Machine.ID, Attempts: attempts}, &reply)
		return reply.Dispositions, err
	}
	// Checkpoint folders need their own positively identified durable copy
	// before early disposal. Otherwise use the terminal retention window.
	c.checkpoint = func(id string, attempt int) (AttemptFilesDisposition, error) {
		parent := filepath.Join(dir, "local-checkpoints", id, strconv.Itoa(attempt))
		path := attemptCheckpoint(Job{Checkpoint: parent, Attempt: attempt})
		save, _ := readFileGeneration(path)
		request := AttemptFilesRequest{Execution: Execution{ID: id, Attempt: attempt}, Machine: w.Machine.ID, Checkpoint: true}
		if marker, ok := save.Files[generationMarker]; ok {
			request.CheckpointMarker = &marker
		}
		var d AttemptFilesDisposition
		err := w.Client.Call(ctx, "POST", "/api/workers/attempt-files", request, &d)
		if err == nil && d.Reclaim && d.Reason == "superseded_file_generation" {
			entries, readErr := os.ReadDir(parent)
			entries = slices.DeleteFunc(entries, func(e os.DirEntry) bool {
				return e.Name() == unclaimedMarker && e.Type().IsRegular()
			})
			if readErr != nil || len(entries) != 1 || !entries[0].IsDir() ||
				entries[0].Name() != filepath.Base(path) || !disposableFileGeneration(ctx, path, save) {
				return AttemptFilesDisposition{Reason: "checkpoint_custody"}, nil
			}
		}
		return d, err
	}
	err := sweepWorkerFiles(dir, "", now, w.LogRetention, c, "job-files", "attempt-publication", "local-checkpoints")
	slices.SortFunc(c.retained, func(a, b diskBudgetCandidate) int { return a.used.Compare(b.used) })
	return c, err
}

// fresh asks the queue again about one folder immediately before a delete
// that an earlier answer in this pass allowed. A policy or state change in
// between (a new hold, a resume) then wins; any failure keeps the folder.
func (c *attemptFilesCollector) fresh(job, name string) (AttemptFilesDisposition, error) {
	keep := AttemptFilesDisposition{Reason: "queue_unavailable"}
	attempt, ok := jobfiles.WorkerAttemptNumber(name)
	if c == nil || c.batch == nil || !ok {
		return keep, nil
	}
	answers, err := c.batch([]Execution{{ID: job, Attempt: attempt}})
	if err == nil && len(answers) != 1 {
		err = errors.New("attempt files batch reply does not match the request")
	}
	if err != nil {
		return keep, err
	}
	return answers[0], nil
}

func (c *attemptFilesCollector) disposition(job, name string, checkpoint bool) (AttemptFilesDisposition, error) {
	if c == nil {
		return AttemptFilesDisposition{Reason: "unique_unreleased"}, nil
	}
	attempt, ok := jobfiles.WorkerAttemptNumber(name)
	if !ok {
		return AttemptFilesDisposition{Reason: "unknown_folder"}, nil
	}
	if checkpoint {
		if c.checkpoint == nil {
			return AttemptFilesDisposition{Reason: "checkpoint_custody"}, nil
		}
		return c.checkpoint(job, attempt)
	}
	if d, ok := c.known[attemptFolder{job, attempt}]; ok {
		return d, nil
	}
	if c.resolve == nil {
		return AttemptFilesDisposition{Reason: "queue_unavailable"}, nil
	}
	return c.resolve(job, attempt)
}

// lockUploadRead takes the queue lock shared, abandoning the wait if the
// request ends. Attempt-files dispositions only read custody state.
func (q *Queue) lockUploadRead(ctx context.Context) (func(), error) {
	if err := lockUploadContext(ctx, q.mu.RLock, q.mu.RUnlock); err != nil {
		return nil, err
	}
	return q.mu.RUnlock, nil
}
