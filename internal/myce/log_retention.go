package myce

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

const DefaultLogRetention time.Duration = 0

// ConfigureLogRetention bounds completed batch output. Active work and pending
// worker replay are protected; retention is logical deletion, not secure erasure.
func (q *Queue) ConfigureLogRetention(age time.Duration) error {
	if age < 0 {
		return errors.New("log-retention must be nonnegative")
	}
	q.mu.Lock()
	q.logRetention = age
	if q.records != nil {
		q.records.logsDone = map[string]bool{}
		for id, j := range q.s.Jobs {
			q.indexJobLogExpiry(id, j)
		}
	}
	q.mu.Unlock()
	return q.pruneBatchLogs()
}

// Snapshot a bounded wave under q.mu; all log-table I/O runs outside it.
// Terminal attempts cannot append more logs (AppendLog requires current work).
func (q *Queue) pruneBatchLogs(requestContexts ...context.Context) error {
	requestCtx := requestContext(requestContexts)

	requestUnlock1 := requestLock(requestCtx, &q.mu)
	if q.simulation {
		requestUnlock1()
		return nil
	}
	if q.records == nil {
		q.rebuildRecords()
	}
	now := q.clock.Now()
	ids := q.records.logs.due(now)
	// Keep retry ownership even if a delete fails or another Tick runs.
	for _, id := range ids {
		q.records.logs.set(id, now.Add(time.Minute))
	}
	requestUnlock1()
	var result error
	for _, id := range ids {
		complete := true
		for _, table := range []string{"logs", "log_offsets", "environment_log_offsets"} {
			n, err := q.deleteLogRows(requestCtx, table, id)
			if err != nil {
				result = errors.Join(result, err)
				complete = false
				break
			}
			if n == 512 {
				complete = false
			}
		}
		if complete {
			requestUnlock2 := requestLock(requestCtx, &q.mu)
			q.records.logs.set(id, time.Time{})
			if q.s.Jobs[id] != nil {
				q.records.logsDone[id] = true
			}
			requestUnlock2()
		}
	}
	return result
}

func (q *Queue) deleteLogRows(ctx context.Context, table, id string) (int64, error) {
	var n int64
	batch := queueWriteBatch{rows: []queueRowWrite{{
		query: "DELETE FROM " + table + " WHERE rowid IN (SELECT rowid FROM " + table + " WHERE job=? LIMIT 512)",
		args:  []any{id},
		count: &n,
	}}}
	err := q.writeDetachedQueue(ctx, &batch)
	return n, err
}

func pruneWorkerLogs(dir, pending string, now time.Time, age time.Duration) error {
	if age == 0 {
		return nil
	}
	protected := map[string]bool{pending: true}
	paths, err := filepath.Glob(filepath.Join(dir, "state-attempt-*.json"))
	if err != nil {
		return err
	}
	paths = append(paths, filepath.Join(dir, "legacy-state.json"))
	for _, path := range paths {
		data, e := os.ReadFile(path)
		if errors.Is(e, os.ErrNotExist) {
			continue
		}
		if e != nil {
			return e
		}
		var st workerState
		if e = decodeWorkerState(data, &st); e != nil {
			return e
		}
		if st.Job != nil {
			protected[st.Log] = true
		}
	}

	files, err := filepath.Glob(filepath.Join(dir, "*.log"))
	if err != nil {
		return err
	}
	for _, path := range files {
		name := filepath.Base(path)
		if protected[name] {
			continue
		}
		identity := strings.TrimSuffix(strings.TrimPrefix(name, "engine-"), ".log")
		if len(identity) != 32 {
			continue
		}
		if _, err := hex.DecodeString(identity); err != nil {
			continue
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.ModTime().After(now.Add(-age)) {
			continue
		}
		if strings.HasPrefix(name, "engine-") {
			data, err := os.ReadFile(strings.TrimSuffix(path, ".log") + ".json")
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
			if err == nil {
				var st workerState
				if err := decodeWorkerJSON(data, &st); err != nil {
					return err
				}
				if st.PID != 0 || st.LaunchPending {
					continue
				}
			}
		}
		if err := os.Remove(path); err != nil {
			return err
		}
	}
	return nil
}

// unclaimedMarker records, by its modification time, when retention first saw
// an attempt folder without custody. Age is diagnostic, never deletion authority.
const unclaimedMarker = ".myce-unclaimed"

// A completion POST can acknowledge release without accepting outputs (for
// example when cancellation races success). Confirm the exact terminal attempt
// before authorizing early scratch deletion; failed diagnostics keep their grace.
func (w Worker) publishedAttemptFiles(ctx context.Context, st workerState) (*Execution, error) {
	if st.Job == nil || st.Result == nil || st.Result.ReleasePending || st.Result.ReleaseOnly {
		return nil, nil
	}
	j, r := st.Job, st.Result
	if j.Spec.OutputDelivery == "" && !j.Spec.extensionJob() && len(jobInputFiles(j))+len(jobInputPaths(j)) == 0 && !sharedReaders(j.Spec) {
		return nil, nil
	}
	var accepted Job
	if err := w.Client.Call(ctx, "GET", "/api/jobs/"+j.ID, nil, &accepted); err != nil {
		return nil, err
	}
	if accepted.ID != r.ID || accepted.Attempt != r.Attempt || accepted.Session != r.Session || accepted.Machine != r.Machine || !accepted.ReleaseConfirmed {
		return nil, nil
	}
	if accepted.State == "succeeded" && !parkedStorageCustody(&accepted) && !deliveryPending(&accepted) &&
		r.Success && !r.Interrupted && (j.Spec.warmPieces() || maps.Equal(accepted.OutputRefs, r.OutputRefs)) {
		execution := r.Execution
		return &execution, nil
	}
	return nil, nil
}

// pruneAttemptFiles removes job-files attempt folders that no saved attempt
// custody claims (#201). Confirmed published attempts go immediately; other
// folders require the queue's exact-attempt release/retention authority. Listed
// unknown orphans remain protected regardless of marker age. Folders are listed before
// custody is read, and custody is saved before a folder is created, so a listed
// folder without custody can never belong to a starting attempt.
func pruneAttemptFiles(dir string, now time.Time, collectors ...*attemptFilesCollector) error {
	return pruneAttemptFilesAt(dir, "job-files", now, collectors...)
}
func pruneAttemptFilesAt(dir, folder string, now time.Time, collectors ...*attemptFilesCollector) error {
	var collector *attemptFilesCollector
	if len(collectors) > 0 {
		collector = collectors[0]
	}
	worker, err := os.Open(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer worker.Close()
	anchor, err := cleanupAnchor(worker)
	if err != nil {
		return err
	}
	readMounts := cleanupMountPoints
	if collector != nil && collector.mountPoints != nil {
		readMounts = collector.mountPoints
	}
	mounts, err := readMounts()
	if err != nil {
		return fmt.Errorf("read attempt cleanup mount table: %w", err)
	}
	mountRefused := func(err error) error {
		if collector != nil && errors.Is(err, errMountBoundary) {
			collector.report.Reasons["mount_boundary"] += 0
		}
		return err
	}
	if err := anchor.checkMounts(folder, mounts, false); err != nil {
		return mountRefused(err)
	}
	files, err := anchor.openChild(folder)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return mountRefused(err)
	}
	defer files.Close()
	jobs, err := files.ReadDir(-1)
	if err != nil {
		return err
	}
	listed := map[string][]string{}
	var result error
	for _, job := range jobs {
		if !job.IsDir() {
			continue
		}
		if err := files.checkMounts(job.Name(), mounts, false); err != nil {
			result = errors.Join(result, mountRefused(err))
			continue
		}
		jobDir, err := files.openChild(job.Name())
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			result = errors.Join(result, mountRefused(err))
			continue
		}
		entries, err := jobDir.ReadDir(-1)
		jobDir.Close()
		if err != nil {
			return errors.Join(result, err)
		}
		listed[job.Name()] = []string{}
		for _, e := range entries {
			listed[job.Name()] = append(listed[job.Name()], e.Name())
		}
	}
	custody := map[string]map[string]bool{}
	published := map[string]map[string]bool{}
	paths, err := filepath.Glob(filepath.Join(dir, "state-attempt-*.json"))
	if err != nil {
		return err
	}
	for _, path := range append(paths, filepath.Join(dir, "legacy-state.json"), filepath.Join(dir, "state.json")) {
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		var st workerState
		if err = decodeWorkerState(data, &st); err != nil {
			return err
		}
		if st.Job != nil {
			if custody[st.Job.ID] == nil {
				custody[st.Job.ID] = map[string]bool{}
			}
			custody[st.Job.ID][strconv.Itoa(st.Job.Attempt)] = true
		}
		if st.Result != nil {
			if custody[st.Result.ID] == nil {
				custody[st.Result.ID] = map[string]bool{}
			}
			custody[st.Result.ID][strconv.Itoa(st.Result.Attempt)] = true
		}
		if st.PublishedAttempt != nil && (st.PID != 0 || st.LaunchPending || st.Pending != 0 || st.InputWriterPending || st.Preparation != "") {
			e := st.PublishedAttempt
			if custody[e.ID] == nil {
				custody[e.ID] = map[string]bool{}
			}
			custody[e.ID][strconv.Itoa(e.Attempt)] = true
		}
		if folder == "job-files" && st.PublishedAttempt != nil && st.Job == nil && st.Result == nil && st.PID == 0 && !st.LaunchPending && st.Pending == 0 {
			e := st.PublishedAttempt
			if published[e.ID] == nil {
				published[e.ID] = map[string]bool{}
			}
			published[e.ID][strconv.Itoa(e.Attempt)] = true
		}
	}
	// Staging folders of a held job may belong to its current attempt.
	local := func(job, name string) bool {
		return custody[job][name] || custody[job] != nil && strings.HasPrefix(name, ".")
	}
	accepted := func(job, name string) bool {
		attempt, ok := attemptFolderNumber(name)
		return ok && published[job][strconv.Itoa(attempt)]
	}
	var queries []Execution
	for _, job := range jobs {
		for _, name := range listed[job.Name()] {
			if attempt, ok := attemptFolderNumber(name); ok && !local(job.Name(), name) && !accepted(job.Name(), name) {
				queries = append(queries, Execution{ID: job.Name(), Attempt: attempt})
			}
		}
	}
	result = errors.Join(result, collector.prefetch(queries))
	for _, job := range jobs {
		names, ok := listed[job.Name()]
		if !ok {
			continue
		}
		jobDir, err := files.openChild(job.Name())
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			result = errors.Join(result, mountRefused(err))
			continue
		}
		for _, name := range names {
			if err := jobDir.checkMounts(name, mounts, true); err != nil {
				result = errors.Join(result, mountRefused(err))
				continue
			}
			if local(job.Name(), name) {
				_, err := collector.record(jobDir, name, "local_custody")
				result = errors.Join(result, mountRefused(err))
				continue
			}
			d := AttemptFilesDisposition{Reclaim: accepted(job.Name(), name), Reason: "accepted_result"}
			if !d.Reclaim {
				var err error
				d, err = collector.disposition(job.Name(), name)
				if err != nil {
					d = AttemptFilesDisposition{Reason: "queue_unavailable"}
					result = errors.Join(result, err)
				}
			}
			reason := d.Reason
			if d.Reclaim {
				reason = "removal_pending"
			}
			bytes, err := collector.record(jobDir, name, reason)
			result = errors.Join(result, mountRefused(err))
			if errors.Is(err, errMountBoundary) {
				continue
			}
			if !d.Reclaim {
				result = errors.Join(result, mountRefused(jobDir.markUnclaimed(name, now)))
				continue
			}
			// Only exact custody and release authority reach the remover.
			if err := jobDir.removeChild(name); err != nil {
				result = errors.Join(result, mountRefused(err))
				if collector != nil {
					collector.report.Reasons[reason] -= bytes
					failure := "collection_failed"
					if errors.Is(err, errMountBoundary) {
						failure = "mount_boundary"
					}
					collector.report.Reasons[failure] += bytes
				}
			} else if collector != nil {
				collector.report.RetainedBytes -= bytes
				collector.report.Reasons[reason] -= bytes
				collector.report.ReclaimedBytes += bytes
			}
		}
		jobDir.Close()
		if custody[job.Name()] == nil {
			// Only an empty folder goes; a new attempt may have just created one.
			_ = files.removeEmptyChild(job.Name())
		}
	}
	return result
}

// A marker records first observation. It is not a source of release authority.
func (dir cleanupDir) markUnclaimed(name string, now time.Time) error {
	attempt, err := dir.openChild(name)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, unix.ENOTDIR) || errors.Is(err, unix.ELOOP) {
		return nil
	}
	if err != nil {
		return err
	}
	defer attempt.Close()
	fd, err := unix.Openat(int(attempt.Fd()), unclaimedMarker, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_CLOEXEC, 0600)
	if errors.Is(err, os.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	at := unix.NsecToTimeval(now.UnixNano())
	return errors.Join(unix.Futimes(fd, []unix.Timeval{at, at}), unix.Close(fd))
}
