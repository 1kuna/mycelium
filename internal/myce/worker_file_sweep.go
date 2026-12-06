package myce

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/internal/bytestore"
)

func readWorkerFileCustody(dir string) (bytestore.WorkerCustody, error) {
	return bytestore.ReadWorkerCustody(dir, fileWorkerRecord)
}

func fileWorkerRecord(data []byte) (bytestore.WorkerRecord, error) {
	var state workerState
	if err := decodeWorkerState(data, &state); err != nil {
		return bytestore.WorkerRecord{}, err
	}
	record := bytestore.WorkerRecord{
		Log: state.Log,
		HasLiveCustody: state.PID != 0 || state.LaunchPending || state.Pending != 0 ||
			state.InputWriterPending || state.Preparation != "",
	}
	if state.Job != nil {
		record.Job = &bytestore.AttemptKey{ID: state.Job.ID, Attempt: state.Job.Attempt}
	}
	if state.Result != nil {
		record.Result = &bytestore.AttemptKey{ID: state.Result.ID, Attempt: state.Result.Attempt}
	}
	if state.PublishedAttempt != nil {
		record.Published = &bytestore.AttemptKey{ID: state.PublishedAttempt.ID, Attempt: state.PublishedAttempt.Attempt}
	}
	return record, nil
}

type listedAttemptFiles struct {
	dir        cleanupDir
	folder     string
	jobs       []listedJobFiles
	checkpoint bool
}

// List candidates before reading custody. A worker persists custody before
// creating any attempt files, so anything created after the listing waits for
// the next pass. A log policy leaves the unique attempt documents in place.
func sweepWorkerFiles(dir, pending string, now time.Time, age time.Duration, c *attemptFilesCollector, targets ...string) error {
	var logs []string
	if age != 0 {
		var err error
		logs, err = filepath.Glob(filepath.Join(dir, "*.log"))
		if err != nil {
			return err
		}
	}
	var result error
	var roots []listedAttemptFiles
	var mounts []string
	if len(targets) != 0 {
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
		if c != nil && c.mountPoints != nil {
			readMounts = c.mountPoints
		}
		mounts, err = readMounts()
		if err != nil {
			return fmt.Errorf("read attempt cleanup mount table: %w", err)
		}
		for _, target := range targets {
			root, err := listAttemptFiles(anchor, target, mounts)
			result = errors.Join(result, c.mountError(err))
			if root.dir.File != nil {
				roots = append(roots, root)
				defer root.dir.Close()
			}
		}
	}
	if len(roots) == 0 && len(logs) == 0 {
		return result
	}
	custody, err := readWorkerFileCustody(dir)
	if err != nil {
		return errors.Join(result, err)
	}
	if c != nil && c.batch != nil {
		var queries []Execution
		seen := map[Execution]bool{}
		for _, root := range roots {
			if root.checkpoint {
				continue
			}
			for _, job := range root.jobs {
				for _, name := range job.files {
					attempt, ok := bytestore.WorkerAttemptNumber(name)
					key := Execution{ID: job.name, Attempt: attempt}
					if ok && !custody.Protects(job.name, name) && !custody.Published(job.name, name) && !seen[key] {
						seen[key] = true
						queries = append(queries, key)
					}
				}
			}
		}
		result = errors.Join(result, c.prefetch(queries))
	}
	var files []bytestore.WorkerFile
	for _, path := range logs {
		if filepath.Base(path) == pending {
			continue
		}
		files = append(files, bytestore.WorkerFile{
			LogPath: filepath.Base(path), Deadline: now,
			Claim: func(ctx context.Context, _ bool) (func() error, func(), error) {
				return claimWorkerLog(ctx, path, now.Add(-age))
			},
		})
	}
	for _, root := range roots {
		for _, job := range root.jobs {
			for _, name := range job.files {
				files = append(files, root.collectFile(job.name, name, now, mounts, c))
			}
		}
	}
	ctx := context.Background()
	if c != nil && c.ctx != nil {
		ctx = c.ctx
	}
	_, err = bytestore.SweepWorker(ctx, now, files, custody, 0)
	for _, root := range roots {
		for _, job := range root.jobs {
			if !custody.JobActive(job.name) {
				_ = root.dir.removeEmptyChild(job.name)
			}
		}
	}
	return errors.Join(result, err)
}

type listedJobFiles struct {
	name  string
	files []string
}

func listAttemptFiles(anchor cleanupDir, folder string, mounts []string) (listedAttemptFiles, error) {
	if err := anchor.checkMounts(folder, mounts, false); err != nil {
		return listedAttemptFiles{}, err
	}
	files, err := anchor.openChild(folder)
	if errors.Is(err, os.ErrNotExist) {
		return listedAttemptFiles{}, nil
	}
	if err != nil {
		return listedAttemptFiles{}, err
	}
	jobs, err := files.ReadDir(-1)
	if err != nil {
		files.Close()
		return listedAttemptFiles{}, err
	}
	root := listedAttemptFiles{dir: files, folder: folder, checkpoint: folder == "local-checkpoints"}
	var result error
	for _, job := range jobs {
		if !job.IsDir() {
			continue
		}
		if err := files.checkMounts(job.Name(), mounts, false); err != nil {
			result = errors.Join(result, err)
			continue
		}
		child, err := files.openChild(job.Name())
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		entries, err := child.Readdirnames(-1)
		child.Close()
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		root.jobs = append(root.jobs, listedJobFiles{name: job.Name(), files: entries})
	}
	return root, result
}

func (c *attemptFilesCollector) mountError(err error) error {
	if c != nil && errors.Is(err, errMountBoundary) {
		c.report.Reasons["mount_boundary"] += 0
	}
	return err
}

func (root listedAttemptFiles) collectFile(id, name string, now time.Time, mounts []string, c *attemptFilesCollector) bytestore.WorkerFile {
	open := func() (cleanupDir, error) {
		job, err := root.dir.openChild(id)
		if err != nil {
			return cleanupDir{}, err
		}
		if err := job.checkMounts(name, mounts, true); err != nil {
			job.Close()
			return cleanupDir{}, err
		}
		return job, nil
	}
	return bytestore.WorkerFile{
		JobID: id, Name: name, Checkpoint: root.checkpoint, Deadline: now,
		Keep: func(ctx context.Context) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			job, err := open()
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if err != nil {
				return c.mountError(err)
			}
			defer job.Close()
			_, err = c.record(job, name, "local_custody")
			return c.mountError(err)
		},
		Claim: func(ctx context.Context, accepted bool) (func() error, func(), error) {
			if err := ctx.Err(); err != nil {
				return nil, nil, err
			}
			job, err := open()
			if errors.Is(err, os.ErrNotExist) {
				return nil, nil, nil
			}
			if err != nil {
				return nil, nil, c.mountError(err)
			}
			release := func() { job.Close() }
			d := AttemptFilesDisposition{Reclaim: accepted, Reason: "accepted_result"}
			if !d.Reclaim {
				d, err = c.disposition(id, name, root.checkpoint)
				// An expiry read at the start of the pass is rechecked before the
				// unlink, so a hold committed since then keeps the folder.
				if err == nil && d.Reclaim && d.Reason == "file_retention" && !root.checkpoint {
					d, err = c.fresh(id, name)
				}
				if err != nil {
					d = AttemptFilesDisposition{Reason: "queue_unavailable"}
				}
			}
			if d.Reclaim {
				d.Reason = "removal_pending"
			}
			bytes, measureErr := c.record(job, name, d.Reason)
			if errors.Is(measureErr, errMountBoundary) {
				return nil, release, c.mountError(measureErr)
			}
			if !d.Reclaim {
				if d.Reason == "file_retention" && d.RetainedSince != nil && !root.checkpoint && measureErr == nil && c != nil {
					c.retained = append(c.retained, c.retainedCandidate(root.folder, id, name, *d.RetainedSince, bytes))
				}
				return nil, release, errors.Join(err, c.mountError(measureErr), c.mountError(job.markUnclaimed(name, now)))
			}
			return func() error {
				removeErr := job.removeChild(name)
				if c != nil {
					c.report.Reasons[d.Reason] -= bytes
					switch {
					case removeErr == nil:
						c.report.RetainedBytes -= bytes
						c.report.ReclaimedBytes += bytes
					case errors.Is(removeErr, errMountBoundary):
						c.report.Reasons["mount_boundary"] += bytes
					default:
						c.report.Reasons["collection_failed"] += bytes
					}
				}
				return errors.Join(c.mountError(measureErr), c.mountError(removeErr))
			}, release, nil
		},
	}
}

// removeRetainedAttemptFiles reopens one retained attempt folder from the
// worker directory with the sweep's mount fences, asks the queue again
// (allowed), rereads local custody, and removes the folder only if a fresh
// disposition still grants it and no live attempt has claimed it since.
func removeRetainedAttemptFiles(dir, folder, id, name string, readMounts func() ([]string, error), allowed func() (bool, error)) (bool, error) {
	worker, err := os.Open(dir)
	if err != nil {
		return false, err
	}
	defer worker.Close()
	anchor, err := cleanupAnchor(worker)
	if err != nil {
		return false, err
	}
	if readMounts == nil {
		readMounts = cleanupMountPoints
	}
	mounts, err := readMounts()
	if err != nil {
		return false, err
	}
	if err := anchor.checkMounts(folder, mounts, false); err != nil {
		return false, err
	}
	files, err := anchor.openChild(folder)
	if err != nil {
		return false, err
	}
	defer files.Close()
	if err := files.checkMounts(id, mounts, false); err != nil {
		return false, err
	}
	job, err := files.openChild(id)
	if err != nil {
		return false, err
	}
	defer job.Close()
	if err := job.checkMounts(name, mounts, true); err != nil {
		return false, err
	}
	var stat unix.Stat_t
	if err := unix.Fstatat(int(job.Fd()), name, &stat, unix.AT_SYMLINK_NOFOLLOW); errors.Is(err, os.ErrNotExist) {
		return false, nil // Already gone: nothing to reclaim or count.
	} else if err != nil {
		return false, err
	}
	if ok, err := allowed(); !ok || err != nil {
		return false, err
	}
	custody, err := readWorkerFileCustody(dir)
	if err != nil || custody.Protects(id, name) {
		return false, err
	}
	return true, job.removeChild(name)
}

func claimWorkerLog(ctx context.Context, path string, cutoff time.Time) (func() error, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	name := filepath.Base(path)
	identity := strings.TrimSuffix(strings.TrimPrefix(name, "engine-"), ".log")
	if !validAttemptIdentity(identity) {
		return nil, nil, nil
	}
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	if !info.Mode().IsRegular() || info.ModTime().After(cutoff) {
		return nil, nil, nil
	}
	if strings.HasPrefix(name, "engine-") {
		data, err := os.ReadFile(strings.TrimSuffix(path, ".log") + ".json")
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, nil, err
		}
		if err == nil {
			var state workerState
			if err := decodeWorkerJSON(data, &state); err != nil {
				return nil, nil, err
			}
			if state.PID != 0 || state.LaunchPending {
				return nil, nil, nil
			}
		}
	}
	return func() error { return os.Remove(path) }, nil, nil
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

func validAttemptIdentity(identity string) bool {
	if len(identity) != 32 {
		return false
	}
	_, err := hex.DecodeString(identity)
	return err == nil
}
