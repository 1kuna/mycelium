package myce

import (
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

type workerFileCustody struct {
	attempts map[string]map[int]bool
	accepted map[string]map[int]bool
	logs     map[string]bool
}

func readWorkerFileCustody(dir string) (workerFileCustody, error) {
	c := workerFileCustody{
		attempts: map[string]map[int]bool{},
		accepted: map[string]map[int]bool{},
		logs:     map[string]bool{},
	}
	paths, err := filepath.Glob(filepath.Join(dir, "state-attempt-*.json"))
	if err != nil {
		return c, err
	}
	mark := func(set map[string]map[int]bool, id string, attempt int) {
		if set[id] == nil {
			set[id] = map[int]bool{}
		}
		set[id][attempt] = true
	}
	for _, path := range append(paths, filepath.Join(dir, "legacy-state.json"), filepath.Join(dir, "state.json")) {
		data, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return c, err
		}
		var st workerState
		if err := decodeWorkerState(data, &st); err != nil {
			return c, err
		}
		if st.Job != nil {
			mark(c.attempts, st.Job.ID, st.Job.Attempt)
			c.logs[st.Log] = true
		}
		if st.Result != nil {
			mark(c.attempts, st.Result.ID, st.Result.Attempt)
			c.logs[st.Log] = true
		}
		if e := st.PublishedAttempt; e != nil {
			if st.PID != 0 || st.LaunchPending || st.Pending != 0 || st.InputWriterPending || st.Preparation != "" {
				mark(c.attempts, e.ID, e.Attempt)
			} else if st.Job == nil && st.Result == nil {
				mark(c.accepted, e.ID, e.Attempt)
			}
		}
	}
	return c, nil
}

func (c workerFileCustody) protects(job, name string) bool {
	attempt, ok := attemptFolderNumber(name)
	return ok && c.attempts[job][attempt] || strings.HasPrefix(name, ".") && c.attempts[job] != nil
}

type listedAttemptFiles struct {
	dir        cleanupDir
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
	result = errors.Join(result, sweepWorkerLogs(logs, pending, now.Add(-age), custody))
	if c != nil && c.batch != nil {
		var queries []Execution
		seen := map[Execution]bool{}
		for _, root := range roots {
			if root.checkpoint {
				continue
			}
			for _, job := range root.jobs {
				for _, name := range job.files {
					attempt, ok := attemptFolderNumber(name)
					key := Execution{ID: job.name, Attempt: attempt}
					if ok && !custody.protects(job.name, name) && !custody.accepted[job.name][attempt] && !seen[key] {
						seen[key] = true
						queries = append(queries, key)
					}
				}
			}
		}
		result = errors.Join(result, c.prefetch(queries))
	}
	for _, root := range roots {
		result = errors.Join(result, root.sweep(now, mounts, custody, c))
	}
	return result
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
	root := listedAttemptFiles{dir: files, checkpoint: folder == "local-checkpoints"}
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

func (root listedAttemptFiles) sweep(now time.Time, mounts []string, custody workerFileCustody, collector *attemptFilesCollector) error {
	files, listed, checkpoint := root.dir, root.jobs, root.checkpoint
	accepted := func(job, name string) bool {
		attempt, ok := attemptFolderNumber(name)
		return !checkpoint && ok && custody.accepted[job][attempt]
	}
	var result error
	for _, candidate := range listed {
		job := candidate.name
		jobDir, err := files.openChild(job)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			result = errors.Join(result, collector.mountError(err))
			continue
		}
		for _, name := range candidate.files {
			if err := jobDir.checkMounts(name, mounts, true); err != nil {
				result = errors.Join(result, collector.mountError(err))
				continue
			}
			if custody.protects(job, name) {
				_, err := collector.record(jobDir, name, "local_custody")
				result = errors.Join(result, collector.mountError(err))
				continue
			}
			d := AttemptFilesDisposition{Reclaim: accepted(job, name), Reason: "accepted_result"}
			if !d.Reclaim {
				var err error
				d, err = collector.disposition(job, name, checkpoint)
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
			result = errors.Join(result, collector.mountError(err))
			if errors.Is(err, errMountBoundary) {
				continue
			}
			if !d.Reclaim {
				result = errors.Join(result, collector.mountError(jobDir.markUnclaimed(name, now)))
				continue
			}
			// Only exact custody and release authority reach the remover.
			if err := jobDir.removeChild(name); err != nil {
				result = errors.Join(result, collector.mountError(err))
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
		if custody.attempts[job] == nil {
			// Only an empty folder goes; a new attempt may have just created one.
			_ = files.removeEmptyChild(job)
		}
	}
	return result
}

func sweepWorkerLogs(files []string, pending string, cutoff time.Time, custody workerFileCustody) error {
	for _, path := range files {
		name := filepath.Base(path)
		if pending == name || custody.logs[name] {
			continue
		}
		identity := strings.TrimSuffix(strings.TrimPrefix(name, "engine-"), ".log")
		if !validAttemptIdentity(identity) {
			continue
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.ModTime().After(cutoff) {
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
