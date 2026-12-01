package jobfiles

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

type AttemptKey struct {
	ID      string
	Attempt int
}

// WorkerRecord is the custody projection of the existing attempt-state
// record. Decode is supplied by the worker so the same schema gate applies
// to adoption and collection.
type WorkerRecord struct {
	Job, Result, Published *AttemptKey
	Log                    string
	HasLiveCustody         bool
}

type WorkerCustody struct {
	active, accepted map[AttemptKey]bool
	jobs, logs       map[string]bool
}

func ReadWorkerCustody(dir string, decode func([]byte) (WorkerRecord, error)) (WorkerCustody, error) {
	custody := WorkerCustody{active: map[AttemptKey]bool{}, accepted: map[AttemptKey]bool{},
		jobs: map[string]bool{}, logs: map[string]bool{}}
	names, err := filepath.Glob(filepath.Join(dir, "state-attempt-*.json"))
	if err != nil {
		return custody, err
	}
	active := func(key *AttemptKey) {
		custody.active[*key] = true
		custody.jobs[key.ID] = true
	}
	for _, name := range append(names, filepath.Join(dir, "legacy-state.json"), filepath.Join(dir, "state.json")) {
		data, err := os.ReadFile(name)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return custody, err
		}
		record, err := decode(data)
		if err != nil {
			return custody, err
		}
		if record.Job != nil {
			active(record.Job)
			custody.logs[record.Log] = true
		}
		if record.Result != nil {
			active(record.Result)
			custody.logs[record.Log] = true
		}
		if record.Published != nil {
			if record.HasLiveCustody {
				active(record.Published)
			} else if record.Job == nil && record.Result == nil {
				custody.accepted[*record.Published] = true
			}
		}
	}
	return custody, nil
}

func (c WorkerCustody) Protects(id, name string) bool {
	key, ok := workerAttemptKey(id, name)
	if ok && strings.HasPrefix(name, ".inputs-") {
		return c.active[key]
	}
	return ok && c.active[key] || strings.HasPrefix(name, ".") && c.jobs[id]
}

func (c WorkerCustody) Published(id, name string) bool {
	key, ok := workerAttemptKey(id, name)
	return ok && c.accepted[key]
}

func (c WorkerCustody) LogActive(file string) bool { return c.logs[file] }

func (c WorkerCustody) JobActive(id string) bool { return c.jobs[id] }

func workerAttemptKey(id, name string) (AttemptKey, bool) {
	n, ok := WorkerAttemptNumber(name)
	return AttemptKey{id, n}, ok
}

// InputStagePattern keeps atomic input staging beside the workdir and names
// its owning attempt even if the worker exits before publication.
func InputStagePattern(attempt int) string {
	return ".inputs-" + strconv.Itoa(attempt) + "-"
}

// WorkerAttemptNumber recognizes workdirs and their private staging and
// launch siblings. Legacy .inputs-RANDOM names carry no attempt identity.
func WorkerAttemptNumber(name string) (int, bool) {
	if strings.HasPrefix(name, ".") && strings.HasSuffix(name, "-launch") {
		name = strings.TrimSuffix(strings.TrimPrefix(name, "."), "-launch")
	} else if stage, ok := strings.CutPrefix(name, ".inputs-"); ok {
		attempt, nonce, ok := strings.Cut(stage, "-")
		if !ok {
			return 0, false
		}
		if n, err := strconv.ParseUint(nonce, 10, 32); err != nil || strconv.FormatUint(n, 10) != nonce {
			return 0, false
		}
		name = attempt
	}
	n, err := strconv.Atoi(name)
	return n, err == nil && n > 0 && strconv.Itoa(n) == name
}

type WorkerFile struct {
	JobID, Name string
	LogPath     string
	Checkpoint  bool
	Deadline    time.Time
	Bytes       uint64
	Keep        func(context.Context) error
	Claim       func(context.Context, bool) (retire func() error, release func(), err error)
}

// SweepWorker takes candidates listed before reading state. A new attempt
// records custody before it creates files, so it cannot enter an older list.
// The claim maintains the mount and exact-attempt fences through retirement.
func SweepWorker(ctx context.Context, now time.Time, listed []WorkerFile, custody WorkerCustody, need uint64) (uint64, error) {
	entries := make([]Reclaimable, 0, len(listed))
	var kept error
	for _, file := range listed {
		if file.LogPath != "" && custody.LogActive(file.LogPath) || custody.Protects(file.JobID, file.Name) {
			if file.Keep != nil {
				kept = errors.Join(kept, file.Keep(ctx))
			}
			continue
		}
		accepted := !file.Checkpoint && custody.Published(file.JobID, file.Name)
		entries = append(entries, Reclaimable{
			Deadline: file.Deadline, Bytes: file.Bytes,
			Claim: func(ctx context.Context) (func() error, func(), error) {
				return file.Claim(ctx, accepted)
			},
		})
	}
	freed, err := Sweep(ctx, now, entries, need)
	return freed, errors.Join(kept, err)
}
