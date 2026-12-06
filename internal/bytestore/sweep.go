package bytestore

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

// DiskFloor is the free space kept on a volume: 40 GiB, or a quarter of a
// volume below 160 GiB, never under 1% or 256 MiB.
func DiskFloor(total uint64) uint64 {
	const ceiling, minimum = 40 << 30, 256 << 20
	return max(min(ceiling, total/4), total/100, minimum)
}

type AttemptKey struct {
	ID      string
	Attempt int
}

// WorkerRecord is the custody projection of a worker attempt-state record.
// The worker decodes it, so adoption and collection share one schema gate.
type WorkerRecord struct {
	Job, Result, Published *AttemptKey
	Log                    string
	HasLiveCustody         bool
}

type WorkerCustody struct {
	// Jobs holds each job with a live attempt; the worker keeps their folders.
	Jobs             map[string]bool
	active, accepted map[AttemptKey]bool
	logs             map[string]bool
}

func ReadWorkerCustody(dir string, decode func([]byte) (WorkerRecord, error)) (WorkerCustody, error) {
	c := WorkerCustody{Jobs: map[string]bool{}, active: map[AttemptKey]bool{}, accepted: map[AttemptKey]bool{}, logs: map[string]bool{}}
	names, err := filepath.Glob(filepath.Join(dir, "state-attempt-*.json"))
	if err != nil {
		return c, err
	}
	hold := func(key *AttemptKey, log string, logged bool) {
		c.active[*key], c.Jobs[key.ID] = true, true
		if logged {
			c.logs[log] = true
		}
	}
	for _, name := range append(names, filepath.Join(dir, "legacy-state.json"), filepath.Join(dir, "state.json")) {
		data, err := os.ReadFile(name)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return c, err
		}
		record, err := decode(data)
		if err != nil {
			return c, err
		}
		for _, key := range []*AttemptKey{record.Job, record.Result} {
			if key != nil {
				hold(key, record.Log, true)
			}
		}
		switch {
		case record.Published == nil:
		case record.HasLiveCustody:
			hold(record.Published, "", false)
		case record.Job == nil && record.Result == nil:
			c.accepted[*record.Published] = true
		}
	}
	return c, nil
}

// Protects reports a live attempt's workdir or staging, or a hidden file of
// a job with any live attempt.
func (c WorkerCustody) Protects(id, name string) bool {
	n, attempt := WorkerAttemptNumber(name)
	live := attempt && c.active[AttemptKey{id, n}]
	if attempt && strings.HasPrefix(name, ".inputs-") {
		return live // Input staging belongs to its own attempt only.
	}
	return live || c.Jobs[id] && strings.HasPrefix(name, ".")
}

func (c WorkerCustody) Published(id, name string) bool {
	n, ok := WorkerAttemptNumber(name)
	return ok && c.accepted[AttemptKey{id, n}]
}

// InputStagePattern names private input staging beside the workdir with its
// attempt, so custody survives a worker exit before publication.
func InputStagePattern(attempt int) string { return fmt.Sprintf(".inputs-%d-", attempt) }

// WorkerAttemptNumber recognizes workdirs and their private staging and
// launch siblings. Legacy .inputs-RANDOM names carry no attempt.
func WorkerAttemptNumber(name string) (int, bool) {
	if launch, ok := strings.CutSuffix(name, "-launch"); ok && strings.HasPrefix(name, ".") {
		name = launch[1:]
	} else if stage, ok := strings.CutPrefix(name, ".inputs-"); ok {
		attempt, nonce, ok := strings.Cut(stage, "-")
		if n, err := strconv.ParseUint(nonce, 10, 32); !ok || err != nil || strconv.FormatUint(n, 10) != nonce {
			return 0, false
		}
		name = attempt
	}
	n, err := strconv.Atoi(name)
	return n, err == nil && n > 0 && strconv.Itoa(n) == name
}

// WorkerFile is a listed local file, log or attempt directory. A zero
// Deadline gives no age-based authority to collect it.
type WorkerFile struct {
	JobID, Name string
	LogPath     string
	Checkpoint  bool
	Deadline    time.Time
	Bytes       uint64
	Keep        func(context.Context) error
	// Claim rechecks custody and takes the candidate's own fence; a nil
	// retire skips a candidate that is owned or changed.
	Claim func(ctx context.Context, accepted bool) (retire func() error, release func(), err error)
}

// SweepWorker collects expired files, oldest deadline first, until need bytes
// are free (zero: all). Candidates are listed before custody is read; a new
// attempt records custody before creating files, so it cannot be listed.
func SweepWorker(ctx context.Context, now time.Time, listed []WorkerFile, custody WorkerCustody, need uint64) (uint64, error) {
	var errs error
	var candidates []WorkerFile
	for _, file := range listed {
		if (file.LogPath == "" || !custody.logs[file.LogPath]) && !custody.Protects(file.JobID, file.Name) {
			candidates = append(candidates, file)
		} else if file.Keep != nil {
			errs = errors.Join(errs, file.Keep(ctx))
		}
	}
	slices.SortStableFunc(candidates, func(a, b WorkerFile) int { return a.Deadline.Compare(b.Deadline) })
	var freed uint64
	for _, file := range candidates {
		if err := ctx.Err(); err != nil {
			return freed, errors.Join(errs, err)
		}
		if file.Deadline.IsZero() || file.Deadline.After(now) {
			continue
		}
		retire, release, err := file.Claim(ctx, !file.Checkpoint && custody.Published(file.JobID, file.Name))
		if err == nil && retire != nil {
			if err = retire(); err == nil {
				freed += min(^uint64(0)-freed, file.Bytes)
			}
		}
		if release != nil {
			release()
		}
		if errs = errors.Join(errs, err); err == nil && retire != nil && need != 0 && freed >= need {
			break
		}
	}
	return freed, errs
}
