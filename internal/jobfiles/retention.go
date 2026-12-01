package jobfiles

import (
	"context"
	"errors"
	"slices"
	"time"
)

const FinishedFilesRetention = 72 * time.Hour

// Retention describes durable file custody on a job. A pending mirror or
// unreleased attempt pins the files even after computation finishes.
type Retention struct {
	Age         time.Duration
	FinishedAt  *time.Time
	Finished    bool
	HasFiles    bool
	Expired     bool
	PendingCopy bool
	PendingExit bool
}

func (r Retention) Deadline(now time.Time) time.Time {
	if r.Age == 0 || !r.Finished || !r.HasFiles || r.Expired || r.PendingCopy || r.PendingExit {
		return time.Time{}
	}
	if r.FinishedAt == nil {
		return now
	}
	return r.FinishedAt.Add(r.Age)
}

// DiskFloor is the worker cache floor. On disks below 160 GiB it uses a
// quarter of the volume, with the same minimum as disk admission.
func DiskFloor(total uint64) uint64 {
	return max(min(40<<30, total/4), max(total/100, 256<<20))
}

// Reclaimable is an already enumerated local file, durable lease, log or
// attempt directory. Deadline zero means there is no age-based authority.
type Reclaimable struct {
	Deadline time.Time
	Bytes    uint64
	Claim    func(context.Context) (retire func() error, release func(), err error)
}

// Sweep is shared by timed retention and local capacity pressure. A claim
// rechecks committed custody and acquires only the candidate's own fence; a
// nil retire operation skips an owned or changed candidate. The caller sets
// deadlines from its injected clock before listing any candidates.
func Sweep(ctx context.Context, now time.Time, entries []Reclaimable, need uint64) (uint64, error) {
	ordered := slices.Clone(entries)
	slices.SortStableFunc(ordered, func(a, b Reclaimable) int { return a.Deadline.Compare(b.Deadline) })
	var reclaimed uint64
	var result error
	for _, entry := range ordered {
		if err := ctx.Err(); err != nil {
			return reclaimed, errors.Join(result, err)
		}
		if entry.Deadline.IsZero() || entry.Deadline.After(now) {
			continue
		}
		retire, release, err := entry.Claim(ctx)
		if err != nil {
			if release != nil {
				release()
			}
			result = errors.Join(result, err)
			continue
		}
		if retire == nil {
			if release != nil {
				release()
			}
			continue
		}
		err = retire()
		if release != nil {
			release()
		}
		if err != nil {
			result = errors.Join(result, err)
			continue
		}
		reclaimed += min(^uint64(0)-reclaimed, entry.Bytes)
		if need != 0 && reclaimed >= need {
			break
		}
	}
	return reclaimed, result
}
