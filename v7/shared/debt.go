package shared

import (
	"errors"
	"time"

	"go.etcd.io/raft/v3/quorum"
	"mycelium/v7/internal/command"
)

var errReplayDebt = errors.New("shared: insufficient qualified replay time")

// Measured on a loaded pair. Fixed includes the retained bytes, election,
// preparation, reconciliation and first new decision. Step includes sync.
// Reserved covers the largest reachable custody and cancellation cascade.
type pairLimit struct {
	fixed, step time.Duration
	reserved    uint64
}

func (limit pairLimit) allows(left, right uint64) bool {
	const window = 75 * time.Second
	if limit.fixed <= 0 || limit.fixed >= window || limit.step <= 0 {
		return false
	}
	// Strict inequality. Subtract from the quotient to avoid overflowing
	// either a duration multiplication or the sum of two step counts.
	available := uint64((window - limit.fixed - 1) / limit.step)
	if left > available {
		return false
	}
	available -= left
	if right > available {
		return false
	}
	return limit.reserved <= available-right
}

type voterPair struct{ a, b uint64 }

// A matching confirmation proves application through the preceding
// position and retention of this seal. Other voters owe the entire
// command until an independently verified progress report covers it.
type replayWindow struct {
	limits    map[voterPair]pairLimit
	remaining map[uint64]uint64
}

func (w *replayWindow) reserve(r *reservation) error {
	_, f, err := command.Inspect(r.descriptor)
	if err != nil {
		return err
	}
	next := make(map[uint64]uint64)
	eligible := make(map[uint64]bool)
	for peer := range r.voters.IDs() {
		if r.votes[peer] {
			next[peer] = 1 // publication
			eligible[peer] = true
			continue
		}
		previous, known := w.remaining[peer]
		if !known {
			continue
		}
		if previous == ^uint64(0) || f.Steps > ^uint64(0)-previous-1 {
			return errReplayDebt
		}
		next[peer] = previous + f.Steps + 1
		eligible[peer] = true
	}
	if r.voters.VoteResult(eligible) != quorum.VoteWon {
		return errReplayDebt
	}
	for left, a := range next {
		for right, b := range next {
			if left < right && !w.limits[voterPair{left, right}].allows(a, b) {
				return errReplayDebt
			}
		}
	}
	w.remaining = next
	return nil
}
