package shared

import (
	"errors"
	"maps"
	"slices"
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
	limits          map[voterPair]pairLimit
	remaining       map[uint64]uint64
	snapshotThrough uint64
}

func (w *replayWindow) reserve(r *reservation) error {
	_, f, err := command.Inspect(r.descriptor)
	if err != nil {
		return err
	}
	if !r.votes[r.leader] || r.voters.VoteResult(r.votes) != quorum.VoteWon {
		return errReplayDebt
	}
	next := make(map[uint64]uint64)
	fits := func(peer, steps uint64) bool {
		for other, debt := range next {
			pair := voterPair{min(peer, other), max(peer, other)}
			if !w.limits[pair].allows(steps, debt) {
				return false
			}
		}
		return true
	}

	// Every confirming pair must be qualified, including both sides of
	// a joint configuration. Only a fresh seal can readmit a laggard.
	voters := slices.Sorted(maps.Keys(r.voters.IDs()))
	for _, peer := range voters {
		if r.votes[peer] {
			if !fits(peer, 1) {
				return errReplayDebt
			}
			next[peer] = 1
		}
	}
	for _, peer := range voters {
		previous, known := w.remaining[peer]
		if r.votes[peer] || !known {
			continue
		}
		if previous < ^uint64(0)-f.Steps {
			steps := previous + f.Steps + 1
			if fits(peer, steps) {
				next[peer] = steps
				continue
			}
		}
		// Stop charging this voter once. After publication compact through
		// this entry so a returning peer can recover from a verified root.
		w.snapshotThrough = f.Index
	}
	w.remaining = next
	return nil
}
