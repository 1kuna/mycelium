package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/launch"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

var errCheckpointCustodyMoved = errors.New("checkpoint retention custody changed")

// The custody proof binds every published source of references. Checkpoint
// payloads themselves can change without invalidating the ownership walk.
func checkpointCustodyDigest(v *paged.View) ([32]byte, error) {
	h := sha256.New()
	jobs := store.Column(store.Jobs, 0, "data").Owner
	for _, span := range [...]struct {
		space       paged.Space
		first, last uint64
	}{
		{paged.Column, jobs, jobs},
		{paged.JobSpec, 1 << 63, math.MaxUint64},
		{paged.Worker, workerLaunch, workerLaunch},
		{paged.Maintenance, fileRenewals, fileRenewals},
		{paged.Maintenance, store.DetachingFamily.Owner, store.DetachingFamily.Owner},
	} {
		digest, indexed, err := v.RangeDigest(paged.Key{Space: span.space, Owner: span.first},
			paged.Key{Space: span.space, Owner: span.last, Seq: math.MaxUint64, Ordinal: math.MaxUint64})
		if err != nil {
			return [32]byte{}, err
		}
		if !indexed {
			return [32]byte{}, paged.ErrBase
		}
		h.Write(digest[:])
	}
	var digest [32]byte
	h.Sum(digest[:0])
	return digest, nil
}

func readCheckpointOwners(v *paged.View) (map[uint64]bool, error) {
	owners := make(map[uint64]bool)
	if err := planRows(v, store.Jobs, func(v *paged.View, row int64) error {
		key, err := store.LiveJobData(v, row)
		if err != nil {
			return err
		}
		var j pagedJob
		if err := readJSON(v, key, &j); err != nil {
			return err
		}
		if j.CheckpointRef != 0 {
			owners[j.CheckpointRef] = true
		}
		return nil
	}); err != nil {
		return nil, err
	}
	// Retained advertisements can still name the checkpoint an attempt
	// started from after the job has published a newer one.
	if err := visitCheckpointCustody(v, paged.Key{Space: paged.Worker, Owner: workerLaunch}, func(key paged.Key) (paged.Key, error) {
		var offer launchRecord
		err := readJSON(v, key, &offer)
		return offer.Keys[launch.Checkpoint], err
	}, owners); err != nil {
		return nil, err
	}
	// Keep the referenced range until a pending file renewal consumes it.
	err := visitCheckpointCustody(v, maintenanceKey(fileRenewals, 0), func(key paged.Key) (paged.Key, error) {
		var renewal fileRenewal
		err := readJSON(v, key, &renewal)
		return renewal.After, err
	}, owners)
	return owners, err
}

func visitCheckpointCustody(v *paged.View, prefix paged.Key, reference func(paged.Key) (paged.Key, error), owners map[uint64]bool) error {
	for r, err := v.Seek(prefix); ; r, err = v.Next(r.Key) {
		if err == io.EOF || err == nil && (r.Space != prefix.Space || r.Owner != prefix.Owner) {
			return nil
		}
		if err != nil {
			return err
		}
		key, err := reference(r.Key)
		if err != nil {
			return err
		}
		if key.Space == paged.Checkpoint {
			owners[key.Owner] = true
		}
	}
}

// Scan whole owners on a pinned generation. If a publication invalidates
// the proof, reconsider that batch the next time the retention pass runs.
func (m *Member) reclaimCheckpointPayloads(ctx context.Context, term uint64) error {
	var custody [32]byte
	var live map[uint64]bool
	for next := uint64(1); next != 0; {
		var candidates []uint64
		err := m.bulkRead(ctx, func(v *paged.View) error {
			for i := range pruneDecision {
				r, err := v.Seek(paged.Key{Space: paged.Checkpoint, Owner: next})
				if err == io.EOF || err == nil && r.Space != paged.Checkpoint {
					next = 0
					return nil
				}
				if err != nil {
					return err
				}
				if i == 0 {
					stamp, err := checkpointCustodyDigest(v)
					if err != nil {
						return err
					}
					if live == nil || custody != stamp {
						live, err = readCheckpointOwners(v)
						if err != nil {
							return err
						}
						custody = stamp
					}
				}
				if !live[r.Owner] {
					candidates = append(candidates, r.Owner)
				}
				next = r.Owner + 1
				if next == 0 {
					return nil
				}
			}
			return nil
		})
		if err != nil {
			return fmt.Errorf("walk checkpoint ownership: %w", err)
		}
	owners:
		for _, owner := range candidates {
			for {
				event := command.Event{Op: command.Prune, Phase: pruneCheckpointPayloads, Ordinal: owner, Digest: custody}
				var result pruneResult
				err := m.decideEvent(ctx, term, event, nil, &result)
				if errors.Is(err, errCheckpointCustodyMoved) {
					break owners
				}
				if err != nil {
					return fmt.Errorf("reclaim checkpoint owner %d: %w", owner, err)
				}
				if result.Next == 0 {
					break
				}
			}
		}
	}
	return nil
}

func (a *adminCommand) pruneCheckpointPayloads(v *paged.View, t *store.PagedTx, c *paged.Cursor, result *pruneResult, finish func() (bool, error)) (bool, error) {
	prefix := paged.Key{Space: paged.Checkpoint, Owner: a.event.Ordinal}
	if c.Ordinal == 0 {
		// Drop the companion first, so a crash after the last payload
		// never leaves a launch-range index without its owner.
		index := store.LaunchRangeKey(prefix)
		r, err := v.Seek(index)
		if err != nil && err != io.EOF {
			return false, err
		}
		if r.Key == index {
			c.Ordinal++
			return false, t.Batch().Delete(index)
		}
	}
	r, err := v.Seek(prefix)
	if err == io.EOF || err == nil && (r.Space != prefix.Space || r.Owner != prefix.Owner) {
		return finish()
	}
	if err != nil {
		return false, err
	}
	if c.Ordinal == pruneDecision {
		result.Next = prefix.Owner
		return finish()
	}
	c.Ordinal++
	return false, t.Batch().Delete(r.Key)
}
