package files

import (
	"cmp"
	"context"
	"slices"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

type attemptKey struct{}
type contentKey struct{}
type backgroundKey struct{}
type spareKey struct{}
type readsKey struct{}

// WithBackground marks writes made ahead of need, such as a waiting job's
// inputs (#3378). They may evict only entries nobody reads, and they teach
// the sweep an entry's cost but not a read.
func WithBackground(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundKey{}, true)
}

// WithSpare marks writes no production job waits for. They may take what other
// waiting jobs read, but never what production does.
func WithSpare(ctx context.Context) context.Context {
	return context.WithValue(ctx, spareKey{}, true)
}

// WithReads names the cache entries a launch is about to use. Restoring the
// floor for it leaves them alone, since it would only have to fetch or build
// them again.
func WithReads(ctx context.Context, keys []string) context.Context {
	return context.WithValue(ctx, readsKey{}, keys)
}

func background(ctx context.Context) bool {
	b, _ := ctx.Value(backgroundKey{}).(bool)
	return b
}

// WithWriteOwner associates subsequent setup reservations with a launch.
func WithWriteOwner(ctx context.Context, ref contract.AttemptRef) context.Context {
	return context.WithValue(ctx, attemptKey{}, ref)
}

// WithWriteContent identifies a reusable cache entry. Working copies
// inherit only the launch identity, never the cache key.
func WithWriteContent(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, contentKey{}, key)
}

// SampleWrites pairs receipts with free space under the same lock as
// admission, preallocation and settlement. No staging trees are walked.
func SampleWrites(sweep contract.Sweeper, volumes []contract.DiskVolume) []contract.DiskVolume {
	s, ok := sweep.(*sweeper)
	if !ok {
		return volumes
	}
	s.spaceMu.Lock()
	defer s.spaceMu.Unlock()
	// Even an empty ledger must be paired: a writer may have published
	// and released after the probe read free space.
	out := slices.Clone(volumes)
	for i := range out {
		v := &out[i]
		v.Writes = nil
		v.WritesUnpaired = true
		for _, root := range v.Roots {
			id, err := localfs.Volume(root)
			if err != nil || id != v.ID {
				continue
			}
			dev, err := device(root)
			if err != nil {
				continue
			}
			free, total, err := s.disk(root)
			if err != nil {
				continue
			}
			v.FreeBytes, v.TotalBytes = free, total
			v.RoomBytes, v.LentBytes, v.OverBytes = s.roomLocked(dev, free, total)
			if s.counted {
				idle := func(files idleFiles) uint64 {
					reach := s.reachLocked(dev, free, total, files)
					return reach - min(reach, v.RoomBytes)
				}
				v.Idle = &contract.IdleDisk{ForProduction: idle(s.idle), ForOthers: idle(s.spare)}
			}
			v.WritesUnpaired = false
			for hold := range s.reserved[dev] {
				v.Writes = append(v.Writes, hold.receipt)
			}
			slices.SortFunc(v.Writes, func(a, b contract.PendingWrite) int { return cmp.Compare(a.ID, b.ID) })
			break
		}
	}
	return out
}
