package core

import (
	"context"
	"errors"
	"io"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

const (
	legacySweepHeader  = 1
	legacySweepSuccess = 3
)

type legacySweep struct {
	Revision, Total, Pending uint64
}

type legacySweepUpgrade struct {
	Sweep legacySweep
	// Indexed generations with a local tombstone from the old sweep.
	Marked []uint64
}

// The returned writer is exclusive and has not started serving. Only local
// marker metadata is inspected here. The conversion and removal of every
// legacy fence publish together, even if startup is interrupted.
func (m *Member) upgradeFileSweep(ctx context.Context) error {
	var upgrade legacySweepUpgrade
	err := m.exec.data.Read(ctx, func(v *paged.View) error {
		err := readJSON(v, maintenanceKey(legacySweepHeader, 0), &upgrade.Sweep)
		if errors.Is(err, paged.ErrMissing) {
			return nil
		}
		if err != nil {
			return err
		}
		if upgrade.Sweep.Revision == 0 || upgrade.Sweep.Total == 0 {
			return paged.ErrCorrupt
		}
		markers, ok := m.config.Blobs.(interface{ LocalExpiryMarker(string) (bool, error) })
		if !ok {
			return errors.New("cannot reconcile an unfinished file sweep without its local expiry markers")
		}
		for n := uint64(1); n <= upgrade.Sweep.Total; n++ {
			var item sweepItem
			if err := readJSON(v, maintenanceKey(sweepItems, n), &item); err != nil {
				return err
			}
			generation, err := currentGeneration(v, item.File.SHA256)
			if err != nil {
				return err
			}
			if generation != item.Generation {
				continue
			}
			marked, err := markers.LocalExpiryMarker(item.File.SHA256)
			if err != nil {
				return err
			}
			if marked {
				upgrade.Marked = append(upgrade.Marked, n)
			}
		}
		return nil
	})
	if err != nil || upgrade.Sweep.Revision == 0 {
		return err
	}
	return m.request(ctx, command.Request{Op: command.UpgradeFileSweep}, upgrade, 0, true, nil)
}

func (u legacySweepUpgrade) valid() bool {
	if u.Sweep.Revision == 0 || u.Sweep.Total == 0 || u.Sweep.Pending > u.Sweep.Total {
		return false
	}
	var prev uint64
	for _, n := range u.Marked {
		if n <= prev || n > u.Sweep.Total {
			return false
		}
		prev = n
	}
	return true
}

func (u legacySweepUpgrade) apply(t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	b := t.Batch()
	header := maintenanceKey(legacySweepHeader, 0)
	if c.Phase == 1 {
		var sweep legacySweep
		if err := readJSON(b.View(), header, &sweep); err != nil {
			return false, err
		}
		if sweep != u.Sweep {
			return false, command.ErrConflict
		}
		c.Phase++
	}
	if c.Ordinal < u.Sweep.Total {
		c.Ordinal++
		oldKey := maintenanceKey(sweepItems, c.Ordinal)
		var item sweepItem
		if err := readJSON(b.View(), oldKey, &item); err != nil {
			return false, err
		}
		sha := item.File.SHA256
		fence := fileKey(fileCleanup, sha)
		record, err := b.View().Seek(fence)
		if err != nil && err != io.EOF {
			return false, err
		}
		if record.Key == fence {
			if err := b.Delete(fence); err != nil {
				return false, err
			}
		}
		if err := b.Delete(oldKey); err != nil {
			return false, err
		}
		if c.After.Ordinal == uint64(len(u.Marked)) || u.Marked[c.After.Ordinal] != c.Ordinal {
			// Untouched files go back through normal custody and age checks.
			return false, nil
		}
		c.After.Ordinal++
		generation, err := currentGeneration(b.View(), sha)
		if err != nil || generation != item.Generation {
			return false, err
		}
		if err := expireFile(t, item, f.Sequence+1, c.Ordinal); err != nil {
			return false, err
		}
		return false, putJSON(b, maintenanceKey(sweepRevision, 0), f.Sequence+1)
	}
	if c.Ordinal-u.Sweep.Total < u.Sweep.Pending {
		c.Ordinal++
		return false, b.Delete(maintenanceKey(legacySweepSuccess, c.Ordinal-u.Sweep.Total))
	}
	return true, b.Delete(header)
}
