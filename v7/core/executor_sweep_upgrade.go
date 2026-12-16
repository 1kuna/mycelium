package core

import (
	"context"
	"errors"
	"io"
	"log"
	"time"

	"mycelium/v7/contract"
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

type legacySweepMarker struct {
	Ordinal, Generation uint64
}

type legacySweepUpgrade struct {
	Sweep legacySweep
	// Local markers, bound to the indexed generations at cutover.
	Marked []legacySweepMarker
}

// UpgradeLegacyFileSweep converts the old sweep before serving, using only
// local markers. Replacement verification is durable background work.
func (m *Member) UpgradeLegacyFileSweep(ctx context.Context) error {
	if m.seal == nil {
		return nil
	}
	return m.upgradeFileSweep(ctx)
}

// The returned writer is exclusive and has not started serving. Pending
// replacements and old fence removal publish in the same decision.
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
		markers, ok := m.config.Blobs.(interface {
			LocalExpiryMarker(string) (bool, error)
		})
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
			if generation == removedGeneration {
				continue
			}
			marked, err := markers.LocalExpiryMarker(item.File.SHA256)
			if err != nil {
				return err
			}
			if !marked {
				continue
			}
			upgrade.Marked = append(upgrade.Marked, legacySweepMarker{
				Ordinal: n, Generation: generation,
			})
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
	for _, mark := range u.Marked {
		if mark.Ordinal <= prev || mark.Ordinal > u.Sweep.Total || mark.Generation == removedGeneration {
			return false
		}
		prev = mark.Ordinal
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
		if c.After.Ordinal == uint64(len(u.Marked)) || u.Marked[c.After.Ordinal].Ordinal != c.Ordinal {
			// Untouched files go back through normal custody and age checks.
			return false, nil
		}
		mark := u.Marked[c.After.Ordinal]
		c.After.Ordinal++
		generation, err := currentGeneration(b.View(), sha)
		if err != nil {
			return false, err
		}
		if generation != mark.Generation {
			return false, command.ErrConflict
		}
		if item.Generation != generation {
			item.Generation = generation
			return false, putJSON(b, fileKey(legacyReplacement, sha), item)
		}
		return false, expireFile(t, item, f.Sequence+1, c.Ordinal)
	}
	if c.Ordinal-u.Sweep.Total < u.Sweep.Pending {
		c.Ordinal++
		return false, b.Delete(maintenanceKey(legacySweepSuccess, c.Ordinal-u.Sweep.Total))
	}
	return true, b.Delete(header)
}

type legacyReplacementResult struct {
	SHA        string
	Generation uint64
	Present    bool
}

func pendingLegacyReplacement(v *paged.View, sha string) (bool, error) {
	key := fileKey(legacyReplacement, sha)
	row, err := v.Seek(key)
	if errors.Is(err, io.EOF) {
		return false, nil
	}
	return row.Key == key, err
}

func requireReconciledFile(v *paged.View, sha string) error {
	pending, err := pendingLegacyReplacement(v, sha)
	if pending && err == nil {
		return apiErr(503, contract.CodeFileReconciliationPending, "file availability is pending legacy expiry reconciliation")
	}
	return err
}

func (r legacyReplacementResult) apply(t *store.PagedTx, f command.Facts) (bool, error) {
	b := t.Batch()
	key := fileKey(legacyReplacement, r.SHA)
	var item sweepItem
	err := readJSON(b.View(), key, &item)
	if errors.Is(err, paged.ErrMissing) || err == nil && item.Generation != r.Generation {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if r.Present {
		return true, b.Delete(key)
	}
	// Both copies are already absent. Record logical expiry without
	// creating a physical deletion that could race a fresh upload.
	if err := replaceGeneration(b, r.SHA, removedGeneration); err != nil {
		return false, err
	}
	if err := t.Delete(store.Files, r.SHA); err != nil {
		return false, err
	}
	return true, putJSON(b, maintenanceKey(fileExpiryRevision, 0), f.Sequence+1)
}

type legacyReplacementStore interface {
	RestoreLegacyReplacement(context.Context, contract.FileRef, bool, func() (bool, error), func(bool) error) (bool, error)
}

// ReconcileLegacyReplacements settles hot copies before starting any cold
// work. Each unresolved digest may have one independent cold probe in flight.
func (m *Member) ReconcileLegacyReplacements(ctx context.Context) error {
	after := maintenanceKey(legacyReplacement, 0)
	var cold []sweepItem
	var first error
	for ctx.Err() == nil {
		var item sweepItem
		err := m.read(ctx, func(v *paged.View) error {
			row, err := v.Next(after)
			if err != nil {
				return err
			}
			if row.Space != after.Space || row.Owner != after.Owner {
				return io.EOF
			}
			after = row.Key
			return readJSON(v, after, &item)
		})
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		sha := item.File.SHA256
		if started, busy := m.legacyProbes.Load(sha); busy {
			log.Printf("queue: legacy file %s still checking NAS since %s", sha, started.(time.Time).UTC().Format(time.RFC3339))
			continue
		}
		needsCold, err := m.reconcileLegacyReplacement(ctx, item, false)
		if err != nil && first == nil {
			first = err
		}
		if needsCold {
			cold = append(cold, item)
		}
	}
	for _, item := range cold {
		sha := item.File.SHA256
		started := m.clock.Now()
		if _, busy := m.legacyProbes.LoadOrStore(sha, started); busy {
			continue
		}
		go func() {
			defer m.legacyProbes.Delete(sha)
			log.Printf("queue: legacy file %s checking NAS since %s", sha, started.UTC().Format(time.RFC3339))
			_, err := m.reconcileLegacyReplacement(ctx, item, true)
			if ctx.Err() == nil {
				log.Printf("queue: legacy file %s NAS check ended after %s (error=%v)", sha, m.clock.Now().Sub(started), err)
			}
		}()
	}
	return first
}

func (m *Member) reconcileLegacyReplacement(ctx context.Context, item sweepItem, allowCold bool) (bool, error) {
	blobs, ok := m.config.Blobs.(legacyReplacementStore)
	if !ok {
		return false, errors.New("cannot reconcile legacy expiry without its blob store")
	}
	sha := item.File.SHA256
	return blobs.RestoreLegacyReplacement(ctx, item.File.FileRef, allowCold, func() (bool, error) {
		var current bool
		err := m.read(ctx, func(v *paged.View) error {
			var pending sweepItem
			err := readJSON(v, fileKey(legacyReplacement, sha), &pending)
			if errors.Is(err, paged.ErrMissing) {
				return nil
			}
			current = pending.Generation == item.Generation
			return err
		})
		return current, err
	}, func(present bool) error {
		result := legacyReplacementResult{SHA: sha, Generation: item.Generation, Present: present}
		if present {
			return m.request(ctx, command.Request{Op: command.SettleLegacyReplacement}, result, 0, true, nil)
		}
		return m.expireFileRequest(ctx, command.SettleLegacyReplacement, result, []sweepItem{item})
	})
}
