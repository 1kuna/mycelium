package core

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"time"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// An immutable name is identified by digest and generation. Generation
// zero names the original seed. Never retry a delete against a digest alone.
type sweepItem struct {
	File       store.File
	Generation uint64
}

const (
	_ = iota + 1
	sweepItems
	_
	fileCleanup
	fileVersion
	reuseRevision
	_
	_ // store.JobReferences
	jobAssets
	retentionEvidence
	fileRenewals
	fileRenewalJobs
	sweepRevision
)

func maintenanceKey(owner, n uint64) paged.Key {
	return paged.Key{Space: paged.Maintenance, Owner: owner, Seq: n}
}
func fileKey(owner uint64, sha string) paged.Key {
	k := workerKey(owner, sha)
	k.Space = paged.Maintenance
	return k
}
func (item sweepItem) binding() [32]byte {
	raw, _ := json.Marshal(item)
	return sha256.Sum256(raw)
}

// Condemn commits logical expiry and a separate physical cleanup obligation.
// The held set and pending renewals are checked in this decision's base.
func (a *adminCommand) condemn(t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	b := t.Batch()
	v := b.View()
	if c.Phase == 1 && a.event.Ordinal != 0 {
		c.After = store.AfterRow(store.Files, store.RowNumber(paged.Key{Seq: a.event.Ordinal}))
	}
	row, more, err := store.NextRow(v, store.Files, c.After)
	if err != nil {
		return false, err
	}
	if !more || c.Phase > pruneBatch {
		result := pruneResult{Removed: c.Ordinal}
		if more {
			result.Next = c.After.Seq
		}
		a.result, err = json.Marshal(result)
		if err != nil || c.Ordinal == 0 {
			return true, err
		}
		return true, putJSON(b, maintenanceKey(sweepRevision, 0), f.Sequence+1)
	}
	c.Phase++
	c.After = store.AfterRow(store.Files, row)
	var item sweepItem
	if err := readJSON(v, store.Column(store.Files, row, "data"), &item.File); err != nil {
		return false, err
	}
	cutoff := min(a.event.Cutoff, time.Unix(0, f.Clock).Add(-DefaultFileRetention).UnixNano())
	sha := item.File.SHA256
	if !item.File.Seen.Before(time.Unix(0, cutoff)) || a.held[sha] {
		return false, nil
	}
	item.Generation, err = currentGeneration(v, sha)
	if err != nil {
		return false, err
	}
	c.Ordinal++
	target := item.target(f.Sequence+1, c.Ordinal)
	if err := replaceGeneration(b, sha, removedGeneration); err != nil {
		return false, err
	}
	if err := t.Delete(store.Files, sha); err != nil {
		return false, err
	}
	if err := putJSON(b, target.key(), item); err != nil {
		return false, err
	}
	return false, putJSON(b, fileKey(fileCleanup, sha), target)
}

func (item sweepItem) target(revision, ordinal uint64) SweepTarget {
	return SweepTarget{item.File.FileRef, item.Generation, revision, ordinal}
}

func (target SweepTarget) key() paged.Key {
	return paged.Key{Space: paged.Maintenance, Owner: sweepItems, Seq: target.Revision, Ordinal: target.Ordinal}
}

func removalCurrent(v *paged.View, target SweepTarget) (bool, error) {
	var current SweepTarget
	err := readJSON(v, fileKey(fileCleanup, target.Ref.SHA256), &current)
	if errors.Is(err, paged.ErrMissing) {
		return false, nil
	}
	return current == target, err
}

func (a *adminCommand) finishSweep(t *store.PagedTx) (bool, error) {
	b := t.Batch()
	v := b.View()
	r := a.event
	key := SweepTarget{Revision: r.Revision, Ordinal: r.Ordinal}.key()
	var item sweepItem
	err := readJSON(v, key, &item)
	if errors.Is(err, paged.ErrMissing) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if r.Digest != item.binding() {
		return false, command.ErrConflict
	}
	target := item.target(r.Revision, r.Ordinal)
	current, err := removalCurrent(v, target)
	if err != nil {
		return false, err
	}
	if current {
		if err := b.Delete(fileKey(fileCleanup, target.Ref.SHA256)); err != nil {
			return false, err
		}
	}
	return true, b.Delete(key)
}

func requireUnexpiredFile(v *paged.View, sha string) error {
	generation, err := currentGeneration(v, sha)
	if err != nil {
		return err
	}
	if generation == removedGeneration {
		return reupload("file")
	}
	return nil
}

func (a *adminCommand) holdFiles(v *paged.View, q *Queue, p *planExecution) error {
	if err := requireRenewedFiles(v); err != nil {
		return err
	}
	if err := planRows(v, store.Extensions, func(v *paged.View, n int64) error {
		var x store.RegisteredExtension
		if err := readJSON(v, store.Column(store.Extensions, n, "data"), &x); err != nil {
			return err
		}
		q.exts[x.Digest] = x.Extension
		return nil
	}); err != nil {
		return err
	}
	for id, j := range q.jobs {
		if len(j.Children) == 0 {
			continue
		}
		out := newAccepted()
		for _, child := range j.Children {
			row, err := loadControl(v, child)
			if err != nil {
				return err
			}
			if row.State.Terminal() {
				full, err := expandJob(v, row, true)
				if err != nil {
					return err
				}
				out.count(&full.Job)
			}
		}
		q.pieces[id] = out
	}
	for id, grant := range p.grants {
		if grant.KeptRef != 0 {
			if err := restoreAttempt(v, &grant, 1); err != nil {
				return err
			}
		} else if grant.KeptFiles != 0 {
			files, err := readFileRange(v, paged.Key{Space: paged.Attempt, Owner: grant.KeptFiles})
			if err != nil {
				return err
			}
			grant.Kept = files
		}
		q.attempts[id] = &grant.Attempt
	}
	a.held = q.held()
	a.planning = nil
	return nil
}
