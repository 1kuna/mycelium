package core

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"time"

	"mycelium/v7/contract"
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
type sweepState struct {
	Revision, Total, Recorded, Pending uint64
	Cutoff                             int64
}

const (
	sweepHeader = iota + 1
	sweepItems
	sweepSuccess
	sweepFence
	fileVersion
	reuseRevision
	_
	_ // store.JobReferences
	jobAssets
	retentionEvidence
	fileRenewals
	fileRenewalJobs
	sweepRenewals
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

func readSweep(v *paged.View) (s sweepState, err error) {
	err = readJSON(v, maintenanceKey(sweepHeader, 0), &s)
	if errors.Is(err, paged.ErrMissing) {
		err = nil
	}
	return
}

func (a *adminCommand) condemn(t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	b := t.Batch()
	v := b.View()
	if c.Phase == 1 {
		s, err := readSweep(v)
		if err != nil || s.Revision != 0 {
			return false, errors.Join(err, command.ErrConflict)
		}
		c.Phase++
	}
	row, more, err := store.NextRow(v, store.Files, c.After)
	if err != nil {
		return false, err
	}
	cutoff := min(a.event.Cutoff, time.Unix(0, f.Clock).Add(-DefaultFileRetention).UnixNano())
	if !more {
		if c.Ordinal == 0 {
			return true, nil
		}
		return true, putJSON(b, maintenanceKey(sweepHeader, 0), sweepState{Revision: f.Sequence + 1, Total: c.Ordinal, Cutoff: cutoff})
	}
	c.After = store.AfterRow(store.Files, row)
	var item sweepItem
	if err := readJSON(v, store.Column(store.Files, row, "data"), &item.File); err != nil {
		return false, err
	}
	sha := item.File.SHA256
	if !item.File.Seen.Before(time.Unix(0, cutoff)) || a.held[sha] {
		return false, nil
	}
	if err := readJSON(v, fileKey(fileVersion, sha), &item.Generation); err != nil && !errors.Is(err, paged.ErrMissing) {
		return false, err
	}
	c.Ordinal++
	if err := putJSON(b, maintenanceKey(sweepItems, c.Ordinal), item); err != nil {
		return false, err
	}
	return false, putJSON(b, fileKey(sweepFence, sha), sha)
}

// Resolve exactly the next immutable name on the leader. No pin or writer
// survives the call into storage. A crash before ordering this observation
// leaves the same obligation at the head.
func (e *executor) nextUnlink(ctx context.Context, remove func(context.Context, contract.FileRef, uint64) error) (command.Event, error) {
	var s sweepState
	var item sweepItem
	err := e.data.ReadControl(ctx, func(v *paged.View) error {
		var err error
		s, err = readSweep(v)
		if err != nil || s.Revision == 0 || s.Pending == condemnBatch || s.Recorded == s.Total {
			return err
		}
		return readJSON(v, maintenanceKey(sweepItems, s.Recorded+1), &item)
	})
	if err != nil {
		return command.Event{}, err
	}
	if s.Revision == 0 {
		return command.Event{}, io.EOF
	}
	event := command.Event{Op: command.FinishFileSweep, Revision: s.Revision, Ordinal: s.Recorded}
	if s.Pending == condemnBatch || s.Recorded == s.Total {
		event.Phase = 1
		return event, nil
	}
	event.Ordinal++
	event.Digest = item.binding()
	err = remove(ctx, item.File.FileRef, item.Generation)
	if ctx.Err() != nil {
		return command.Event{}, ctx.Err()
	}
	if err == nil || errors.Is(err, fs.ErrNotExist) {
		event.Success = 1
		err = nil
	}
	return event, err
}

func (a *adminCommand) finishSweep(t *store.PagedTx, c *paged.Cursor, revision uint64) (bool, error) {
	b := t.Batch()
	v := b.View()
	s, err := readSweep(v)
	if err != nil {
		return false, err
	}
	r := a.event
	if s.Revision == 0 || s.Revision != r.Revision {
		return true, nil
	}
	header := maintenanceKey(sweepHeader, 0)
	if r.Phase == 0 {
		if r.Ordinal <= s.Recorded {
			return true, nil
		}
		if r.Ordinal != s.Recorded+1 || r.Ordinal > s.Total || s.Pending >= condemnBatch {
			return false, command.ErrConflict
		}
		var item sweepItem
		if err := readJSON(v, maintenanceKey(sweepItems, r.Ordinal), &item); err != nil {
			return false, err
		}
		if r.Digest != item.binding() {
			return false, command.ErrConflict
		}
		// The high-water mark consumes failures as well. At most one batch of
		// successful ordinals needs a separate durable record.
		s.Recorded++
		if r.Success == 1 {
			s.Pending++
			if err := putJSON(b, maintenanceKey(sweepSuccess, s.Pending), r.Ordinal); err != nil {
				return false, err
			}
		}
		return true, putJSON(b, header, s)
	}
	if r.Ordinal != s.Recorded || s.Pending < condemnBatch && s.Recorded < s.Total {
		return true, nil
	}
	if c.Phase == 1 && c.Ordinal < s.Pending {
		c.Ordinal++
		k := maintenanceKey(sweepSuccess, c.Ordinal)
		var n uint64
		if err := readJSON(v, k, &n); err != nil {
			return false, err
		}
		var item sweepItem
		if err := readJSON(v, maintenanceKey(sweepItems, n), &item); err != nil {
			return false, err
		}
		if err := b.Delete(k); err != nil {
			return false, err
		}
		sha := item.File.SHA256
		var file store.File
		found, err := pagedRow(v, store.Files, sha, &file)
		if err != nil || !found || !sweepExpired(file, time.Unix(0, s.Cutoff)) {
			return false, err
		}
		generation, err := currentGeneration(v, sha)
		if err != nil {
			return false, err
		}
		if generation != item.Generation {
			return false, nil
		}
		if err := replaceGeneration(b, sha, removedGeneration); err != nil {
			return false, err
		}
		return false, t.Delete(store.Files, sha)
	}
	if s.Recorded < s.Total {
		s.Pending = 0
		return true, putJSON(b, header, s)
	}
	if c.Phase == 1 {
		c.Phase++
		c.Ordinal = 0
	}
	if c.Ordinal == s.Total {
		return true, b.Delete(header)
	}
	c.Ordinal++
	key := maintenanceKey(sweepItems, c.Ordinal)
	var item sweepItem
	if err := readJSON(v, key, &item); err != nil {
		return false, err
	}
	// A stat started before or during the sweep cannot renew surviving
	// bytes. Advance only the reuse token, never the immutable file name.
	sha := item.File.SHA256
	generation, err := currentGeneration(v, sha)
	if err != nil {
		return false, err
	}
	if generation != removedGeneration {
		if err := putJSON(b, fileKey(reuseRevision, sha), revision); err != nil {
			return false, err
		}
	}
	if err := settleSweepRenewal(v, t, item.File.FileRef, generation); err != nil {
		return false, err
	}
	if err := b.Delete(fileKey(sweepFence, sha)); err != nil {
		return false, err
	}
	return false, b.Delete(key)
}

func checkFileFence(v *paged.View, sha string) error {
	var id string
	err := readJSON(v, fileKey(sweepFence, sha), &id)
	if errors.Is(err, paged.ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	if id != sha {
		return paged.ErrCorrupt
	}
	return reupload("file")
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
