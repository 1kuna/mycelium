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

var errFileRenewalPending = errors.New("file retention renewals pending")

// A renewal owns its source until the last batch commits. After is a
// position in an immutable manifest, not a copy of its variable-size files.
type fileRenewal struct {
	After paged.Key
	Piece uint64
	Clock int64
	Job   int64
}

func (r fileRenewal) contains(key paged.Key) bool {
	return key.Space == r.After.Space && key.Owner == r.After.Owner &&
		(key.Space != paged.Attempt || key.Seq == 0) &&
		(key.Space != paged.Manifest || r.Piece == 0 || key.Seq == r.After.Seq)
}

func (s *jobStep) queueRenewal(after paged.Key, piece uint64) error {
	if after.Owner == 0 {
		return nil
	}
	renewal := fileRenewal{After: after, Clock: s.f.Clock, Job: s.RenewJob}
	if after.Space == paged.Manifest {
		renewal.Piece = piece
	}
	record, err := s.v.Next(after)
	if err == io.EOF || err == nil && !renewal.contains(record.Key) {
		return nil
	}
	if err != nil {
		return err
	}
	s.Renewals++
	key := maintenanceKey(fileRenewals, s.f.Sequence+1)
	key.Ordinal = s.Renewals
	if err := putJSON(s.tx.Batch(), key, renewal); err != nil {
		return err
	}
	pin := fileRenewalPin(renewal.Job, key.Seq)
	var remaining uint64
	if err := readJSON(s.v, pin, &remaining); err != nil && !errors.Is(err, paged.ErrMissing) {
		return err
	}
	return putJSON(s.tx.Batch(), pin, remaining+1)
}

func fileRenewalPin(row int64, sequence uint64) paged.Key {
	return paged.Key{Space: paged.Maintenance, Owner: fileRenewalJobs, Seq: uint64(row), Ordinal: sequence}
}

func jobHasFileRenewal(v *paged.View, row int64) (bool, error) {
	first := fileRenewalPin(row, 0)
	record, err := v.Seek(first)
	if err == io.EOF {
		return false, nil
	}
	return record.Space == first.Space && record.Owner == first.Owner && record.Seq == first.Seq, err
}

func firstFileRenewal(v *paged.View) (paged.Key, error) {
	row, err := v.Seek(maintenanceKey(fileRenewals, 0))
	if err == io.EOF || err == nil && (row.Space != paged.Maintenance || row.Owner != fileRenewals) {
		return paged.Key{}, nil
	}
	return row.Key, err
}

func requireRenewedFiles(v *paged.View) error {
	key, err := firstFileRenewal(v)
	if err == nil && key != (paged.Key{}) {
		return errFileRenewalPending
	}
	return err
}

// The maintenance producer reads an immutable range on a bulk pin. The
// agreed batch carries only refs and advances exactly the cursor it used.
type fileRenewalBatch struct {
	Key    paged.Key
	Before fileRenewal
	After  paged.Key
	Refs   []contract.FileRef
}

func (b fileRenewalBatch) valid() bool {
	if b.Key.Space != paged.Maintenance || b.Key.Owner != fileRenewals || b.Key.Seq == 0 ||
		b.Key.Ordinal == 0 || b.Before.After.Owner == 0 || len(b.Refs) > pruneDecision {
		return false
	}
	switch b.Before.After.Space {
	case paged.Manifest, paged.Checkpoint, paged.Output, paged.Dependency, paged.Attempt:
	default:
		return false
	}
	if b.After != (paged.Key{}) && (!b.Before.contains(b.After) ||
		b.After.Seq < b.Before.After.Seq ||
		b.After.Seq == b.Before.After.Seq && b.After.Ordinal <= b.Before.After.Ordinal) {
		return false
	}
	for _, ref := range b.Refs {
		if !ref.Valid() {
			return false
		}
	}
	return true
}

func prepareFileRenewal(v *paged.View) (batch fileRenewalBatch, err error) {
	batch.Key, err = firstFileRenewal(v)
	if err != nil || batch.Key == (paged.Key{}) {
		return batch, err
	}
	if err := readJSON(v, batch.Key, &batch.Before); err != nil {
		return batch, err
	}
	renewal := batch.Before
	for range pruneDecision {
		record, err := v.Next(renewal.After)
		if err == io.EOF || err == nil && !renewal.contains(record.Key) {
			return batch, nil
		}
		if err != nil {
			return batch, err
		}
		renewal.After = record.Key
		if record.Space == paged.Manifest && renewal.Piece != 0 && record.Seq == 0 {
			shadow := paged.Key{Space: paged.Shadow, Owner: record.Owner, Seq: renewal.Piece, Ordinal: record.Ordinal}
			found, err := v.Seek(shadow)
			if err != nil && err != io.EOF {
				return batch, err
			}
			if found.Key == shadow {
				continue
			}
		}
		var file store.ManifestFile
		var scan paged.StringScan
		for done := false; !done; {
			if err := v.ReadStep(func(step *paged.View) error {
				var err error
				_, done, err = step.ReadMetadata(record.Key, &scan, "Name", &file)
				return err
			}); err != nil {
				return batch, err
			}
		}
		if file.Ref.SHA256 != "" {
			batch.Refs = append(batch.Refs, file.Ref)
		}
	}
	batch.After = renewal.After
	return batch, nil
}

func (b fileRenewalBatch) apply(v *paged.View, t *store.PagedTx, c *paged.Cursor) (bool, error) {
	if c.Ordinal == 0 {
		key, err := firstFileRenewal(v)
		if err != nil {
			return false, err
		}
		if key != b.Key {
			return false, command.ErrConflict
		}
		var actual fileRenewal
		if err := readJSON(v, key, &actual); err != nil {
			return false, err
		}
		if actual != b.Before {
			return false, command.ErrConflict
		}
	}
	if c.Ordinal < uint64(len(b.Refs)) {
		ref := b.Refs[c.Ordinal]
		c.Ordinal++
		return false, renewRetainedFile(v, t, ref, b.Before.Clock)
	}
	if b.After == (paged.Key{}) {
		pin := fileRenewalPin(b.Before.Job, b.Key.Seq)
		var remaining uint64
		if err := readJSON(v, pin, &remaining); err != nil {
			return false, err
		}
		if err := t.Batch().Delete(b.Key); err != nil {
			return false, err
		}
		if remaining == 1 {
			return true, t.Batch().Delete(pin)
		}
		if remaining == 0 {
			return false, paged.ErrCorrupt
		}
		return true, putJSON(t.Batch(), pin, remaining-1)
	}
	next := b.Before
	next.After = b.After
	return true, putJSON(t.Batch(), b.Key, next)
}

func renewFileIndex(v *paged.View, t *store.PagedTx, ref contract.FileRef, clock int64) error {
	now := time.Unix(0, clock).UTC()
	var file store.File
	ok, err := pagedRow(v, store.Files, ref.SHA256, &file)
	if err != nil || ok && !file.Seen.Before(now) {
		return err
	}
	return writeRow(t, store.Files, ref.SHA256, store.File{FileRef: ref, Seen: now}, clock)
}

// RunFileRetention responds to committed work, including work left by a
// previous leader. The idle wait holds neither a database pin nor a writer.
func (m *Member) RunFileRetention(ctx context.Context) {
	for ctx.Err() == nil {
		index := m.exec.data.Current().Index
		if err := m.renewFileRetention(ctx); err != nil && ctx.Err() == nil {
			log.Printf("queue: file retention renewal: %v", err)
		}
		if err := m.exec.data.AwaitIndex(ctx, index+1); err != nil {
			return
		}
	}
}

func (m *Member) renewFileRetention(ctx context.Context) error {
	m.renewals.Lock()
	defer m.renewals.Unlock()
	for {
		var batch fileRenewalBatch
		err := m.exec.data.Read(ctx, func(v *paged.View) error {
			var err error
			batch, err = prepareFileRenewal(v)
			return err
		})
		if err != nil || batch.Key == (paged.Key{}) {
			return err
		}
		if err := m.request(ctx, command.Request{Op: command.RenewFileRetention}, batch, 0, true, nil); err != nil {
			return err
		}
	}
}

// A fenced generation belongs to an already ordered unlink. Keep its desired
// timestamp with the fence without changing Seen before the unlink settles.
type sweepRenewal struct {
	Generation uint64
	Clock      int64
}

func renewRetainedFile(v *paged.View, t *store.PagedTx, ref contract.FileRef, clock int64) error {
	generation, err := currentGeneration(v, ref.SHA256)
	if err != nil || generation == removedGeneration {
		return err
	}
	var fenced string
	err = readJSON(v, fileKey(sweepFence, ref.SHA256), &fenced)
	if errors.Is(err, paged.ErrMissing) {
		return renewFileIndex(v, t, ref, clock)
	}
	if err != nil {
		return err
	}
	if fenced != ref.SHA256 {
		return paged.ErrCorrupt
	}
	key := fileKey(sweepRenewals, ref.SHA256)
	var prior sweepRenewal
	err = readJSON(v, key, &prior)
	if err == nil && prior.Generation == generation && prior.Clock >= clock {
		return nil
	}
	if err != nil && !errors.Is(err, paged.ErrMissing) {
		return err
	}
	return putJSON(t.Batch(), key, sweepRenewal{Generation: generation, Clock: clock})
}

func settleSweepRenewal(v *paged.View, t *store.PagedTx, ref contract.FileRef, generation uint64) error {
	key := fileKey(sweepRenewals, ref.SHA256)
	var renewal sweepRenewal
	err := readJSON(v, key, &renewal)
	if errors.Is(err, paged.ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	if generation != removedGeneration && renewal.Generation == generation {
		if err := renewFileIndex(v, t, ref, renewal.Clock); err != nil {
			return err
		}
	}
	return t.Batch().Delete(key)
}
