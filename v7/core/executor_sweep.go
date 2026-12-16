package core

import (
	"crypto/sha256"
	"errors"
	"io"
	"math"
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
	legacyReplacement
	fileExpiryRevision
)

func maintenanceKey(owner, n uint64) paged.Key {
	return paged.Key{Space: paged.Maintenance, Owner: owner, Seq: n}
}
func fileKey(owner uint64, sha string) paged.Key {
	k := workerKey(owner, sha)
	k.Space = paged.Maintenance
	return k
}

var errFileCustodyMoved = errors.New("file expiry custody changed")

type fileExpiry struct {
	Custody [32]byte
	Cutoff  int64
	Items   []sweepItem
}

func (p fileExpiry) valid() bool {
	if p.Cutoff == 0 || len(p.Items) == 0 || len(p.Items) > pruneDecision {
		return false
	}
	for _, item := range p.Items {
		if !item.File.FileRef.Valid() || item.Generation == removedGeneration {
			return false
		}
	}
	return true
}

// Only committed references can change the held set. Subtree digests bind
// those ranges without reading their manifests or scanning their rows.
func fileCustodyDigest(v *paged.View) ([32]byte, error) {
	h := sha256.New()
	fold := func(space paged.Space, first, last uint64) error {
		digest, indexed, err := v.RangeDigest(paged.Key{Space: space, Owner: first},
			paged.Key{Space: space, Owner: last, Seq: math.MaxUint64, Ordinal: math.MaxUint64})
		if err != nil {
			return err
		}
		if !indexed {
			return paged.ErrBase
		}
		h.Write(digest[:])
		return nil
	}
	for _, table := range []string{store.Jobs, store.Attempts, store.Extensions} {
		owner := store.Column(table, 0, "data").Owner
		if err := fold(paged.Column, owner, owner); err != nil {
			return [32]byte{}, err
		}
	}
	for _, space := range []paged.Space{paged.JobSpec, paged.Manifest, paged.Output,
		paged.Attempt, paged.Dependency, paged.SharedInput, paged.Checkpoint} {
		if err := fold(space, 0, math.MaxUint64); err != nil {
			return [32]byte{}, err
		}
	}
	if err := fold(paged.Maintenance, store.DetachingFamily.Owner, store.DetachingFamily.Owner); err != nil {
		return [32]byte{}, err
	}
	var digest [32]byte
	h.Sum(digest[:0])
	return digest, nil
}

func (p fileExpiry) check(base *paged.View) error {
	if err := requireRenewedFiles(base); err != nil {
		return err
	}
	digest, err := fileCustodyDigest(base)
	if err == nil && digest != p.Custody {
		return errFileCustodyMoved
	}
	return err
}

func (p fileExpiry) apply(t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	if c.Ordinal == uint64(len(p.Items)) {
		return true, nil
	}
	item := p.Items[c.Ordinal]
	c.Ordinal++
	sha := item.File.SHA256
	pending, err := pendingLegacyReplacement(t.Batch().View(), sha)
	if pending || err != nil {
		return false, err
	}
	var current store.File
	found, err := pagedRow(t.Batch().View(), store.Files, sha, &current)
	if err != nil || !found {
		return false, err
	}
	cutoff := min(p.Cutoff, time.Unix(0, f.Clock).Add(-DefaultFileRetention).UnixNano())
	if !current.Seen.Before(time.Unix(0, cutoff)) {
		return false, nil
	}
	generation, err := currentGeneration(t.Batch().View(), sha)
	if err != nil || generation != item.Generation {
		return false, err
	}
	return false, expireFile(t, item, f.Sequence+1, c.Ordinal)
}

func expireFile(t *store.PagedTx, item sweepItem, revision, ordinal uint64) error {
	b := t.Batch()
	sha := item.File.SHA256
	target := item.target(revision, ordinal)
	if err := replaceGeneration(b, sha, removedGeneration); err != nil {
		return err
	}
	if err := t.Delete(store.Files, sha); err != nil {
		return err
	}
	if err := putJSON(b, target.key(), item); err != nil {
		return err
	}
	if err := putJSON(b, fileKey(fileCleanup, sha), target); err != nil {
		return err
	}
	return putJSON(b, maintenanceKey(fileExpiryRevision, 0), revision)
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

type reclaimedFiles []SweepTarget

func (r reclaimedFiles) valid() bool {
	if len(r) == 0 || len(r) > pruneDecision {
		return false
	}
	for _, target := range r {
		if !target.Ref.Valid() || target.Generation == removedGeneration || target.Revision == 0 || target.Ordinal == 0 {
			return false
		}
	}
	return true
}

func (r reclaimedFiles) apply(t *store.PagedTx, c *paged.Cursor) (bool, error) {
	target := r[c.Ordinal]
	c.Ordinal++
	return c.Ordinal == uint64(len(r)), finishSweep(t, target)
}

func finishSweep(t *store.PagedTx, target SweepTarget) error {
	b := t.Batch()
	v := b.View()
	key := target.key()
	var item sweepItem
	err := readJSON(v, key, &item)
	if errors.Is(err, paged.ErrMissing) {
		return nil
	}
	if err != nil {
		return err
	}
	if item.target(target.Revision, target.Ordinal) != target {
		return command.ErrConflict
	}
	current, err := removalCurrent(v, target)
	if err != nil {
		return err
	}
	if current {
		if err := b.Delete(fileKey(fileCleanup, target.Ref.SHA256)); err != nil {
			return err
		}
	}
	return b.Delete(key)
}

func requireUnexpiredFile(v *paged.View, sha string) error {
	generation, err := currentGeneration(v, sha)
	if err != nil {
		return err
	}
	if generation == removedGeneration {
		return reupload("file")
	}
	return requireReconciledFile(v, sha)
}

func readFileCustody(v *paged.View) (map[string]bool, error) {
	held := map[string]bool{}
	hold := func(files contract.FileManifest) {
		for _, ref := range files {
			held[ref.SHA256] = true
		}
	}
	manifests := planManifests{}
	var after paged.Key
	for {
		next, data, err := store.NextLiveJob(v, after)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		after = next
		if data == (paged.Key{}) {
			continue
		}
		var row pagedJob
		if err := readJSON(v, data, &row); err != nil {
			return nil, err
		}
		j, err := expandJob(v, &row, true)
		if err != nil {
			return nil, err
		}
		if j.SpecRef != 0 {
			j.Spec.Files, err = manifests.files(v, j)
			if err != nil {
				return nil, err
			}
		}
		hold(stored(j.Spec))
		hold(j.Outputs)
		if j.Dependency != nil {
			hold(j.Dependency.Files)
		}
		if j.Checkpoint != nil {
			hold(j.Checkpoint.Files)
			held[j.Checkpoint.Marker.SHA256] = true
		}
		for _, child := range j.Children {
			piece, err := loadControl(v, child)
			if err != nil {
				return nil, err
			}
			if piece.State != contract.StateSucceeded {
				continue
			}
			switch {
			case piece.OutputRef != 0:
				piece.Outputs, err = readFileRange(v, paged.Key{Space: paged.Output, Owner: piece.OutputRef})
			case piece.SpecRef >= 1<<63:
				// A seed piece can still carry the outputs in its source job.
				piece, err = expandJobSource(v, piece, true, nil)
			}
			if err != nil {
				return nil, err
			}
			hold(piece.Outputs)
		}
	}
	after = paged.Key{}
	for {
		next, data, err := store.NextLiveAttempt(v, after)
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		after = next
		if data == (paged.Key{}) {
			continue
		}
		var grant store.PagedAttempt
		if err := readWorkerJSON(v, data, &grant); err != nil {
			return nil, err
		}
		if grant.KeptRef != 0 {
			if err := restoreAttempt(v, &grant, 1); err != nil {
				return nil, err
			}
		} else if grant.KeptFiles != 0 {
			grant.Kept, err = readFileRange(v, paged.Key{Space: paged.Attempt, Owner: grant.KeptFiles})
			if err != nil {
				return nil, err
			}
		}
		hold(grant.Kept)
	}
	err := planRows(v, store.Extensions, func(v *paged.View, n int64) error {
		var x store.RegisteredExtension
		if err := readJSON(v, store.Column(store.Extensions, n, "data"), &x); err != nil {
			return err
		}
		for _, ref := range extensionFiles(x.Extension) {
			held[ref.SHA256] = true
		}
		return nil
	})
	return held, err
}

func scanFileExpiry(v *paged.View, after paged.Key, cutoff time.Time, held map[string]bool) ([]sweepItem, paged.Key, error) {
	var items []sweepItem
	for range pruneBatch {
		row, more, err := store.NextRow(v, store.Files, after)
		if err != nil || !more {
			return items, paged.Key{}, err
		}
		after = store.AfterRow(store.Files, row)
		var item sweepItem
		if err := readJSON(v, store.Column(store.Files, row, "data"), &item.File); err != nil {
			return nil, paged.Key{}, err
		}
		if !item.File.Seen.Before(cutoff) || held[item.File.SHA256] {
			continue
		}
		item.Generation, err = currentGeneration(v, item.File.SHA256)
		if err != nil {
			return nil, paged.Key{}, err
		}
		items = append(items, item)
	}
	return items, after, nil
}
