package paged

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"

	"mycelium/v7/localfs"
)

// catchUpCompact refreshes an isolated shadow built by RestoreWriter.
// The source goes through its pin and bulk pool, with a separate writer on
// the destination. Only changed leaves and their replacement values cross.
func (s *Store) catchUpCompact(ctx context.Context, shadow *Store, seal Root) error {
	if shadow == s || !shadow.trimFree || !s.Current().FollowsWriterSeal(seal) {
		return ErrBase
	}
	return s.backupPin(ctx, func(source *View) error {
		base := shadow.Current()
		head := source.Root()
		if !base.FollowsWriterSeal(seal) || head.Index < base.Index {
			return ErrBase
		}
		if base.Index == head.Index {
			if head != base {
				return ErrBase
			}
			return nil
		}
		return shadow.backupPin(source.ctx, func(target *View) error {
			if target.Root() != base {
				return ErrBase
			}
			return shadow.applyCompactTail(target, source)
		})
	})
}

func (s *Store) applyCompactTail(target, source *View) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	if target.Root() != s.Current() {
		return ErrBase
	}
	ctx := target.ctx
	changes, err := compareIndexes(target, source)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	c := checkpoint{BaseID: target.gen.id}
	if err := tx.QueryRowContext(ctx, "INSERT INTO generations(id) SELECT min(0,coalesce(min(id),0))-1 FROM generations RETURNING id").Scan(&c.Generation); err != nil {
		return err
	}
	if err := c.cloneDirectory(tx); err != nil {
		return err
	}
	b := &Batch{store: s, id: c.Generation, ctx: ctx, seed: tx, remaining: math.MaxInt64, compact: true}
	b.seedIndex = &stepTx{Tx: tx, shared: &s.pages, operations: math.MaxInt64, radix: &radixBatch{gen: c.Generation}}
	if err := changes.each(ctx, func(old, next Record) error {
		if next == (Record{}) {
			return b.Delete(old.Key)
		}
		// A changed reference may still point to a value already held by
		// the shadow. Put interns the bytes before binding the new key.
		return b.Put(next.Key, next.Attribute, next.Size, source.Reader(next.Key))
	}); err != nil {
		return err
	}
	if err := b.seedIndex.flushRadix(ctx); err != nil {
		return err
	}
	var payload int64
	if err := tx.QueryRowContext(ctx, "SELECT payload FROM indexed WHERE gen=?", c.Generation).Scan(&payload); err != nil {
		return err
	}
	head := source.Root()
	c.Seal.Root = head
	c.Remaining = s.limits.SnapshotBytes - int64(len(magic)+binary.Size(head)+sha256.Size) - payload
	if payload < 0 || c.Remaining < 0 || head.Bytes > s.limits.PinnedBytes {
		return ErrBase
	}
	if err := c.hashIndex(ctx, newStep(tx, &s.pages)); err != nil {
		return err
	}
	if c.Seal.Root != head {
		return ErrCorrupt
	}
	raw, _ := binary.Append(nil, binary.BigEndian, head)
	if _, err := tx.ExecContext(ctx, "UPDATE active SET gen=?,root=? WHERE singleton=1", c.Generation, raw); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.publish(generation{id: c.Generation, Root: head}, b.wrote)
	return nil
}

// A paired walk skips equal, aligned Merkle subtrees regardless of their
// SQLite page IDs. Differently split ranges descend until rows can be
// compared. Cursors hold only an index path and one leaf apiece.
type indexDiff struct {
	old, next indexCursor
}

type indexCursor struct {
	dir  directory
	refs []pageRef
	leaf []byte
}

func compareIndexes(old, next *View) (indexDiff, error) {
	d := indexDiff{
		old:  indexCursor{dir: directory{old.ctx, old.sql(), old.gen.id, primary}},
		next: indexCursor{dir: directory{next.ctx, next.sql(), next.gen.id, primary}},
	}
	for _, cur := range []*indexCursor{&d.old, &d.next} {
		ref, err := cur.dir.root()
		if err != nil {
			return indexDiff{}, err
		}
		if ref.ID != 0 {
			cur.refs = append(cur.refs, ref)
		}
	}
	return d, nil
}

func (c *indexCursor) ref() pageRef {
	if len(c.leaf) == 0 && len(c.refs) != 0 {
		return c.refs[len(c.refs)-1]
	}
	return pageRef{}
}

func (c *indexCursor) pop() {
	c.refs = c.refs[:len(c.refs)-1]
}

func (c *indexCursor) descend(ref pageRef) error {
	node, err := c.dir.readPage(ref)
	if err != nil {
		return err
	}
	c.pop()
	if ref.Branch {
		for i := len(node.children) - 1; i >= 0; i-- {
			c.refs = append(c.refs, node.children[i])
		}
	} else {
		if len(node.data) == 0 || len(node.data)%primary.width() != 0 {
			return ErrCorrupt
		}
		c.leaf = node.data
	}
	return nil
}

func (d *indexDiff) each(ctx context.Context, edit func(Record, Record) error) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		a, b := d.old.ref(), d.next.ref()
		if a.ID != 0 && b.ID != 0 {
			if a.Low == b.Low && a.High == b.High && a.Count == b.Count && a.Bytes == b.Bytes && a.Hash == b.Hash {
				d.old.pop()
				d.next.pop()
				continue
			}
			// Descend the earlier range, or the encompassing one when
			// starts match, to find the next shared subtree boundary.
			if order := bytes.Compare(a.Low[:], b.Low[:]); order < 0 || order == 0 && bytes.Compare(a.High[:], b.High[:]) >= 0 {
				if err := d.old.descend(a); err != nil {
					return err
				}
			} else if err := d.next.descend(b); err != nil {
				return err
			}
			continue
		}
		if a.ID != 0 && (len(d.next.leaf) == 0 || bytes.Compare(a.Low[:keyWidth], d.next.leaf[:keyWidth]) <= 0) {
			if err := d.old.descend(a); err != nil {
				return err
			}
			continue
		}
		if b.ID != 0 && (len(d.old.leaf) == 0 || bytes.Compare(b.Low[:keyWidth], d.old.leaf[:keyWidth]) <= 0) {
			if err := d.next.descend(b); err != nil {
				return err
			}
			continue
		}

		var order int
		switch {
		case len(d.old.leaf) == 0 && len(d.next.leaf) == 0:
			return nil
		case len(d.old.leaf) == 0:
			order = 1
		case len(d.next.leaf) == 0:
			order = -1
		default:
			order = bytes.Compare(d.old.leaf[:keyWidth], d.next.leaf[:keyWidth])
		}
		var old, next Record
		var err error
		if order <= 0 {
			old, _, err = decodeIndexRecord(d.old.leaf[:primary.width()])
			if err != nil {
				return err
			}
			d.old.leaf = d.old.leaf[primary.width():]
		}
		if order >= 0 {
			next, _, err = decodeIndexRecord(d.next.leaf[:primary.width()])
			if err != nil {
				return err
			}
			d.next.leaf = d.next.leaf[primary.width():]
		}
		if old != next {
			if err := edit(old, next); err != nil {
				return err
			}
		}
	}
}

// SwapCompact catches up the prebuilt image and atomically exchanges the
// two closed projections. A running writer, stale lineage or expired
// catch-up context leaves the authoritative path in place.
func SwapCompact(ctx context.Context, active, prepared string, limits Limits, seal Root) (Root, error) {
	var root Root
	if err := ctx.Err(); err != nil {
		return root, err
	}
	s, err := OpenWriter(active, limits, seal)
	if err != nil {
		return root, err
	}
	defer s.Close()
	shadow, err := OpenWriter(prepared, limits, seal)
	if err != nil {
		return root, err
	}
	defer shadow.Close()
	if err := s.catchUpCompact(ctx, shadow, seal); err != nil {
		return root, err
	}
	root = s.Current()
	if shadow.Current() != root {
		return root, ErrBase
	}
	if err := errors.Join(s.CheckCustody(), shadow.CheckCustody(), ctx.Err()); err != nil {
		return root, err
	}
	defer s.lock.Close()
	defer shadow.lock.Close()
	if err := errors.Join(s.close(true), shadow.close(true)); err != nil {
		return root, err
	}
	if err := errors.Join(s.CheckCustody(), shadow.CheckCustody()); err != nil {
		return root, err
	}
	old, err := os.Stat(filepath.Join(active, "projection.db"))
	if err != nil {
		return root, err
	}
	next, err := os.Stat(filepath.Join(prepared, "projection.db"))
	if err != nil {
		return root, err
	}
	if next.Size() >= old.Size() {
		return root, errors.New("prepared projection does not reduce the database size")
	}
	if err := ctx.Err(); err != nil {
		return root, err
	}
	return root, localfs.ExchangeDurable(active, prepared)
}
