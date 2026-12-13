package paged

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding"
	"encoding/binary"
	"errors"
	"hash"
	"io"
	"math"
)

// Binding names a private position. Command commits to the executor version,
// exact input (including its boundaries), and leader choices. Result fields
// are checked separately so preparation and replay can share a workspace.
type Binding struct {
	Base    Root
	Next    Position
	Command [32]byte
}

type Seal struct {
	Root    Root
	Effects [32]byte
	Steps   uint64
}

// Cursor is the executor's small continuation. Larger state belongs in
// private pages referenced by stable keys, never in a growing checkpoint.
type Cursor struct {
	Phase, Ordinal, Change uint64
	After                  Key
	Scan                   StringScan
}

type statements interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (b *Batch) sql() statements {
	if b.step != nil {
		return b.step
	}
	return b.store.db
}

func (v *View) sql() statements {
	if v.step != nil {
		return v.step
	}
	return v.store.db
}

type stepTx struct {
	*sql.Tx
	pages, operations int64
	effects           [32]byte
}

func (s *stepTx) charge(size int64) error {
	if s == nil {
		return nil
	}
	if size < 0 || size > s.pages*PageSize {
		return ErrBusy
	}
	s.pages -= (size + PageSize - 1) / PageSize
	return nil
}

func (s *stepTx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	s.operations--
	if s.operations < 0 {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		ctx = cancelled
	}
	return s.Tx.QueryRowContext(ctx, query, args...)
}

func (s *stepTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	s.operations--
	if s.operations < 0 {
		return nil, ErrBusy
	}
	return s.Tx.ExecContext(ctx, query, args...)
}

// Chain typed logical edits in statement order. Links contribute the
// referenced content digest, never a member-local object number.
func (s *stepTx) effect(b *Batch, key Key, remove bool) error {
	r, err := b.View().Seek(key)
	if err != nil || r.Key != key {
		return errors.Join(ErrCorrupt, err)
	}
	raw, _ := binary.Append(nil, binary.BigEndian, struct {
		Previous [32]byte
		Delete   bool
		Record   Record
	}{s.effects, remove, r})
	s.effects = sha256.Sum256(raw)
	return nil
}

const (
	copyIndex = iota
	execute
	measureRoot
	sealed
)

// SHA-256's portable binary state includes the incomplete final block.
type digestState [108]byte

func (d *digestState) resume() (hash.Hash, error) {
	h := sha256.New()
	if *d != (digestState{}) {
		if err := h.(encoding.BinaryUnmarshaler).UnmarshalBinary(d[:]); err != nil {
			return nil, ErrCorrupt
		}
	}
	return h, nil
}

func (d *digestState) save(h hash.Hash) error {
	raw, err := h.(encoding.BinaryMarshaler).MarshalBinary()
	if err != nil || len(raw) != len(d) {
		return ErrCorrupt
	}
	copy(d[:], raw)
	return nil
}

type checkpoint struct {
	Binding            Binding
	Generation, BaseID int64
	Phase              uint8
	Cursor             Cursor
	After              Key
	Remaining          int64
	Hash               digestState
	Seal               Seal
}

func (c checkpoint) encode() []byte {
	raw, _ := binary.Append(nil, binary.BigEndian, c)
	sum := sha256.Sum256(raw)
	return append(raw, sum[:]...)
}

func readCheckpoint(tx *sql.Tx, b Binding) (checkpoint, error) {
	var c checkpoint
	var raw []byte
	if err := tx.QueryRow("SELECT state FROM private_work WHERE command=?", b.Command[:]).Scan(&raw); err != nil {
		return c, err
	}
	if _, err := binary.Decode(raw, binary.BigEndian, &c); err != nil || c.Binding != b || !bytes.Equal(raw, c.encode()) {
		return checkpoint{}, ErrCorrupt
	}
	return c, nil
}

// Only test-constructed executors create private_work. Existing standalone
// projections and snapshots need no schema upgrade.
func (s *Store) startStep(tx *sql.Tx, b Binding) (checkpoint, error) {
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS private_work(
		command BLOB PRIMARY KEY, gen INTEGER UNIQUE, base INTEGER NOT NULL, state BLOB NOT NULL)`); err != nil {
		return checkpoint{}, err
	}
	c, err := readCheckpoint(tx, b)
	if !errors.Is(err, sql.ErrNoRows) {
		return c, err
	}
	c.Binding = b
	c.BaseID = s.head.id
	c.Seal.Root = Root{Cluster: b.Base.Cluster, Version: b.Base.Version, Position: b.Next}
	c.Remaining = s.limits.SnapshotBytes - int64(len(magic)+binary.Size(c.Seal.Root)+sha256.Size)
	err = tx.QueryRow("INSERT INTO generations DEFAULT VALUES RETURNING id").Scan(&c.Generation)
	return c, err
}

// Step persists exactly one continuation with all its edits. A nonzero
// expected count is a hard replay deadline. Neither a completed step nor
// a sealed result changes the root visible to readers.
func (s *Store) Step(ctx context.Context, b Binding, expected uint64, run func(*Batch, *Cursor) (bool, error)) (Seal, bool, error) {
	if !s.writer.TryLock() {
		return Seal{}, false, ErrBusy
	}
	defer s.writer.Unlock()
	p := preparation
	if expected != 0 {
		p = apply
	}
	if !s.reserve(p, poolSize, false) {
		return Seal{}, false, ErrBusy
	}
	defer s.release(p, poolSize)
	if b.Base != s.Current() || b.Base.Index == math.MaxUint64 || b.Next.Index != b.Base.Index+1 ||
		b.Base.Sequence >= math.MaxInt64 || b.Next.Sequence != b.Base.Sequence+1 || b.Next.Term == 0 || b.Next.Term < b.Base.Term {
		return Seal{}, false, ErrBase
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Seal{}, false, err
	}
	defer tx.Rollback()
	c, err := s.startStep(tx, b)
	if err != nil {
		return Seal{}, false, err
	}
	if c.BaseID != s.head.id {
		return Seal{}, false, ErrBase
	}
	if c.Phase == sealed {
		if expected != 0 && c.Seal.Steps != expected {
			return Seal{}, false, ErrCorrupt
		}
		return c.Seal, true, nil
	}
	if expected != 0 && c.Seal.Steps >= expected {
		return Seal{}, false, ErrCorrupt
	}
	work := &stepTx{Tx: tx, pages: 64, operations: 512, effects: c.Seal.Effects}
	switch c.Phase {
	case copyIndex:
		err = c.clone(tx)
	case execute:
		batch := &Batch{store: s, ctx: ctx, id: c.Generation, step: work}
		before := c.Cursor
		var done bool
		done, err = run(batch, &c.Cursor)
		if err == nil {
			err = batch.err
		}
		if done {
			c.Cursor = Cursor{}
			c.Phase = measureRoot
		} else if err == nil && before == c.Cursor {
			err = ErrCorrupt
		}
		c.Seal.Effects = work.effects
	case measureRoot:
		err = c.measure(ctx, work)
	default:
		err = ErrCorrupt
	}
	if err != nil {
		return Seal{}, false, err
	}
	c.Seal.Steps++
	done := c.Phase == sealed
	if expected != 0 && (c.Seal.Steps == expected) != done {
		return Seal{}, false, ErrCorrupt
	}
	if c.Seal.Root.Bytes > s.limits.PinnedBytes || c.Remaining < 0 || work.operations < 0 {
		return Seal{}, false, ErrBusy
	}
	_, err = tx.Exec(`INSERT INTO private_work VALUES(?,?,?,?)
		ON CONFLICT(command) DO UPDATE SET state=excluded.state`, b.Command[:], c.Generation, c.BaseID, c.encode())
	if err != nil {
		return Seal{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Seal{}, false, err
	}
	return c.Seal, done, nil
}

func (c *checkpoint) clone(tx *sql.Tx) error {
	res, err := tx.Exec(`INSERT INTO facts SELECT ?,k,attr,object FROM facts
		WHERE gen=? AND k>? ORDER BY k LIMIT ?`, c.Generation, c.BaseID, c.After.bytes(), batchSize)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n < batchSize {
		c.After = Key{}
		c.Phase = execute
		return nil
	}
	var key []byte
	if err := tx.QueryRow("SELECT k FROM facts WHERE gen=? ORDER BY k DESC LIMIT 1", c.Generation).Scan(&key); err != nil {
		return err
	}
	_, err = binary.Decode(key, binary.BigEndian, &c.After)
	return err
}

// Match Store.measure's canonical order and snapshot accounting. Rehash
// each newly written value once from its durable pages before sealing.
func (c *checkpoint) measure(ctx context.Context, work *stepTx) error {
	h, err := c.Hash.resume()
	if err != nil {
		return err
	}
	root := &c.Seal.Root
	for range batchSize {
		r, id, err := nextRecord(ctx, work, c.Generation, c.After)
		if err == io.EOF {
			root.Digest = [32]byte(h.Sum(nil))
			c.Phase = sealed
			return nil
		}
		if err != nil {
			return err
		}
		first, err := firstKey(ctx, work, c.Generation, id)
		if err != nil {
			return err
		}
		if first == r.Key {
			// Physical object IDs can be recycled during collection. Only
			// a reference in the pinned base proves this value predates us.
			var inherited bool
			if err := work.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM facts WHERE gen=? AND object=?)", c.BaseID, id).Scan(&inherited); err != nil {
				return err
			}
			if !inherited {
				if work.pages == 0 {
					break
				}
				v := View{ctx: ctx, gen: generation{id: c.Generation}, step: work}
				if err := v.copyValue(r.Key, io.Discard, &c.Cursor.Scan); err != nil {
					return err
				}
				if c.Cursor.Scan.Offset != 0 {
					break
				}
			}
			if r.Size > c.Remaining {
				return ErrBusy
			}
			c.Remaining -= r.Size
		}
		c.Remaining -= int64(binary.Size(snapshotRecord{}))
		if r.Size > math.MaxInt64-root.Bytes {
			return ErrCorrupt
		}
		root.Bytes += r.Size
		root.Count++
		binary.Write(h, binary.BigEndian, r)
		c.After = r.Key
	}
	return c.Hash.save(h)
}

// Publish compares the independent commitment with the durable seal and
// switches the entire generation in one transaction. The caller supplies
// an ordered decision, never the result of a partial step.
func (s *Store) Publish(ctx context.Context, b Binding, want Seal) error {
	if !s.writer.TryLock() {
		return ErrBusy
	}
	defer s.writer.Unlock()
	if b.Base != s.Current() {
		return ErrBase
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	c, err := readCheckpoint(tx, b)
	if err != nil {
		return err
	}
	if c.Phase != sealed || c.Seal != want || c.BaseID != s.head.id {
		return ErrCorrupt
	}
	raw, _ := binary.Append(nil, binary.BigEndian, want.Root)
	base, _ := binary.Append(nil, binary.BigEndian, b.Base)
	res, err := tx.Exec("UPDATE active SET gen=?,root=? WHERE singleton=1 AND gen=? AND root=?", c.Generation, raw, c.BaseID, base)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return errors.Join(ErrBase, err)
	}
	// The committed position also resolves any conflicting reservations
	// against this exact base. Collect can now reclaim their private pages.
	if _, err := tx.Exec("DELETE FROM private_work WHERE base=?", c.BaseID); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.publish(generation{id: c.Generation, Root: want.Root})
	return nil
}
