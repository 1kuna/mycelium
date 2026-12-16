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
	Pair                   [2]ValueScan
	Build                  assembly
	Frame                  frameCursor
	Program                [1024]byte
}

// SaveProgram accepts fixed-width state only. Slices, strings, pointers and
// even a nested variable-width field have no binary size. Large collections
// are addressed by keys in the private generation.
func (c *Cursor) SaveProgram(state any) error {
	size := binary.Size(state)
	if size < 0 || size > len(c.Program) {
		return ErrBase
	}
	_, err := binary.Encode(c.Program[:], binary.BigEndian, state)
	return err
}

func (c *Cursor) LoadProgram(state any) error {
	_, err := binary.Decode(c.Program[:], binary.BigEndian, state)
	return err
}

type statements interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}

func (b *Batch) sql() statements {
	if b.seedIndex != nil {
		return b.seedIndex
	}
	if b.seed != nil {
		return b.seed
	}
	if b.step != nil {
		return b.step
	}
	return b.store.db
}

func (v *View) sql() statements {
	if v.seed != nil {
		return v.seed.sql()
	}
	if v.step != nil {
		return v.step
	}
	return readDB{v.readPool(), &v.store.pages}
}

func (v *View) readPool() *sql.DB {
	if v.reader != nil {
		return v.reader
	}
	return v.store.db
}

const StepPages = 64

type stepTx struct {
	frozenPages int64 // pages below the active collector boundary are immutable
	radix       *radixBatch
	cache       *leafCache
	shared      *pageCache
	readOnly    bool // reads only committed pages, so it may fill shared
	*sql.Tx
	pages, reads, writes, operations int64
	effects                          [32]byte
}

// Reserve the entire transfer before fetching its first byte. All views
// and writers inside Step share this meter, including repeated accesses.
func (s *stepTx) charge(size int64, writing bool) error {
	if s == nil {
		return nil
	}
	if size < 0 || size > s.pages*PageSize {
		return busy("step pages exhausted")
	}
	pages := (size + PageSize - 1) / PageSize
	s.pages -= pages
	if writing {
		s.writes += pages
	} else {
		s.reads += pages
	}
	return nil
}

// RemainingPages is shared by all reads and writes of this logical step.
func (b *Batch) RemainingPages() int { return int(b.step.pages) }

// RebuildInput reconstructs an ephemeral input from the private generation
// after restart. It uses a separate read meter on the same SQL snapshot so
// recovery leaves the continuation's write budget and step count unchanged.
func (b *Batch) RebuildInput(fn func(*View) error) error {
	v := b.View()
	work := newStep(b.step.Tx, &b.store.pages)
	work.cache, work.radix = b.step.cache, b.step.radix
	work.operations = b.step.operations
	v.step = work
	defer b.store.recordStep(work)
	if err := fn(v); err != nil {
		return err
	}
	if work.operations < 0 {
		return busy("rebuild input operations exhausted")
	}
	return nil
}

// ReserveInput accounts for a transfer from the verified command's
// private scratch store. Call before fetching the payload, on the same
// view as the resulting writes.
func (v *View) ReserveInput(size int64) error {
	return v.step.charge(size, false)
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
		return nil, busy("step operations exhausted")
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
	Hash               frontier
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
func (s *Store) startStep(tx *sql.Tx, b Binding, indexed bool) (checkpoint, error) {
	if _, err := tx.Exec(`CREATE TABLE IF NOT EXISTS private_work(
		command BLOB PRIMARY KEY, gen INTEGER UNIQUE, base INTEGER NOT NULL, state BLOB NOT NULL, building INTEGER NOT NULL);
 CREATE TRIGGER IF NOT EXISTS resolve_covered AFTER UPDATE OF gen ON active
 BEGIN DELETE FROM private_work WHERE base=old.gen; END`); err != nil {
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
	query := newGeneration
	if indexed {
		query = "INSERT INTO generations(id) SELECT min(0,coalesce(min(id),0))-1 FROM generations RETURNING id"
	}
	err = tx.QueryRow(query).Scan(&c.Generation)
	return c, err
}

func newStep(tx *sql.Tx, shared *pageCache) *stepTx {
	return &stepTx{Tx: tx, shared: shared, pages: StepPages, operations: 512}
}

func (s *Store) recordStep(work *stepTx) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if work.reads+work.writes > s.stats.StepReads+s.stats.StepWrites {
		s.stats.StepReads, s.stats.StepWrites = work.reads, work.writes
	}
}

// InputStep materializes a bounded input of a command against its exact
// base. Like the command spool, these inputs are reconstructed on restart.
// A read-only step uses a control connection and the writer's page and
// statement limits.
func (s *Store) InputStep(ctx context.Context, base Root, fn func(*View) error) error {
	return s.ReadDecision(ctx, func(v *View) error {
		if v.Root() != base {
			return ErrBase
		}
		return v.ReadStep(fn)
	})
}

// ReadStep applies the executor's read budget to one reduction step.
// Copy the handle so the enclosing pin survives the read transaction
// and concurrent publications cannot change its generation.
func (pin *View) ReadStep(fn func(*View) error) error {
	if pin.memo == nil {
		pin.memo = make(map[Key]any)
	}
	v := *pin
	if v.step != nil || v.seed != nil {
		return ErrBase
	}
	tx, err := v.readPool().BeginTx(v.ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	v.step = newStep(tx, &v.store.pages)
	v.step.readOnly = true
	v.step.cache = v.cache
	defer v.store.recordStep(v.step)
	if err := fn(&v); err != nil {
		return err
	}
	if v.step.operations < 0 {
		return busy("read step operations exhausted")
	}
	return nil
}

// Step persists exactly one continuation with all its edits. A nonzero
// expected count is a hard replay deadline. Neither a completed step nor
// a sealed result changes the root visible to readers.
func (s *Store) Step(ctx context.Context, b Binding, expected uint64, run func(*Batch, *Cursor) (bool, error)) (Seal, bool, error) {
	return s.step(ctx, b, expected, run, false, 1)
}

// StepIndexed uses the packed directory prepared before opening service.
func (s *Store) StepIndexed(ctx context.Context, b Binding, expected uint64, run func(*Batch, *Cursor) (bool, error)) (Seal, bool, error) {
	return s.step(ctx, b, expected, run, true, 1)
}

// AdvanceIndexed shares a durable checkpoint across a bounded group of
// logical steps. Crash recovery repeats only the uncommitted group. Each
// step still has its own page and statement budget and replay ordinal.
func (s *Store) AdvanceIndexed(ctx context.Context, b Binding, expected uint64, run func(*Batch, *Cursor) (bool, error)) (Seal, bool, error) {
	return s.step(ctx, b, expected, run, true, 32)
}

func (s *Store) step(ctx context.Context, b Binding, expected uint64, run func(*Batch, *Cursor) (bool, error), indexed bool, limit int) (_ Seal, _ bool, err error) {
	if !s.writer.TryLock() {
		return Seal{}, false, busy("writer busy")
	}
	defer s.writer.Unlock()
	if err := s.awaitWAL(ctx); err != nil {
		return Seal{}, false, err
	}
	if err := s.synchronous(false); err != nil {
		return Seal{}, false, err
	}
	defer func() { err = errors.Join(err, s.synchronous(true)) }()
	stop := ctx
	ctx = uninterrupted(ctx)
	p := preparation
	if expected != 0 {
		p = apply
	}
	if !s.reserve(p, poolSize, false) {
		return Seal{}, false, busy("step pool full")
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
	c, err := s.startStep(tx, b, indexed)
	if err != nil {
		return Seal{}, false, err
	}
	if c.BaseID != s.head.id || indexed != (c.Generation < 0) {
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
	var cache *leafCache
	if indexed {
		if s.workIndex.command != b.Command || s.workIndex.gen != c.Generation || s.workIndex.steps != c.Seal.Steps {
			s.workIndex.pages = new(leafCache)
		}
		cache = s.workIndex.pages
		s.workIndex.pages = nil // failed steps discard all speculative replacements
	}
	fresh := c.Seal.Steps == 0
	var done bool
	var pages, wrote int64
	radix := radixBatch{gen: c.Generation}
	for i := 0; i < limit; i++ {
		if err := stop.Err(); err != nil {
			return Seal{}, false, err
		}
		work := newStep(tx, &s.pages)
		work.frozenPages = s.reclaim.pageLimit
		if indexed {
			// A packed edit can replace the primary leaf and both ownership
			// leaves, including splits. Each walk has at most two nodes per
			// key byte. Allow three walks plus path copies per logical page.
			work.operations = 1024 * StepPages
			work.cache = cache
		}
		work.effects = c.Seal.Effects

		switch c.Phase {
		case copyIndex:
			if indexed {
				err = c.cloneDirectory(tx)
			} else {
				err = c.clone(ctx, tx)
			}
		case execute:
			if indexed {
				work.radix = &radix
			}
			batch := &Batch{store: s, ctx: ctx, id: c.Generation, step: work}
			before := c.Cursor
			var done bool
			done, err = run(batch, &c.Cursor)
			if err == nil {
				err = batch.err
			}
			wrote += batch.wrote
			if done {
				if c.Cursor.Build.Object != 0 {
					return Seal{}, false, ErrCorrupt
				}
				c.Cursor = Cursor{}
				c.Phase = measureRoot
				if indexed {
					c.Phase = verifyChanges
				}
			} else if err == nil && before == c.Cursor {
				err = ErrCorrupt
			}

			c.Seal.Effects = work.effects
		case verifyChanges:
			err = c.verifyEdits(ctx, work)
		case measureRoot:
			if indexed {
				err = c.hashIndex(ctx, work)
			} else {
				err = c.measure(ctx, work)
			}
		default:
			err = ErrCorrupt
		}
		if err != nil {
			return Seal{}, false, err
		}
		s.recordStep(work)
		c.Seal.Steps++
		done = c.Phase == sealed
		if expected != 0 && (c.Seal.Steps == expected) != done {
			return Seal{}, false, ErrCorrupt
		}
		if c.Seal.Root.Bytes > s.limits.PinnedBytes || c.Remaining < 0 || work.operations < 0 {
			return Seal{}, false, ErrBusy
		}

		pages += work.reads + work.writes
		stop := done || i+1 == limit || pages >= StepPages
		if stop || c.Phase != execute {
			if err := work.flushRadix(ctx); err != nil {
				return Seal{}, false, err
			}
		}
		if stop {
			break
		}
	}
	_, err = tx.Exec(`INSERT INTO private_work VALUES(?,?,?,?,?)
		ON CONFLICT(command) DO UPDATE SET state=excluded.state,building=excluded.building`, b.Command[:], c.Generation, c.BaseID, c.encode(), c.Cursor.Build.Object)
	if err != nil {
		return Seal{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Seal{}, false, err
	}
	if indexed && !done {
		s.workIndex.command, s.workIndex.gen, s.workIndex.steps, s.workIndex.pages = b.Command, c.Generation, c.Seal.Steps, cache
	}
	s.mu.Lock()
	if _, known := s.staged[c.Generation]; known || fresh {
		s.staged[c.Generation] += wrote
	}
	s.mu.Unlock()
	return c.Seal, done, nil
}

func (c *checkpoint) clone(ctx context.Context, tx *sql.Tx) error {
	if c.BaseID < 0 {
		done, err := unpack(ctx, tx, c.BaseID, c.Generation, &c.After)
		if done {
			c.After = Key{}
			c.Phase = execute
		}
		return err
	}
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
	root := &c.Seal.Root
	for range batchSize {
		r, id, err := nextRecord(ctx, work, c.Generation, c.After)
		if err == io.EOF {
			root.Digest = c.Hash.sum()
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
			if c.BaseID < 0 {
				_, err := firstKey(ctx, work, c.BaseID, id)
				if err != nil && err != io.EOF {
					return err
				}
				inherited = err == nil
			} else if err := work.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM facts WHERE gen=? AND object=?)", c.BaseID, id).Scan(&inherited); err != nil {
				return err
			}
			if !inherited {
				if work.pages == 0 {
					break
				}
				v := View{ctx: ctx, gen: generation{id: c.Generation}, step: work}
				if err := v.copyValue(r.Key, io.Discard, &c.Cursor.Scan.ValueScan); err != nil {
					return err
				}
				if c.Cursor.Scan.Offset != 0 {
					break
				}
			}
			if r.Size > c.Remaining {
				return busy("snapshot space exhausted")
			}
			c.Remaining -= r.Size
		}
		c.Remaining -= int64(binary.Size(snapshotRecord{}))
		if r.Size > math.MaxInt64-root.Bytes {
			return ErrCorrupt
		}
		root.Bytes += r.Size
		root.Count++
		c.Hash.record(r)
		c.After = r.Key
	}
	return nil
}

// Publish compares the independent commitment with the durable seal and
// switches the entire generation in one transaction. The caller supplies
// an ordered decision, never the result of a partial step.
func (s *Store) Publish(ctx context.Context, b Binding, want Seal) error {
	return s.PublishWithChanges(ctx, b, want, nil, nil)
}

// PublishWithChanges lets the owner prepare an in-memory projection from
// the sealed generation before making it current. Install the prepared
// projection only after PublishWithChanges succeeds.
func (s *Store) PublishWithChanges(ctx context.Context, b Binding, want Seal, match func(Key) bool, prepare func(*View, []Key) error) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	if err := s.awaitWAL(ctx); err != nil {
		return err
	}
	ctx = uninterrupted(ctx)
	if b.Base != s.Current() {
		return ErrBase
	}
	if err := s.synchronous(true); err != nil {
		return err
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
	if prepare != nil {
		rows, err := tx.QueryContext(ctx, "SELECT k FROM changed_keys WHERE gen=? ORDER BY k", c.Generation)
		if err != nil {
			return err
		}
		var keys []Key
		for rows.Next() {
			var raw sql.RawBytes
			var key Key
			if err := rows.Scan(&raw); err != nil {
				rows.Close()
				return err
			}
			if _, err := binary.Decode(raw, binary.BigEndian, &key); err != nil {
				rows.Close()
				return err
			}
			if match == nil || match(key) {
				keys = append(keys, key)
			}
		}
		if err := rows.Err(); err != nil {
			return err
		}
		meter, _ := ctx.Value(readMeterKey{}).(*ReadMeter)
		view := &View{store: s, reader: s.decisionReads, cache: new(leafCache), meter: meter, ctx: ctx, gen: generation{id: c.Generation, Root: want.Root}}
		if err := prepare(view, keys); err != nil {
			return err
		}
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
	if err := s.durableCommit(tx); err != nil {
		return err
	}
	// Steps taken before this process opened were not counted. Such a
	// generation added at most its whole root.
	s.mu.Lock()
	added, known := s.staged[c.Generation]
	s.mu.Unlock()
	if !known {
		added = want.Root.Bytes
	}
	s.publish(generation{id: c.Generation, Root: want.Root}, added)
	return nil
}

// A part names a slice of the verified input or a complete immutable value.
// The input binding and offset survive a restart, never the literal itself.
// No SQLite object number escapes the local checkpoint. A partial object
// has no fact, so readers cannot mistake a prefix for the finished value.
type Part struct {
	Key    Key
	Text   string
	source *io.SectionReader
}

// Import verifies the selected input again before making the completed
// value available. Both the spool read and the page write spend budget.
func (b *Batch) Import(c *Cursor, key Key, src *io.SectionReader, digest [32]byte) (bool, error) {
	done, err := b.Compose(c, key, Part{source: src})
	if err != nil || !done {
		return false, err
	}
	r, err := b.View().Seek(key)
	if err != nil {
		return false, err
	}
	if r.Key != key || r.Digest != digest {
		return false, ErrCorrupt
	}
	return true, nil
}

type assembly struct {
	Key          Key
	Object, Size int64
	Part         uint16
	Offset       int64
	Input        ValueScan
	Hash         digestState
}

// Compose builds a derived value over as many transactions as necessary.
// A checkpoint protects the unfinished object from collection. Only the
// final bind contributes to the logical effects digest.
func (b *Batch) Compose(c *Cursor, key Key, parts ...Part) (bool, error) {
	if b.step == nil || key.Space == Work || !valid(key, 0) || len(parts) > 16 {
		return false, ErrBase
	}
	a := &c.Build
	if a.Object == 0 {
		if err := b.sql().QueryRowContext(b.ctx, "INSERT INTO objects(size) VALUES(0) RETURNING id").Scan(&a.Object); err != nil {
			return false, err
		}
		a.Key = key
	}
	if a.Key != key || int(a.Part) >= len(parts) {
		return false, ErrCorrupt
	}
	h, err := a.Hash.resume()
	if err != nil {
		return false, err
	}
	var buf bytes.Buffer
	if a.Size%PageSize != 0 {
		var tail []byte
		if err := b.step.charge(PageSize, false); err != nil {
			return false, err
		}
		if err := b.sql().QueryRowContext(b.ctx, "SELECT data FROM pages WHERE object=? AND n=?", a.Object, a.Size/PageSize).Scan(&tail); err != nil {
			return false, err
		}
		if int64(len(tail)) != a.Size%PageSize {
			return false, ErrCorrupt
		}
		buf.Write(tail)
	}
	start := buf.Len()
	for int(a.Part) < len(parts) {
		p := parts[a.Part]
		// Reserve space for the output, including a partially filled
		// tail. A source page may straddle two output pages.
		used := int64((buf.Len() + PageSize - 1) / PageSize)
		available := b.step.pages - used
		if p.source != nil {
			n := min(p.source.Size()-a.Offset, min(8, available/2)*PageSize)
			if n <= 0 {
				return false, busy("step pages exhausted")
			}
			if err := b.View().ReserveInput(n); err != nil {
				return false, err
			}
			if _, err := io.CopyN(&buf, io.NewSectionReader(p.source, a.Offset, n), n); err != nil {
				return false, err
			}
			a.Offset += n
			if a.Offset < p.source.Size() {
				break
			}
			a.Offset = 0
		} else if p.Key == (Key{}) {
			if a.Offset < 0 || a.Offset > int64(len(p.Text)) {
				return false, ErrCorrupt
			}
			n := min(int64(len(p.Text))-a.Offset, min(8, available)*PageSize)
			if n <= 0 && a.Offset < int64(len(p.Text)) {
				break
			}
			buf.WriteString(p.Text[a.Offset : a.Offset+n])
			a.Offset += n
			if a.Offset < int64(len(p.Text)) {
				break
			}
			a.Offset = 0
		} else {
			if available < 2 {
				break
			}
			pages := min(8, available/2)
			if err := b.View().copyPages(p.Key, &buf, &a.Input, pages); err != nil {
				return false, err
			}
			if a.Input.Offset != 0 {
				break
			}
		}
		a.Part++
		if buf.Len() >= 8*PageSize {
			break
		}
	}
	h.Write(buf.Bytes()[start:])
	if err := b.step.charge(int64(buf.Len()), true); err != nil {
		return false, err
	}
	page := a.Size / PageSize
	a.Size += int64(buf.Len() - start)
	// The object grew by this much, however its last page was rewritten.
	b.wrote += int64(buf.Len() - start)
	for n := page; buf.Len() != 0; n++ {
		if _, err := b.sql().ExecContext(b.ctx, "INSERT OR REPLACE INTO pages VALUES(?,?,?)", a.Object, n, buf.Next(PageSize)); err != nil {
			return false, err
		}
	}
	if int(a.Part) < len(parts) {
		return false, a.Hash.save(h)
	}
	if _, err := b.sql().ExecContext(b.ctx, "UPDATE objects SET size=?,digest=? WHERE id=?", a.Size, h.Sum(nil), a.Object); err != nil {
		return false, err
	}
	if err := b.bind(key, 0, a.Object); err != nil {
		return false, err
	}
	*a = assembly{}
	return true, nil
}

type frameCursor struct {
	Field uint16
	Input ValueScan
	Hash  digestState
}

// HashFields hashes length-prefixed fields in order, including the length
// exactly once when a field spans steps. Only the current field is open.
func (v *View) HashFields(c *Cursor, fields ...Part) ([32]byte, bool, error) {
	var zero [32]byte
	f := &c.Frame
	if len(fields) > 16 || int(f.Field) >= len(fields) {
		return zero, false, ErrBase
	}
	h, err := f.Hash.resume()
	if err != nil {
		return zero, false, err
	}
	part := fields[f.Field]
	done := true
	if part.Key == (Key{}) {
		if len(part.Text) > PageSize {
			return zero, false, ErrBase
		}
		binary.Write(h, binary.BigEndian, uint64(len(part.Text)))
		io.WriteString(h, part.Text)
	} else {
		if f.Input.Offset == 0 {
			record, err := v.Seek(part.Key)
			if err != nil || record.Key != part.Key {
				return zero, false, errors.Join(err, ErrMissing)
			}
			binary.Write(h, binary.BigEndian, uint64(record.Size))
		}
		done, err = v.Reduce(part.Key, h, &f.Input)
		if err != nil {
			return zero, false, err
		}
	}
	if done {
		f.Field++
	}
	if int(f.Field) < len(fields) {
		return zero, false, f.Hash.save(h)
	}
	*f = frameCursor{}
	return [32]byte(h.Sum(nil)), true, nil
}
