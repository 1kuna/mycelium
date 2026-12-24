// Package paged stages the queue's immutable local projection. Only the
// active row is switched at publication. Readers and snapshot writers
// release SQLite before every call to an external consumer.
package paged

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"mycelium/v7/internal/quietsql"
	"mycelium/v7/localfs"
)

const (
	PageSize  = 64 << 10
	Format    = 1
	batchSize = 64
	poolSize  = 32 << 20
	// One stream has one decoded page, driver copies, JSON escaping
	// scratch, the sink buffer and transport copies. Keep four slots
	// available for control reads even at bulk saturation.
	streamBytes    = 1 << 20
	controlReserve = 4 * streamBytes
	workBytes      = 2 << 20
	walReserve     = 16 << 20
)

var (
	ErrBusy    = errors.New("paged: admission limit reached")
	ErrCorrupt = errors.New("paged: invalid or corrupt generation")
	ErrBase    = errors.New("paged: incompatible base or position")
	ErrMissing = errors.New("paged: missing fact")
)

// errReading is Close's refusal while a read is still running.
var errReading = busy("a read is still running")

// busy names the limit that refused. Callers match ErrBusy with errors.Is.
func busy(limit string) error { return fmt.Errorf("%w: %s", ErrBusy, limit) }

// Space selects an index. Large natural keys, like any other variable
// field, are paged values under stable logical row ordinals. Physical
// object and generation numbers never enter the logical root.
type Space uint16

const (
	Configuration Space = iota + 1
	Fact
	History
	Receipt
	Fence
	Event
	Log
	Counter
	Piece
	Column         // typed SQLite cells in logical source order
	Lookup         // secondary index entries referencing the indexed cells
	JobSpec        // shared immutable job specifications by creation sequence
	Manifest       // ordered shared files and piece overlays
	Output         // migrated job outputs indexed by name
	Attempt        // migrated attempts and their retained file dictionaries
	Declaration    // producer output declarations by immutable spec and name
	Mapping        // ordered consumer source and destination names
	Dependency     // resolved input references shared by a fan-out
	Pause          // one immutable reason shared by a pause and its children
	SharedInput    // contents of nested archive listings
	Shadow         // piece overrides by shared file ordinal
	Family         // terminal piece versions used to render a parent failure
	Name           // variable-size dictionary keys
	Source         // immutable mapping sources
	Delivery       // projected delivery metadata
	Receiver       // raw and JSON-escaped name by receiver row
	Fragment       // immutable segments for derived columns
	Target         // immutable completion target
	Work           // private traversal indexes removed before sealing
	Worker         // worker round, retirement, sample and stream indexes
	LaunchFiles    // length and digest of each immutable launch file range
	RetiredSession // indexed worker session ancestry
	Checkpoint     // immutable checkpoint files and marker by publication
	Extension      // recipe files resolved from a shared bundle
	Demand         // source handles for live jobs and selected registrations
	DemandMember   // live piece to its current retention group
	Expiry         // end time plus retention, ordered by clock
	Maintenance    // durable file, delivery and retirement obligations
)

type Key struct {
	Space               Space
	Owner, Seq, Ordinal uint64
}

func (k Key) bytes() []byte {
	b, _ := binary.Append(nil, binary.BigEndian, k)
	return b
}

type Record struct {
	Key
	Attribute int64 // e.g. attempt number for a log
	Size      int64
	Digest    [32]byte
}

type Position struct {
	Index, Term, Sequence uint64
}

type Root struct {
	Cluster [16]byte
	Version uint16
	Position
	Count, Bytes int64
	Digest       [32]byte
}

type generation struct {
	id int64
	Root
	projection any
}

type Limits struct {
	// DiskBytes covers the local database, WAL headroom and both the
	// durable and in-progress snapshot (SnapshotBytes each).
	DiskBytes, SnapshotBytes, PinnedBytes int64
	Lifetime                              time.Duration
}

type Store struct {
	// SeedCheckpoint observes disk use at each durable bulk write boundary.
	SeedCheckpoint func()
	// ObserveBind records successful key writes in ownership tests.
	ObserveBind   func(Key)
	db            *sql.DB
	lock          *os.File
	dir, file     os.FileInfo
	limits        Limits
	writer        writerGate
	cold          *sql.DB
	readers       *sql.DB
	controlReads  *sql.DB
	decisionReads *sql.DB
	tickReads     *sql.DB
	workerReads   *sql.DB
	dirty         chan struct{}
	workIndex     struct {
		command [32]byte
		gen     int64
		steps   uint64
		pages   *leafCache
	}
	snapshot sync.Mutex
	mu       sync.Mutex
	head     generation
	changed  chan struct{}
	pins     map[int64]*pin
	// order and headMark describe the head: its publication order and the
	// bytes written before it was published.
	order    uint64
	headMark int64
	// written counts the value bytes that published generations added
	// since open. staged holds the same count for private generations
	// begun by this process, until one of them is published.
	written  int64
	staged   map[int64]int64
	reclaim  reclaim // only collection advances the traversal
	pages    pageCache
	stats    Stats
	closed   bool
	trimFree bool
	freed    chan struct{} // closed when a read slot frees

	// Only used to select intern candidates. Equality always checks bytes.
	bucket func([32]byte) [32]byte
}

// The seed application ID fences the legacy standalone opener before
// it can initialize its schema in a paged database.
const schema = `
PRAGMA application_id=0x4d594353;
CREATE TABLE generations(id INTEGER PRIMARY KEY);
CREATE TABLE active(singleton INTEGER PRIMARY KEY CHECK(singleton=1), gen INTEGER NOT NULL, root BLOB NOT NULL);
CREATE TABLE objects(id INTEGER PRIMARY KEY, size INTEGER NOT NULL, digest BLOB, bucket BLOB);
CREATE INDEX candidates ON objects(bucket,size,id);
CREATE TABLE pages(object INTEGER NOT NULL, n INTEGER NOT NULL,
    data BLOB NOT NULL CHECK(length(data) BETWEEN 1 AND 65536), PRIMARY KEY(object,n));
CREATE TABLE facts(gen INTEGER NOT NULL, k BLOB NOT NULL CHECK(length(k)=26),
    attr INTEGER NOT NULL, object INTEGER NOT NULL, PRIMARY KEY(gen,k));
CREATE INDEX owners ON facts(object,gen,k);
INSERT INTO generations VALUES(1);`

// Open owns a dedicated projection directory. The process lock makes
// in-memory reader pins authoritative until the last handle closes.
func Open(dir string, cluster [16]byte, limits Limits) (*Store, error) {
	return openStore(dir, cluster, limits, nil, false)
}

// OpenCompact creates an empty, isolated projection with incremental
// auto-vacuum enabled before SQLite allocates the first schema page.
func OpenCompact(dir string, cluster [16]byte, limits Limits) (*Store, error) {
	return openStore(dir, cluster, limits, nil, true)
}

func openStore(dir string, cluster [16]byte, limits Limits, seal *Root, compact bool) (*Store, error) {
	if cluster == [16]byte{} || limits.DiskBytes <= walReserve || limits.SnapshotBytes <= 0 ||
		limits.SnapshotBytes >= (limits.DiskBytes-walReserve)/2 || limits.PinnedBytes <= 0 || limits.Lifetime <= 0 {
		return nil, ErrBase
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(abs, "projection.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := localfs.TryLock(lock); err != nil {
		lock.Close()
		return nil, err
	}
	path := filepath.ToSlash(filepath.Join(abs, "projection.db"))
	if filepath.VolumeName(abs) != "" {
		path = "/" + path
	}
	// The writer has its own connection.
	// Long scans resume by index, so checkpoints can recycle the WAL.
	// Allow a normal worker round to reuse the same WAL across its durable
	// steps. Leave half the disk reserve for the transaction crossing the
	// checkpoint threshold, including its frame headers.
	pages := (limits.DiskBytes - walReserve - 2*limits.SnapshotBytes) / 4096
	writerCacheKiB := 8 << 10
	if compact {
		// A restore builds an isolated file. Keep its dirty data and index
		// pages together until the bulk transaction commits.
		writerCacheKiB = 128 << 10
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: fmt.Sprintf("mode=rwc&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(5000)"+
		"&_pragma=cache_size(-%d)&_pragma=mmap_size(0)&_pragma=wal_autocheckpoint(1024)"+
		"&_pragma=journal_size_limit(8388608)&_pragma=max_page_count(%d)", writerCacheKiB, pages)}
	before, err := os.Lstat(filepath.Join(abs, "projection.db"))
	if err == nil {
		if compact {
			return nil, errors.Join(ErrBase, lock.Close())
		}
		if err := checkRole(abs, dsn, before, seal); err != nil {
			return nil, errors.Join(err, lock.Close())
		}
	} else if !os.IsNotExist(err) || seal != nil {
		return nil, errors.Join(err, lock.Close())
	}
	if compact {
		dsn.RawQuery = "mode=rwc&_pragma=auto_vacuum(INCREMENTAL)&" + strings.TrimPrefix(dsn.RawQuery, "mode=rwc&")
	}
	db := quietsql.Open(dsn.String())
	db.SetMaxOpenConns(1)
	s := &Store{
		db: db, lock: lock, limits: limits, pins: make(map[int64]*pin), staged: make(map[int64]int64),
		changed: make(chan struct{}), dirty: make(chan struct{}, 1),
		bucket: func(d [32]byte) [32]byte { return d },
	}
	if err := s.load(cluster, pages, compact); err != nil {
		s.Close()
		return nil, err
	}
	// Immutable pages can fault in without holding the sole writer's
	// connection or a WAL snapshot across statements.
	dsn.RawQuery = "mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(5000)&_pragma=cache_size(-8192)"
	s.cold = quietsql.Open(dsn.String())
	s.cold.SetMaxOpenConns(1)
	// Committed reads have separate connection pools for serving
	// projections, applying decisions, preparing ticks and replying to
	// workers. Keep their aggregate cache within 8 MiB.
	dsn.RawQuery = "mode=ro&_pragma=query_only(1)&_pragma=busy_timeout(5000)&_pragma=cache_size(-744)&_pragma=mmap_size(0)"
	openReadPool := func(n int) *sql.DB {
		db := quietsql.Open(dsn.String())
		db.SetMaxOpenConns(n)
		db.SetMaxIdleConns(n)
		return db
	}
	s.readers = openReadPool(4)
	const controlConnections = controlReserve / streamBytes
	s.controlReads = openReadPool(controlConnections)
	s.decisionReads = openReadPool(1)
	s.tickReads = openReadPool(1)
	s.workerReads = openReadPool(1)
	s.dir, err = os.Stat(abs)
	if err == nil {
		s.file, err = os.Lstat(filepath.Join(abs, "projection.db"))
	}
	if err != nil || !s.file.Mode().IsRegular() || before != nil && !os.SameFile(before, s.file) {
		s.Close()
		return nil, errors.Join(ErrBase, err)
	}
	return s, nil
}

func (s *Store) load(cluster [16]byte, pages int64, compact bool) error {
	var vacuum int
	if err := s.db.QueryRow("PRAGMA auto_vacuum").Scan(&vacuum); err != nil {
		return err
	}
	if compact && vacuum != 2 {
		return ErrBase
	}
	s.trimFree = vacuum == 2
	var actual int64
	if err := s.db.QueryRow("PRAGMA max_page_count").Scan(&actual); err != nil {
		return err
	}
	if actual > pages {
		return busy("step pages exhausted")
	}
	var tables, pageSize int
	if err := s.db.QueryRow("PRAGMA page_size").Scan(&pageSize); err != nil {
		return err
	}
	if pageSize != 4096 {
		return ErrBase
	}
	if err := s.db.QueryRow("SELECT count(*) FROM sqlite_schema WHERE type='table'").Scan(&tables); err != nil {
		return err
	}
	if tables == 0 {
		initial := Root{Cluster: cluster, Version: Format}
		initial.Digest = sha256.Sum256(nil)
		raw, _ := binary.Append(nil, binary.BigEndian, initial)
		tx, err := s.db.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := tx.Exec(schema); err != nil {
			return err
		}
		if _, err := tx.Exec("INSERT INTO active VALUES(1,1,?)", raw); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
	}
	var raw []byte
	if err := s.db.QueryRow("SELECT gen,root FROM active JOIN generations ON id=gen WHERE singleton=1").Scan(&s.head.id, &raw); err != nil {
		return err
	}
	n, err := binary.Decode(raw, binary.BigEndian, &s.head.Root)
	if err != nil || n != len(raw) || s.head.Count < 0 || s.head.Bytes < 0 {
		return ErrCorrupt
	}
	if s.head.Cluster != cluster || s.head.Version != Format {
		return ErrBase
	}
	if s.head.Bytes > s.limits.PinnedBytes {
		return busy("root exceeds pinned limit")
	}
	return nil
}

// closeWait bounds how long Close waits for reads. One that streams to a hung
// mount may never end, and must not hold the process up.
const closeWait = 10 * time.Second

// Close waits for the reads that were let in before it. Their callers may have
// been told to stop, but a read ends only at its next statement.
func (s *Store) Close() error {
	late := time.After(closeWait)
	for {
		s.mu.Lock()
		if s.freed == nil {
			s.freed = make(chan struct{})
		}
		freed := s.freed
		s.mu.Unlock()
		err := s.close(false)
		if !errors.Is(err, errReading) {
			return err
		}
		select {
		case <-freed:
		case <-late:
			return err
		}
	}
}

// A staged exchange closes SQLite before moving either directory. Keep
// both process locks until the exchange has finished.
func (s *Store) close(keepLock bool) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	s.mu.Lock()
	if s.stats.Current != [pools]int64{} {
		s.mu.Unlock()
		return errReading
	}
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.wake()
	s.mu.Unlock()
	var err error
	if s.cold != nil {
		err = s.cold.Close()
	}
	for _, reads := range []*sql.DB{s.readers, s.controlReads, s.decisionReads, s.tickReads, s.workerReads} {
		if reads != nil {
			err = errors.Join(err, reads.Close())
		}
	}
	err = errors.Join(err, s.db.Close())
	if !keepLock {
		err = errors.Join(err, s.lock.Close())
	}
	return err
}

// synchronous sets whether the next commits sync the WAL. A step's
// checkpoint and a collection piece only let work resume, so they commit
// without a sync. The WAL keeps every commit in order, and the next synced
// commit (Publish, Confirm) makes them durable together with it. A power loss
// before then returns the store to an earlier committed state, never past a
// published or confirmed decision. A process crash loses nothing. Each
// decision then waits for one disk sync instead of one per commit.
func (s *Store) synchronous(full bool) error {
	mode := "NORMAL"
	if full {
		mode = "FULL"
	}
	_, err := s.db.Exec("PRAGMA synchronous=" + mode)
	return err
}

// CurrentProjection exposes the immutable in-memory projection of the head.
func (s *Store) CurrentProjection() any {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head.projection
}

func (s *Store) Current() Root {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.head.Root
}

// A batch has one owner. An error, including a failed write that the
// caller ignores, poisons the entire private generation.
type Batch struct {
	seedIndex    *stepTx
	seedSequence uint64
	compact      bool
	origin       Key
	seed         *sql.Tx
	batchUnit    int64
	remaining    int64
	step         *stepTx
	store        *Store
	wrote        int64 // value bytes this batch added
	ctx          context.Context
	id           int64
	err          error
}

func (b *Batch) fail(err error) error {
	if b.err == nil {
		b.err = err
	}
	return b.err
}

// Update clones only the ordered reference index. Shared content and
// retained older versions are never expanded into the new generation.
func (s *Store) Update(ctx context.Context, base Root, next Position, fn func(*Batch) error) error {
	return s.stage(ctx, base, next, nil, true, fn)
}

// ApplyBarrier advances the log position over the same immutable records.
func (s *Store) ApplyBarrier(ctx context.Context, base Root, next Position) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	s.mu.Lock()
	old := s.head
	s.mu.Unlock()
	if old.Root != base || next.Index <= base.Index || next.Index-base.Index != 1 ||
		next.Term == 0 || next.Term < base.Term || next.Sequence != base.Sequence {
		return ErrBase
	}
	root := base
	root.Position = next
	raw, _ := binary.Append(nil, binary.BigEndian, root)
	previous, _ := binary.Append(nil, binary.BigEndian, base)
	if err := ctx.Err(); err != nil {
		return err
	}
	// Include gen in the update so resolve_covered releases private work
	// and confirmations for the old position in the same commit.
	res, err := s.db.Exec("UPDATE active SET gen=gen,root=? WHERE singleton=1 AND gen=? AND root=?", raw, old.id, previous)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return errors.Join(ErrBase, err)
	}
	s.publish(generation{id: old.id, Root: root}, 0)
	return nil
}

func (s *Store) stage(ctx context.Context, base Root, next Position, snapshot *Root, clone bool, fn func(*Batch) error) error {
	return s.stageBeforePublish(ctx, base, next, snapshot, clone, fn, nil)
}

func (s *Store) stageBeforePublish(ctx context.Context, base Root, next Position, snapshot *Root, clone bool, fn func(*Batch) error, beforePublish func(*View) error) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	stop := ctx
	ctx = uninterrupted(ctx)
	pool := preparation
	if snapshot != nil {
		pool = apply
	}
	if !s.reserve(pool, workBytes, false) {
		return busy("work pool full")
	}
	defer s.release(pool, workBytes)
	s.mu.Lock()
	old := s.head
	s.mu.Unlock()
	if base != old.Root || next.Index <= base.Index || next.Term == 0 || next.Term < base.Term || next.Sequence < base.Sequence {
		return ErrBase
	}
	b := &Batch{store: s, ctx: ctx}
	defer func() { b.err = ErrBase }()
	if err := s.db.QueryRowContext(ctx, newGeneration).Scan(&b.id); err != nil {
		return err
	}
	if clone {
		if err := b.clone(old.id); err != nil {
			return err
		}
	}
	if err := fn(b); err != nil {
		return err
	}
	if b.err != nil {
		return b.err
	}
	g := generation{id: b.id, Root: Root{Cluster: base.Cluster, Version: Format, Position: next}}
	if err := s.measure(ctx, s.db, &g); err != nil {
		return err
	}
	if snapshot != nil && *snapshot != g.Root {
		return ErrCorrupt
	}
	// A root must fit a single pin even after all old readers drain.
	if g.Bytes > s.limits.PinnedBytes {
		return busy("root exceeds pinned limit")
	}
	raw, _ := binary.Append(nil, binary.BigEndian, g.Root)
	// A single autocommit statement moves the complete root including
	// position, receipt and event indexes. No disk I/O under the pin lock.
	if err := stop.Err(); err != nil {
		return err
	}
	if beforePublish != nil {
		if err := beforePublish(&View{ctx: ctx, store: s, gen: g}); err != nil {
			return err
		}
	}
	res, err := s.db.Exec("UPDATE active SET gen=?,root=? WHERE singleton=1 AND gen=?", b.id, raw, old.id)
	if err != nil {
		return err
	}
	changed, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if changed != 1 {
		return ErrBase
	}
	s.publish(g, b.wrote)
	return nil
}

// publish takes the value bytes the new head added to its base. Bytes of
// steps that never committed, or of generations that lost, are not on the
// way to any reader and are not counted.
func (s *Store) publish(g generation, added int64) {
	s.mu.Lock()
	s.head = g
	s.order++
	s.written += added
	s.headMark = s.written
	clear(s.staged)
	// The new head must stay readable beside whatever is still pinned.
	for p := s.oldest(); p != nil && p.Bytes > s.limits.PinnedBytes-(s.headMark-p.mark); p = s.oldest() {
		delete(s.pins, p.id)
		p.drop(busy("pinned bytes full"))
	}
	s.account()
	s.scheduleCollection()
	close(s.changed)
	s.changed = make(chan struct{})
	s.mu.Unlock()
}

func (b *Batch) clone(from int64) error {
	if from < 0 {
		var after Key
		for {
			tx, err := b.store.db.BeginTx(b.ctx, nil)
			if err != nil {
				return err
			}
			done, err := unpack(b.ctx, tx, from, b.id, &after)
			if err != nil {
				tx.Rollback()
				return err
			}
			if err := tx.Commit(); err != nil || done {
				return err
			}
		}
	}
	after := Key{}.bytes()
	for {
		res, err := b.sql().ExecContext(b.ctx, `INSERT INTO facts SELECT ?,k,attr,object FROM facts
            WHERE gen=? AND k>? ORDER BY k LIMIT ?`, b.id, from, after, batchSize)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n < batchSize {
			return err
		}
		if err := b.sql().QueryRowContext(b.ctx, "SELECT k FROM facts WHERE gen=? ORDER BY k DESC LIMIT 1", b.id).Scan(&after); err != nil {
			return err
		}
	}
}

func (s *Store) measure(ctx context.Context, db statements, g *generation) error {
	var h frontier
	left := s.limits.SnapshotBytes - int64(len(magic)+binary.Size(g.Root)+sha256.Size)
	if left < 0 {
		return busy("snapshot space exhausted")
	}
	recordSize := int64(binary.Size(snapshotRecord{}))
	var key Key
	for {
		row, object, err := nextRecord(ctx, db, g.id, key)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if row.Size > math.MaxInt64-g.Bytes {
			return ErrCorrupt
		}
		// Count every reference, but only the first occurrence carries
		// inline bytes. A published root must always fit a snapshot.
		source, err := firstKey(ctx, db, g.id, object)
		if err != nil {
			return err
		}
		if left < recordSize {
			return busy("snapshot space exhausted")
		}
		left -= recordSize
		if source == row.Key {
			if row.Size > left {
				return busy("snapshot space exhausted")
			}
			left -= row.Size
		}
		g.Bytes += row.Size
		g.Count++
		h.record(row)
		key = row.Key
	}
	g.Digest = h.sum()
	return nil
}

// Put streams exactly size bytes. A step reserves both transfers before
// touching an input stream. Bytes already materialized by the command
// (including values read via View) only need an output reservation.
func (b *Batch) Put(k Key, attr, size int64, src io.Reader) error {
	if b.err != nil {
		return b.err
	}
	if size < 0 || !valid(k, attr) || k.Space == Work && size > PageSize {
		return b.fail(ErrCorrupt)
	}
	if err := b.reserveBatch(size); err != nil {
		return err
	}
	if !b.store.reserve(ingress, workBytes, false) {
		return b.fail(busy("ingress pool full"))
	}
	defer b.store.release(ingress, workBytes)
	id, err := b.put(size, src)
	if err != nil {
		return b.fail(err)
	}
	return b.bind(k, attr, id)
}

func (b *Batch) put(size int64, src io.Reader) (int64, error) {
	if err := b.step.charge(size, true); err != nil {
		return 0, err
	}
	switch src.(type) {
	case *bytes.Reader, *bytes.Buffer, *strings.Reader:
	default:
		if err := b.step.charge(size, false); err != nil {
			return 0, err
		}
	}
	db := b.sql()
	var id int64
	if err := db.QueryRowContext(b.ctx, "INSERT INTO objects(size) VALUES(?) RETURNING id", size).Scan(&id); err != nil {
		return 0, err
	}
	h := sha256.New()
	buf := make([]byte, min(size, PageSize))
	for offset := int64(0); offset < size; {
		if err := b.ctx.Err(); err != nil {
			return 0, err
		}
		part := buf[:min(size-offset, PageSize)]
		if _, err := io.ReadFull(src, part); err != nil {
			return 0, err
		}
		h.Write(part)
		if _, err := db.ExecContext(b.ctx, "INSERT INTO pages VALUES(?,?,?)", id, offset/PageSize, part); err != nil {
			return 0, err
		}
		b.wrote += int64(len(part))
		offset += int64(len(part))
	}
	sum := [32]byte(h.Sum(nil))
	bucket := b.store.bucket(sum)
	// Private steps never walk an unbounded intern bucket. Explicit links
	// still share objects and the logical digest ignores physical IDs.
	if b.step != nil {
		_, err := db.ExecContext(b.ctx, "UPDATE objects SET digest=? WHERE id=?", sum[:], id)
		return id, err
	}
	var candidate int64
	for {
		err := db.QueryRowContext(b.ctx, "SELECT id FROM objects WHERE bucket=? AND size=? AND id>? ORDER BY id LIMIT 1", bucket[:], size, candidate).Scan(&candidate)
		if errors.Is(err, sql.ErrNoRows) {
			break
		}
		if err != nil {
			return 0, err
		}
		match, err := b.same(id, candidate, size)
		if err != nil {
			return 0, err
		}
		if match {
			b.store.keepObject(candidate)
			b.wrote -= size // the copy just written is not kept
			return candidate, nil
		}
	}
	_, err := db.ExecContext(b.ctx, "UPDATE objects SET digest=?,bucket=? WHERE id=?", sum[:], bucket[:], id)
	return id, err
}

func (b *Batch) same(id, candidate, size int64) (bool, error) {
	for offset := int64(0); offset < size; {
		var a, c []byte
		err := b.sql().QueryRowContext(b.ctx, `SELECT a.data,c.data FROM pages a JOIN pages c ON c.n=a.n
            WHERE a.object=? AND c.object=? AND a.n=?`, id, candidate, offset/PageSize).Scan(&a, &c)
		if err != nil {
			return false, err
		}
		if int64(len(a)) != min(size-offset, PageSize) {
			return false, ErrCorrupt
		}
		if !bytes.Equal(a, c) {
			return false, nil
		}
		offset += int64(len(a))
	}
	return true, nil
}

func valid(k Key, attr int64) bool {
	if k.Space < Configuration || k.Space > Maintenance {
		return false
	}
	if k.Space == Log {
		return k.Seq > 0 && k.Seq <= math.MaxInt64 && k.Ordinal == 0 && attr >= 0
	}
	return true
}

func (b *Batch) bind(k Key, attr, id int64) error {
	var err error
	if b.id < 0 && k.Space != Work {
		err = b.indexEdit(k, attr, id)
	} else {
		_, err = b.sql().ExecContext(b.ctx, `INSERT INTO facts VALUES(?,?,?,?)
        ON CONFLICT(gen,k) DO UPDATE SET attr=excluded.attr,object=excluded.object`, b.id, k.bytes(), attr, id)
	}
	if err == nil && b.store.ObserveBind != nil {
		b.store.ObserveBind(k)
	}
	if err == nil && b.origin.Space != 0 && k.Space != Column && k.Space != Lookup && k.Space != Demand && k.Space != DemandMember && k.Space != Expiry {
		_, err = b.seed.Exec("INSERT OR IGNORE INTO seed_keys VALUES(?,?)", b.origin.bytes(), k.bytes())
	}
	if err == nil && b.step != nil {
		err = b.step.effect(b, k, false)
	}
	return b.fail(err)
}

// Link takes the current immutable value of source, even if source is
// subsequently replaced or deleted in this batch.
func (b *Batch) Link(k Key, attr int64, source Key) error {
	if b.err != nil {
		return b.err
	}
	if !valid(k, attr) {
		return b.fail(ErrCorrupt)
	}
	r, id, err := b.View().lookup(source)
	if err == io.EOF {
		err = sql.ErrNoRows
	}
	if err != nil {
		return b.fail(err)
	}
	if k.Space == Work && r.Size > PageSize {
		return b.fail(ErrCorrupt)
	}
	// A Work row is not in the directory the collector marks. Once this
	// link takes its value and the row is gone, only this mark keeps it.
	b.store.keepObject(id)
	return b.bind(k, attr, id)
}

func (b *Batch) Delete(k Key) error {
	if b.err != nil {
		return b.err
	}
	if b.step != nil {
		if err := b.step.effect(b, k, true); err != nil {
			return b.fail(err)
		}
	}
	if b.id < 0 && k.Space != Work {
		return b.fail(b.indexEdit(k, 0, 0))
	}
	_, err := b.sql().ExecContext(b.ctx, "DELETE FROM facts WHERE gen=? AND k=?", b.id, k.bytes())
	return b.fail(err)
}

// Ingress admits one decoder, including its staging and sort buffers.
func (s *Store) Ingress(decode func() error) error {
	if !s.reserve(ingress, poolSize, false) {
		return busy("ingress pool full")
	}
	defer s.release(ingress, poolSize)
	return decode()
}

// Probe forces a real FULL-sync commit outside the published inventory.
// A failed application volume may still allow ordinary read transactions.
// A cancelled context interrupts SQLite mid-statement. The driver then
// reports the connection unusable, database/sql discards it, and its open
// write transaction keeps the WAL write lock: every later writer gets
// SQLITE_BUSY until the process exits. Writers observe cancellation only
// between statements.
func uninterrupted(ctx context.Context) context.Context { return context.WithoutCancel(ctx) }

func (s *Store) Probe(ctx context.Context) error {
	if !s.writer.TryLock() {
		return busy("writer busy")
	}
	defer s.writer.Unlock()
	ctx = uninterrupted(ctx)
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS write_probe(singleton INTEGER PRIMARY KEY, body BLOB);
 INSERT OR REPLACE INTO write_probe VALUES(1,randomblob(4096))`); err != nil {
		return err
	}
	return tx.Commit()
}
