// Package store is the queue's SQLite database: one table per fact, WAL with
// synchronous=FULL, short transactions, and an ordered change log. Every
// committed write is one change set with one sequence number, stable IDs and
// explicit deletes, published to subscribers after commit (MY-40 stage 1).
package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/quietsql"
	"mycelium/v7/localfs"

	_ "modernc.org/sqlite"
)

// Tables keyed by a stable ID. Extra columns exist only where a query needs
// them; everything else is the row's JSON data.
const (
	Jobs        = "jobs"
	Attempts    = "attempts"
	Submissions = "submissions"
	Machines    = "machines"
	Files       = "files"
	Extensions  = "extensions"
	Parity      = "parity"
	Receivers   = "receivers"
	Settings    = "settings"
	Policies    = "policy"
	Usage       = "usage"

	SubmissionDeliveries = "submission_deliveries"
)

// Append-only tables: rows get a rising number and are never rewritten.
const (
	Logs           = "logs"
	Ledger         = "ledger"
	Observations   = "observations"
	CapacityMisses = "capacity_misses"
)

var keyed = map[string][]string{
	Jobs:        {"project", "live", "finished"},
	Attempts:    {"job", "live"},
	Submissions: nil,
	Machines:    nil,
	Files:       {"seen"},
	Extensions:  nil,
	Parity:      nil,
	Receivers:   nil,
	Settings:    nil,
	Policies:    nil,
	Usage:       nil,

	SubmissionDeliveries: nil,
	CompletionDeliveries: {"target", "finished"},
}

var appended = map[string][]string{
	Logs:           {"job", "at"},
	Ledger:         {"job"},
	Observations:   {"at"},
	CapacityMisses: {"at"},
}

func schema() []string {
	out := []string{
		tableSchema("meta"),
		tableSchema(manifests),
		`CREATE TABLE IF NOT EXISTS receipts(id TEXT PRIMARY KEY, data BLOB NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS migration_journal(seq INTEGER PRIMARY KEY, batch BLOB NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS migration_pins(id TEXT PRIMARY KEY, applied INTEGER NOT NULL)`,
		tableSchema("changes"),
		`CREATE INDEX IF NOT EXISTS changes_at_seq ON changes(at,seq)`,
		`DROP INDEX IF EXISTS changes_at`,
	}
	for table, cols := range keyed {
		out = append(out, tableSchema(table))
		for _, c := range cols {
			out = append(out, fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_%s ON %s(%s)`, table, c, table, c))
		}
	}
	for table, cols := range appended {
		out = append(out, tableSchema(table))
		out = append(out, fmt.Sprintf(`CREATE INDEX IF NOT EXISTS %s_%s ON %s(%s)`, table, cols[0], table, cols[0]))
	}
	out = append(out, `CREATE INDEX IF NOT EXISTS jobs_inputs ON jobs(`+jobInputs+`) WHERE `+jobInputs+` IS NOT NULL`)
	out = append(out, submissionDeliveryIndexes()...)
	return append(out, completionDeliveryIndexes()...)
}

func tableSchema(table string) string {
	var cols, end string
	switch table {
	case "meta":
		cols = "key TEXT PRIMARY KEY, value INTEGER NOT NULL"
	case "changes":
		cols, end = "seq INTEGER NOT NULL, n INTEGER NOT NULL, at INTEGER NOT NULL, tbl TEXT NOT NULL, id TEXT NOT NULL, op TEXT NOT NULL, data BLOB", ", PRIMARY KEY(seq, n)"
	default:
		cols = "id TEXT PRIMARY KEY, data BLOB NOT NULL" + prefixed(keyed[table])
		if names, ok := appended[table]; ok {
			cols = "n INTEGER PRIMARY KEY AUTOINCREMENT, data BLOB NOT NULL" + prefixed(names)
		}
	}
	return "CREATE TABLE IF NOT EXISTS " + table + "(" + cols + sumColumn(table) + end + ")"
}

// Change is one row change inside a commit. Op is put, delete or append. Data
// is what the row's event says and not the row: a parent job is hundreds of
// kilobytes and changes with each of its pieces.
type Change struct {
	Table string          `json:"table"`
	ID    string          `json:"id"`
	Op    string          `json:"op"`
	Data  json.RawMessage `json:"data,omitempty"`
}

// Commit is the event stream view of one committed write.
type Commit struct {
	Seq     uint64    `json:"seq"`
	At      time.Time `json:"at"`
	Changes []Change  `json:"changes"`
}

// DB is the queue database. Writes go through one connection in order;
// reads use their own pool and never wait for a writer (WAL).
type DB struct {
	w, r  *sql.DB
	clock contract.Clock
	role  databaseRole
	seed  *seedFile
	lock  *localfs.HeldLock // held until Close: one process owns a standalone queue

	path    string // of a standalone queue
	damage  atomic.Pointer[error]
	damaged chan struct{}

	committed  chan struct{}   // wakes the checkpoint after a commit
	background sync.WaitGroup  // the checkpoint loop and the full check
	ctx        context.Context // of background work, ended by Close
	stop       context.CancelFunc

	wmu        sync.Mutex // serializes writes and publication
	seq        uint64
	id         uint64
	generation uint64
	subs       []func(Commit)
	streams    []func(Commit)
	advanced   chan struct{}

	migration sync.RWMutex // drains seed copies before ownership changes
	owner     *Journal
}

// Open opens or creates the database at path. It refuses a database another
// process has open. Every read checks the rows it meets. A full check takes
// seconds for each GiB, so it runs beside the queue, unless it or a backup's
// check passed lately, and closes Damaged if it finds something. Only after a
// crash, or once damage was found, does a check come before serving. A file that
// failed one is refused without another until it changes or an hour has passed.
func Open(path string, clock contract.Clock) (*DB, error) {
	// SQLite keeps its files beside the real database, and a rebuild replaces
	// it: neither may meet a symlink instead.
	real, err := filepath.EvalSymlinks(path)
	if err == nil {
		path = real
	} else if link, _ := exists(path); link || !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("store: open %s: %w", path, err)
	}
	lock, err := lockDatabase(path)
	if err != nil {
		return nil, err
	}
	if err := refuseAgain(path); err != nil {
		lock.Close()
		return nil, err
	}
	d, err := openLocked(path, clock)
	if err = corrupt(err); err != nil {
		if errors.Is(err, ErrCorrupt) {
			err = errors.Join(err, recordRefusal(path, err))
		}
		lock.Close()
		return nil, err
	}
	d.lock = lock
	return d, nil
}

// openLocked is Open while the caller holds the lock and keeps it on failure.
func openLocked(path string, clock contract.Clock) (*DB, error) {
	name, err := sqlitePath(path)
	if err != nil {
		return nil, err
	}
	// SQLite would let everyone read a database it creates.
	if err := createPrivate(path); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	ctx, stop := context.WithCancel(context.Background())
	suspect, err := pendingWAL(path)
	if err == nil && suspect {
		err = recordCrash(path)
	} else if err == nil {
		suspect, err = exists(path + uncleanSuffix) // no check has passed since
	}
	if err != nil {
		stop()
		return nil, err
	}
	_, unproven := shrink(ctx, path)
	if err := unproven; err != nil {
		log.Printf("queue: the database keeps its size: %v", err)
		if errors.Is(err, ErrCorrupt) {
			if failed := recordDamage(path, err); failed != nil {
				stop()
				return nil, errors.Join(err, failed)
			}
		}
	}
	d, err := openDatabase(name, nil, clock, standalone)
	if err != nil {
		stop()
		return nil, err
	}
	d.path, d.ctx, d.stop, d.committed = path, ctx, stop, make(chan struct{}, 1)
	d.background.Add(1)
	go d.checkpoint(ctx, name)
	checked, err := d.checkOpened(ctx, suspect)
	if err != nil {
		d.Close()
		return nil, err
	}
	replaced, err := exists(path + keptSuffix)
	if err != nil {
		d.Close()
		return nil, err
	}
	if checked {
		d.markChecked()
	} else if suspect || replaced || unproven != nil || !d.checkedLately() {
		d.background.Add(1)
		go d.verify(ctx)
	}
	if _, err := d.Write(func(t *Tx) error { return t.migrateCompletions(clock.Now()) }); err != nil {
		d.Close()
		return nil, fmt.Errorf("store completion migration: %w", err)
	}
	if err := d.identify(); err != nil {
		d.Close()
		return nil, err
	}
	return d, nil
}

func createPrivate(path string) error {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	return f.Close()
}

type databaseRole int

const (
	standalone databaseRole = iota
	migrationSeed
	replica
)

func sqlitePath(path string) (string, error) {
	if filepath.VolumeName(path) != "" {
		abs, err := filepath.Abs(path)
		if err != nil {
			return "", err
		}
		path = filepath.ToSlash(abs)
		if !strings.HasPrefix(path, "/") {
			path = "/" + path // SQLite expects file:///C:/..., not file://C:...
		}
	}
	return path, nil
}

func createSchema(w *sql.DB) error {
	tx, err := w.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := addChecksums(tx); err != nil {
		return err
	}
	for _, stmt := range schema() {
		if _, err := tx.Exec(stmt); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func sqliteDSN(path, query string) string {
	u := url.URL{Scheme: "file", Path: path, RawQuery: query + "&_pragma=busy_timeout(10000)"}
	return u.String()
}

func openDatabase(path string, file *seedFile, clock contract.Clock, role databaseRole) (*DB, error) {
	mode := "rwc"
	if role != standalone {
		mode = "rw"
	}
	pool := func(query string) (*sql.DB, error) { return quietsql.Open(sqliteDSN(path, query)), nil }
	if file != nil {
		pool = func(query string) (*sql.DB, error) { return file.pool(path, query) }
	}
	query := "mode=" + mode + "&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)"
	if role == standalone {
		query += "&_pragma=wal_autocheckpoint(0)" // see DB.checkpoint
		// Any connection that reads while a commit lands can take SQLite's
		// writer lock for a moment, to read the WAL's index again. SQLite
		// waits for it only at the start of a transaction: one that has read
		// before its first write fails at once.
		query += "&_txlock=immediate"
	}
	w, err := pool(query)
	if err != nil {
		return nil, err
	}
	w.SetMaxOpenConns(1)
	var appID int
	if err := w.QueryRow("PRAGMA application_id").Scan(&appID); err != nil {
		w.Close()
		return nil, err
	}
	if (appID == seedAppID) != (role != standalone) {
		w.Close()
		return nil, errors.New("store: database role does not match seed marker")
	}
	if role == standalone {
		// One commit, so a fresh database pays one sync rather than one per statement.
		if err := createSchema(w); err != nil {
			w.Close()
			return nil, fmt.Errorf("store schema: %w", err)
		}
	}
	r, err := pool("mode=ro&_pragma=query_only(1)")
	if err != nil {
		w.Close()
		return nil, err
	}
	d := &DB{w: w, r: r, clock: clock, role: role, damaged: make(chan struct{})}
	var seq sql.NullInt64
	if err := w.QueryRow(`SELECT value FROM meta WHERE key='seq'`).Scan(&seq); err != nil && !errors.Is(err, sql.ErrNoRows) {
		d.Close()
		return nil, err
	}
	d.seq = uint64(seq.Int64)
	if role == migrationSeed {
		if err := checkSeed(w); err != nil {
			d.Close()
			return nil, err
		}
	}
	return d, nil
}

func (d *DB) Close() error {
	if d.stop != nil {
		d.stop() // first: a backup holds migration
	}
	d.migration.Lock()
	defer d.migration.Unlock()
	d.background.Wait()
	err := errors.Join(d.r.Close(), d.w.Close())
	if d.seed != nil {
		err = errors.Join(err, d.seed.Close())
		d.seed = nil
	}
	if d.owner != nil {
		err = errors.Join(err, d.owner.unlock())
	}
	if d.lock != nil {
		err = errors.Join(err, d.lock.Close())
	}
	return err
}

// Seq is the sequence number of the last commit.
func (d *DB) Seq() uint64 {
	d.wmu.Lock()
	defer d.wmu.Unlock()
	return d.seq
}

// Subscribe registers fn to receive every commit, in order, right after it
// is durable. fn runs on the writer's goroutine and must not block.
func (d *DB) Subscribe(fn func(Commit)) {
	d.wmu.Lock()
	defer d.wmu.Unlock()
	d.subs = append(d.subs, fn)
}

// SubscribeStream delivers ordinary commits inline. For journaled writes
// it sends only the durable cursor (nil Changes), so even a queue with no
// event readers never reconstructs a fan-out on the writer.
func (d *DB) SubscribeStream(fn func(Commit)) {
	d.wmu.Lock()
	defer d.wmu.Unlock()
	d.streams = append(d.streams, fn)
}

// Read runs fn in a read transaction: a consistent snapshot of the database.
func (d *DB) Read(fn func(*Tx) error) error {
	if err := d.usable(); err != nil {
		return err
	}
	tx, err := d.r.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return d.check(err)
	}
	defer tx.Rollback()
	return d.check(fn(&Tx{db: d, tx: tx}))
}

// Write runs fn in one transaction. Its changes become one commit with the
// next sequence number; a write with no changes commits nothing new and
// returns the current sequence.
func (d *DB) Write(fn func(*Tx) error) (uint64, error) {
	seq, err := d.write(fn)
	return seq, d.check(err)
}

func (d *DB) write(fn func(*Tx) error) (uint64, error) {
	if d.role != standalone {
		return 0, errSeed
	}
	if err := d.usable(); err != nil {
		return 0, err
	}
	d.wmu.Lock()
	defer d.wmu.Unlock()
	tx, err := d.w.Begin()
	if err != nil {
		return 0, err
	}
	defer d.rollback(tx)
	t := &Tx{db: d, tx: tx, write: true}
	journal, err := d.journaling(tx)
	if err != nil {
		return 0, err
	}
	if journal {
		t.stream, err = beginCapture(tx, d.seq+1)
		if err != nil {
			return 0, err
		}
	}
	if err := fn(t); err != nil {
		return 0, err
	}
	if len(t.changes) == 0 && (!journal || !t.stream.changed) {
		err := tx.Commit()
		if err != nil {
			d.renewWriter()
		}
		return d.seq, err
	}
	c := Commit{Seq: d.seq + 1, At: d.clock.Now().UTC(), Changes: t.changes}
	if journal {
		if len(d.subs) != 0 {
			t.stream.notify = &c.Changes
		}
		if err := t.stream.finish(t, c); err != nil {
			return 0, err
		}
	} else if err := t.record(c); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		if err = d.settle(c.Seq, err); err != nil {
			return 0, err
		}
	}
	d.publish(c, journal)
	select {
	case d.committed <- struct{}{}:
	default: // the checkpoint already has work
	}
	return c.Seq, nil
}

func (t *Tx) record(c Commit) error {
	for n, ch := range c.Changes {
		if _, err := t.insert("changes", `INSERT INTO changes(seq, n, at, tbl, id, op, data) VALUES(?,?,?,?,?,?,?)`, c.Seq, n, c.At.UnixNano(), ch.Table, ch.ID, ch.Op, []byte(ch.Data)); err != nil {
			return err
		}
	}
	_, err := t.insert("meta", `INSERT INTO meta(key, value) VALUES('seq', ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, c.Seq)
	return err
}

func (d *DB) publish(c Commit, streamed bool) {
	d.seq = c.Seq
	d.wakeReaders()
	stream := c
	if streamed {
		stream.Changes = nil
	}
	for _, fn := range d.streams {
		fn(stream)
	}
	for _, fn := range d.subs {
		fn(c)
	}
}

// VisitChanges walks a fixed committed range one row at a time. Release
// the SQLite snapshot before yielding to a potentially blocked reader.
// The ordinal distinguishes siblings that share a commit sequence.
func (d *DB) VisitChanges(ctx context.Context, after, through uint64, visit func(Commit) bool) error {
	seq, ordinal := after+1, int64(-1)
	for {
		var at int64
		var ch Change
		var data []byte
		var intact bool
		err := d.r.QueryRowContext(ctx, `SELECT seq,n,at,tbl,id,op,data,`+(&Tx{db: d}).intact("changes", "")+` FROM changes
			WHERE (seq,n)>(?,?) AND seq<=? ORDER BY seq,n LIMIT 1`, seq, ordinal, through).
			Scan(&seq, &ordinal, &at, &ch.Table, &ch.ID, &ch.Op, &data, &intact)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err == nil && !intact {
			err = corruptRow("changes", fmt.Sprint(seq))
		}
		if err != nil {
			return d.check(err)
		}
		ch.Data = data
		if !visit(Commit{Seq: seq, At: time.Unix(0, at).UTC(), Changes: []Change{ch}}) {
			return context.Canceled
		}
	}
}

// Changes returns the commits after seq, oldest first, at most limit.
func (d *DB) Changes(after uint64, limit int) (out []Commit, err error) {
	err = d.Read(func(t *Tx) error {
		out, err = t.Changes(after, limit)
		return err
	})
	return out, err
}

// Changes reads the retained commits within this exact snapshot.
func (t *Tx) Changes(after uint64, limit int) ([]Commit, error) {
	rows, err := t.tx.Query("SELECT seq, at, tbl, id, op, data, "+t.intact("changes", "")+" FROM changes WHERE seq > ? ORDER BY seq, n", after)
	if err != nil {
		return nil, err
	}
	return readChanges(rows, limit)
}

func readChanges(rows *sql.Rows, limit int) ([]Commit, error) {
	defer rows.Close()
	var out []Commit
	for rows.Next() {
		var seq uint64
		var at int64
		var ch Change
		var data []byte
		var intact bool
		if err := rows.Scan(&seq, &at, &ch.Table, &ch.ID, &ch.Op, &data, &intact); err != nil {
			return nil, err
		}
		if !intact {
			return nil, corruptRow("changes", fmt.Sprint(seq))
		}
		ch.Data = data
		if len(out) == 0 || out[len(out)-1].Seq != seq {
			if len(out) == limit {
				break
			}
			out = append(out, Commit{Seq: seq, At: time.Unix(0, at).UTC()})
		}
		out[len(out)-1].Changes = append(out[len(out)-1].Changes, ch)
	}
	return out, rows.Err()
}

// Prune removes the oldest changes before before, at most limit rows, even
// before journaling starts. A commit larger than limit goes over several
// calls, so no write is longer than limit rows.
func (d *DB) Prune(before time.Time, limit int) (int64, error) {
	var n int64
	_, err := d.Write(func(t *Tx) (err error) {
		n, err = t.Prune(before, limit)
		return err
	})
	return n, err
}

// Prune records exact event keys for replication. It follows the (at, seq)
// index, so it reads only the rows it removes.
func (t *Tx) Prune(before time.Time, limit int) (int64, error) {
	if !t.write {
		return 0, errReadOnly
	}
	return t.remove("changes", "rowid IN (SELECT rowid FROM changes WHERE at < ? ORDER BY at, seq, rowid LIMIT ?)", before.UnixNano(), limit)
}

// Expire removes rows past retention. Expiry is not an edit of the
// record, so it appends no change.
func (t *Tx) Expire(table, where string, args ...any) (int64, error) {
	if !t.write {
		return 0, errReadOnly
	}
	if _, ok := keyed[table]; !ok && appended[table] == nil {
		return 0, fmt.Errorf("store: expire %s", table)
	}
	return t.remove(table, where, args...)
}

// Tx is one transaction. Reads see the transaction's own writes.
type Tx struct {
	db      *DB
	tx      *sql.Tx
	write   bool
	changes []Change
	batch   *writeBatch
	stream  *journalCapture

	manifests map[string]*contract.SharedFiles
}

var errReadOnly = errors.New("store: write in a read transaction")

// Put stores v as the row id of table, with the table's index columns.
func (t *Tx) Put(table, id string, v any, cols ...any) error {
	if !t.write {
		return errReadOnly
	}
	names, ok := keyed[table]
	if !ok || len(cols) != len(names) {
		return fmt.Errorf("store: put %s with %d columns", table, len(cols))
	}
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	// Most attempt updates advance a peak or phase. Naming job and live
	// in the UPDATE would dirty both index pages on every such check-in.
	if table == Attempts {
		const update = "UPDATE attempts SET data=? WHERE id=? AND job=? AND live=?"
		n, err := t.affected(table, false, update, data, id, cols[0], cols[1])
		if err != nil {
			return err
		}
		if n != 0 {
			return t.change(Change{Table: table, ID: id, Op: "put", Data: t.changeData(v, data)})
		}
	}
	set := "data=excluded.data"
	marks := "?,?"
	for _, n := range names {
		set += ", " + n + "=excluded." + n
		marks += ",?"
	}
	q := fmt.Sprintf(`INSERT INTO %s(id, data%s) VALUES(%s) ON CONFLICT(id) DO UPDATE SET %s`, table, prefixed(names), marks, set)
	if _, err := t.insert(table, q, append([]any{id, data}, cols...)...); err != nil {
		return err
	}
	return t.change(Change{Table: table, ID: id, Op: "put", Data: t.changeData(v, data)})
}

// changeData is what the change log keeps of a row: what its event says. The
// paged queue's log holds whole rows, so a move to it copies them.
func (t *Tx) changeData(v any, row []byte) json.RawMessage {
	if t.stream != nil || t.batch != nil {
		return row
	}
	var said any
	switch v := v.(type) {
	case Job:
		return t.changeData(&v, row)
	case *Job:
		said = map[string]any{"id": v.ID, "state": v.State, "revision": v.Revision}
	case contract.SubmissionDelivery:
		said = map[string]any{"outcome": map[string]int{"failures": v.Outcome.Failures}}
	default:
		return nil
	}
	data, _ := json.Marshal(said) // strings and numbers always encode
	return data
}

// Delete removes the row id of table, recorded as an explicit delete.
func (t *Tx) Delete(table, id string) error {
	if !t.write {
		return errReadOnly
	}
	if _, ok := keyed[table]; !ok {
		return fmt.Errorf("store: delete from %s", table)
	}
	n, err := t.remove(table, "id=?", id)
	if err != nil {
		return err
	}
	if n > 0 {
		return t.change(Change{Table: table, ID: id, Op: "delete"})
	}
	return nil
}

// Append adds a row to an append-only table and returns its number.
func (t *Tx) Append(table string, v any, cols ...any) (int64, error) {
	if !t.write {
		return 0, errReadOnly
	}
	names, ok := appended[table]
	if !ok || len(cols) != len(names) {
		return 0, fmt.Errorf("store: append %s with %d columns", table, len(cols))
	}
	data, err := json.Marshal(v)
	if err != nil {
		return 0, err
	}
	marks := "?" + strings.Repeat(",?", len(names))
	n, err := t.insert(table, fmt.Sprintf(`INSERT INTO %s(data%s) VALUES(%s)`, table, prefixed(names), marks), append([]any{data}, cols...)...)
	if err != nil {
		return 0, err
	}
	return n, t.change(Change{Table: table, ID: fmt.Sprint(n), Op: "append", Data: t.changeData(v, data)})
}

// Exec runs a bulk statement on an append-only table (retention pruning).
// Its effect is recorded as one change naming the statement's table.
func (t *Tx) Exec(table, where string, args ...any) (int64, error) {
	if !t.write {
		return 0, errReadOnly
	}
	if _, ok := appended[table]; !ok {
		return 0, fmt.Errorf("store: exec on %s", table)
	}
	n, err := t.remove(table, where, args...)
	if err != nil {
		return 0, err
	}
	if n > 0 {
		data, _ := json.Marshal(map[string]any{"where": where, "args": args})
		return n, t.change(Change{Table: table, ID: "*", Op: "delete", Data: t.changeData(nil, data)})
	}
	return n, nil
}

// ErrDecode means Get read the row, but its contents cannot be decoded.
// Retrying the read will return the same invalid data.
var ErrDecode = errors.New("store: cannot decode row")

// Get loads row id of table into v and reports whether it exists.
func (t *Tx) Get(table, id string, v any) (bool, error) {
	data, err := t.row(table, "id=?", id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(data, v); err != nil {
		return true, fmt.Errorf("%w in %s: %w", ErrDecode, table, err)
	}
	return true, nil
}

// row reads the data of the one row that where selects.
func (t *Tx) row(table, where string, args ...any) ([]byte, error) {
	var id string
	var data []byte
	var intact bool
	err := t.tx.QueryRow("SELECT "+keyColumn(table)+", data, "+t.intact(table, "")+" FROM "+table+" WHERE "+where, args...).Scan(&id, &data, &intact)
	if err == nil && !intact {
		err = corruptRow(table, id)
	}
	return data, err
}

// Scan calls fn with the id and data of every row of table matching where
// (SQL after WHERE; "" for all rows), in the order the clause gives.
func (t *Tx) Scan(table, where string, args []any, fn func(id string, data []byte) error) error {
	key := "id"
	if _, ok := appended[table]; ok {
		key = "n"
	}
	q := `SELECT ` + key + `, data, ` + t.intact(table, "") + ` FROM ` + table
	if where != "" {
		q += ` WHERE ` + where
	}
	rows, err := t.tx.Query(q, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var data []byte
		var intact bool
		if err := rows.Scan(&id, &data, &intact); err != nil {
			return err
		}
		if !intact {
			return corruptRow(table, id)
		}
		if err := fn(id, data); err != nil {
			return err
		}
	}
	return rows.Err()
}

// Count returns the number of rows of table matching where.
func (t *Tx) Count(table, where string, args ...any) (int, error) {
	q := `SELECT COUNT(*) FROM ` + table
	if where != "" {
		q += ` WHERE ` + where
	}
	var n int
	return n, t.tx.QueryRow(q, args...).Scan(&n)
}

func prefixed(names []string) string {
	s := ""
	for _, n := range names {
		s += ", " + n
	}
	return s
}
