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
	"flag"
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
	// The next release sets these once no job holds its environment's files
	// itself (#4164). This one's jobs do, so it must look at them all again.
	out = append(out, `DROP INDEX IF EXISTS jobs_environment`, `DELETE FROM meta WHERE key='environments'`)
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

// columns lists the columns of a table that carries checksums.
func columns(table string) []string {
	if names, ok := keyed[table]; ok {
		return append([]string{"id", "data"}, names...)
	}
	if names, ok := appended[table]; ok {
		return append([]string{"data"}, names...) // n aliases rowid
	}
	switch table {
	case manifests:
		return []string{"id", "data"}
	case "meta":
		return []string{"key", "value"}
	case "changes":
		return []string{"seq", "n", "at", "tbl", "id", "op", "data"}
	}
	return nil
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
	claim *Claim // released by Close, unless the caller holds it

	path     string
	marks    string    // beside this path are the notes on what checks found
	shipping *Shipping // nil unless other machines stand by
	seal     *Seal     // nil for a plain file
	tail     walTail
	held     *sql.Tx // see hold
	version  int64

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

	copying sync.RWMutex // a backup reads the open database, so Close waits for it
}

// Open opens or creates the database at path. It refuses a database another
// process has open. Every read checks the rows it meets. A full check takes
// seconds for each GiB, so it runs beside the queue, unless it or a backup's
// check passed lately, and closes Damaged if it finds something. Only after a
// crash, or once damage was found, does a check come before serving. A file that
// failed one is refused without another until it changes or an hour has passed.
func Open(path string, clock contract.Clock) (*DB, error) {
	c, err := Take(path)
	if err != nil {
		return nil, err
	}
	d, err := c.Open(clock, nil)
	if err != nil {
		return nil, errors.Join(err, c.Close())
	}
	d.claim = c
	return d, nil
}

// Open is the function Open under a claim the caller keeps until the database
// is closed. A shipped queue needs s, and a plain one takes none.
func (c *Claim) Open(clock contract.Clock, s *Shipping) (*DB, error) {
	if s != nil {
		return c.openShipped(clock, s)
	}
	if shipped, err := c.Shipped(); err != nil {
		return nil, err
	} else if shipped {
		return nil, errShipped
	}
	const next = "%w. Restore it from a backup"
	if err := refuseAgain(c.path); err != nil {
		return nil, fmt.Errorf(next, err)
	}
	d, err := openLocked(c.path, c.path, clock, nil)
	if err = Corrupt(err); err != nil {
		if errors.Is(err, ErrCorrupt) {
			err = fmt.Errorf(next, errors.Join(err, recordRefusal(c.path, err)))
		}
		return nil, err
	}
	return d, nil
}

func (c *Claim) openShipped(clock contract.Clock, s *Shipping) (*DB, error) {
	d, err := openLocked(s.File, c.notes(), clock, s)
	if err = Corrupt(err); errors.Is(err, ErrCorrupt) {
		err = errors.Join(err, recordDamage(c.notes(), err))
	}
	return d, err
}

// openLocked opens the database file at path. What is known about it is beside
// marks.
func openLocked(path, marks string, clock contract.Clock, s *Shipping) (*DB, error) {
	name, err := sqlitePath(path)
	if err != nil {
		return nil, err
	}
	// SQLite would let everyone read a database it creates.
	if err := createPrivate(path); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	seal, err := sealOf(path) // SQLite hasn't opened it yet
	if err != nil {
		return nil, err
	}
	ctx, stop := context.WithCancel(context.Background())
	suspect, err := pendingWAL(path)
	if err == nil && suspect {
		err = recordCrash(marks)
	} else if err == nil {
		suspect, err = exists(marks + uncleanSuffix) // no check has passed since
	}
	if err != nil {
		stop()
		return nil, err
	}
	var unproven error
	if s == nil {
		_, unproven = shrink(ctx, path)
	}
	if err := unproven; err != nil {
		log.Printf("queue: the database keeps its size: %v", err)
		if errors.Is(err, ErrCorrupt) {
			if failed := recordDamage(marks, err); failed != nil {
				stop()
				return nil, errors.Join(err, failed)
			}
		}
	}
	d := &DB{clock: clock, path: path, marks: marks, shipping: s, seal: seal,
		ctx: ctx, stop: stop, tail: walTail{seal: seal}, committed: make(chan struct{}, 1), damaged: make(chan struct{})}
	if err := d.connect(name); err != nil {
		d.Close()
		return nil, err
	}
	d.background.Add(1)
	go d.checkpoint(ctx, name)
	checked, err := d.checkOpened(ctx, suspect)
	if err != nil {
		d.Close()
		return nil, err
	}
	replaced, err := exists(marks + keptSuffix)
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

func sqlitePath(path string) (string, error) {
	path, err := filepath.Abs(path) // SQLite takes file:NAME for a host
	if path = filepath.ToSlash(path); !strings.HasPrefix(path, "/") {
		path = "/" + path // SQLite expects file:///C:/..., not file://C:...
	}
	return path, err
}

func createSchema(tx *sql.Tx) error {
	if err := addChecksums(tx); err != nil {
		return err
	}
	for _, stmt := range schema() {
		if _, err := tx.Exec(stmt); err != nil {
			return err
		}
	}
	return nil
}

func sqliteDSN(seal *Seal, path, query string) string {
	if seal != nil { // SQLite must sort in memory then
		query += "&vfs=" + seal.vfs + "&_pragma=temp_store(MEMORY)"
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: query + "&_pragma=busy_timeout(10000)"}
	return u.String()
}

var noPowerCuts atomic.Bool

// NoPowerCuts has each database this test program opens from now on leave its
// commits to the system, which keeps them if the program dies but not if the
// power goes. Waiting for the disk took most of a queue test's time.
func NoPowerCuts(on bool) {
	if flag.Lookup("test.run") == nil {
		panic("store: NoPowerCuts outside a test")
	}
	noPowerCuts.Store(on)
}

// syncs is SQLite's setting. A shipped database is made anew at each start.
func (d *DB) syncs() string {
	if d.shipping != nil || noPowerCuts.Load() {
		return "OFF"
	}
	return "FULL"
}

// connect opens the database, and brings its tables up to date as the first
// change of the run.
func (d *DB) connect(name string) error {
	// See DB.checkpoint for wal_autocheckpoint.
	//
	// Any connection that reads while a commit lands can take SQLite's
	// writer lock for a moment, to read the WAL's index again. SQLite
	// waits for it only at the start of a transaction: one that has read
	// before its first write fails at once. Hence immediate.
	d.w = quietsql.Open(sqliteDSN(d.seal, name, "mode=rwc&_pragma=journal_mode(WAL)&_pragma=synchronous("+d.syncs()+")&_pragma=wal_autocheckpoint(0)&_txlock=immediate"))
	d.w.SetMaxOpenConns(1)
	d.r = quietsql.Open(sqliteDSN(d.seal, name, "mode=ro&_pragma=query_only(1)"))
	if err := d.hold(); err != nil {
		return err
	}
	tx, err := d.begin()
	if err != nil {
		return fmt.Errorf("store schema: %w", err)
	}
	// One commit, so a fresh database pays one sync rather than one per statement.
	if err = createSchema(tx); err == nil {
		if err = tx.QueryRow(`SELECT value FROM meta WHERE key='seq'`).Scan(&d.seq); errors.Is(err, sql.ErrNoRows) {
			err = nil
		}
	}
	if err != nil {
		tx.Rollback()
	} else {
		err = d.commit(tx, 0)
	}
	if err != nil {
		return fmt.Errorf("store schema: %w", err)
	}
	return nil
}

func (d *DB) Close() error {
	if d.stop != nil {
		d.stop() // first: a backup holds copying
	}
	d.copying.Lock()
	defer d.copying.Unlock()
	d.background.Wait()
	var err error
	if d.shipping != nil { // the next start has only what the log has
		d.wmu.Lock()
		defer d.wmu.Unlock()
		err = d.shipping.Settle()()
	}
	if d.held != nil {
		err = errors.Join(err, d.held.Rollback())
		d.held = nil
	}
	err = errors.Join(err, d.r.Close(), d.w.Close())
	if d.tail.f != nil {
		err = errors.Join(err, d.tail.f.Close())
	}
	if d.claim != nil {
		err = errors.Join(err, d.claim.Close())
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
	return d.check(fn(&Tx{tx: tx}))
}

// Write runs fn in one transaction. Its changes become one commit with the
// next sequence number; a write with no changes commits nothing new and
// returns the current sequence.
func (d *DB) Write(fn func(*Tx) error) (uint64, error) {
	seq, err := d.write(fn)
	return seq, d.check(err)
}

func (d *DB) write(fn func(*Tx) error) (seq uint64, err error) {
	if err := d.usable(); err != nil {
		return 0, err
	}
	d.wmu.Lock()
	defer d.wmu.Unlock()
	tx, err := d.begin()
	if err != nil {
		return 0, err
	}
	defer func() {
		if failed := d.rollback(tx); failed != nil {
			seq, err = 0, errors.Join(err, failed)
		}
	}()
	t := &Tx{tx: tx, write: true}
	if err := fn(t); err != nil {
		return 0, err
	}
	if len(t.changes) == 0 {
		return d.seq, d.commit(tx, 0) // expiry changes rows without an event
	}
	c := Commit{Seq: d.seq + 1, At: d.clock.Now().UTC(), Changes: t.changes}
	if err := t.record(c); err != nil {
		return 0, err
	}
	if err := d.commit(tx, c.Seq); err != nil {
		return 0, err
	}
	d.seq = c.Seq
	for _, fn := range d.subs {
		fn(c)
	}
	select {
	case d.committed <- struct{}{}:
	default: // the checkpoint already has work
	}
	return c.Seq, nil
}

func (t *Tx) record(c Commit) error {
	for n, ch := range c.Changes {
		if _, err := t.insert(`INSERT INTO changes(seq, n, at, tbl, id, op, data) VALUES(?,?,?,?,?,?,?)`, c.Seq, n, c.At.UnixNano(), ch.Table, ch.ID, ch.Op, []byte(ch.Data)); err != nil {
			return err
		}
	}
	_, err := t.insert(`INSERT INTO meta(key, value) VALUES('seq', ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value`, c.Seq)
	return err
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
		err := d.r.QueryRowContext(ctx, `SELECT seq,n,at,tbl,id,op,data,`+(&Tx{}).intact("changes", "")+` FROM changes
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

// LastAt is when the last recorded decision was, or a time long past without one.
func (t *Tx) LastAt() (time.Time, error) {
	var at int64
	err := t.tx.QueryRow("SELECT at FROM changes ORDER BY seq DESC LIMIT 1").Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return time.Unix(0, at), err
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

// Prune removes the oldest changes before before, at most limit rows. A commit
// larger than limit goes over several calls, so no write is longer than
// limit rows.
func (d *DB) Prune(before time.Time, limit int) (int64, error) {
	var n int64
	_, err := d.Write(func(t *Tx) (err error) {
		n, err = t.Prune(before, limit)
		return err
	})
	return n, err
}

// Prune follows the (at, seq)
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
	tx      *sql.Tx
	write   bool
	changes []Change

	manifests    map[string]*contract.SharedFiles
	environments map[string]map[string][]byte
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
		n, err := t.affected(update, data, id, cols[0], cols[1])
		if err != nil {
			return err
		}
		if n != 0 {
			t.changes = append(t.changes, Change{Table: table, ID: id, Op: "put", Data: changeData(v)})
			return nil
		}
	}
	set := "data=excluded.data"
	marks := "?,?"
	for _, n := range names {
		set += ", " + n + "=excluded." + n
		marks += ",?"
	}
	q := fmt.Sprintf(`INSERT INTO %s(id, data%s) VALUES(%s) ON CONFLICT(id) DO UPDATE SET %s`, table, prefixed(names), marks, set)
	if _, err := t.insert(q, append([]any{id, data}, cols...)...); err != nil {
		return err
	}
	t.changes = append(t.changes, Change{Table: table, ID: id, Op: "put", Data: changeData(v)})
	return nil
}

// changeData is what the change log keeps of a row: what its event says.
func changeData(v any) json.RawMessage {
	var said any
	switch v := v.(type) {
	case Job:
		return changeData(&v)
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
		t.changes = append(t.changes, Change{Table: table, ID: id, Op: "delete"})
		return nil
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
	n, err := t.insert(fmt.Sprintf(`INSERT INTO %s(data%s) VALUES(%s)`, table, prefixed(names), marks), append([]any{data}, cols...)...)
	if err != nil {
		return 0, err
	}
	t.changes = append(t.changes, Change{Table: table, ID: fmt.Sprint(n), Op: "append", Data: changeData(v)})
	return n, nil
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
		t.changes = append(t.changes, Change{Table: table, ID: "*", Op: "delete"})
		return n, nil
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
	if err != nil {
		return data, err
	}
	return data, nil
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

func (t *Tx) insert(stmt string, args ...any) (int64, error) {
	res, err := t.tx.Exec(stmt, args...)
	if err != nil {
		return 0, err
	}
	return res.LastInsertId()
}

func (t *Tx) affected(stmt string, args ...any) (int64, error) {
	res, err := t.tx.Exec(stmt, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

func (t *Tx) remove(table, where string, args ...any) (int64, error) {
	return t.affected("DELETE FROM "+table+" WHERE "+where, args...)
}

func prefixed(names []string) string {
	s := ""
	for _, n := range names {
		s += ", " + n
	}
	return s
}

// OpenReader opens a queue database for looking only. Another process may run
// the queue meanwhile.
func OpenReader(path string) (*sql.DB, error) {
	seal, err := sealOf(path)
	if err != nil {
		return nil, err
	}
	name, err := sqlitePath(path)
	if err != nil {
		return nil, err
	}
	return sql.Open("sqlite", sqliteDSN(seal, name, "mode=ro")) // a look may be interrupted
}
