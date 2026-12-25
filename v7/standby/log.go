package standby

import (
	"bytes"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"net/url"
	"slices"
	"sync/atomic"

	"github.com/hashicorp/raft"

	"mycelium/v7/internal/quietsql"
	"mycelium/v7/store"
)

// raftLog keeps the replicated log and this member's vote in a SQLite file of
// its own. A call returns once its change is synced, with one sync for each
// batch.
type raftLog struct {
	db   *sql.DB
	base *baseStore
	part atomic.Pointer[raft.Raft] // once this member takes part
}

// baseMark is the kind of an entry that only stands for the starting point.
const baseMark raft.LogType = 255

func openLog(path string) (*raftLog, error) {
	u := url.URL{Scheme: "file", Path: path, RawQuery: "_pragma=page_size(16384)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)" +
		"&_pragma=fullfsync(ON)&_pragma=checkpoint_fullfsync(ON)&_pragma=busy_timeout(10000)&_txlock=immediate"}
	db := quietsql.Open(u.String())
	l := &raftLog{db: db}
	_, err := db.Exec("CREATE TABLE IF NOT EXISTS log(i INTEGER PRIMARY KEY, term INTEGER NOT NULL, kind INTEGER NOT NULL, data BLOB NOT NULL, sum INTEGER NOT NULL) STRICT;" +
		"CREATE TABLE IF NOT EXISTS stable(k BLOB PRIMARY KEY, v BLOB NOT NULL) STRICT, WITHOUT ROWID")
	if err != nil {
		return nil, errors.Join(fmt.Errorf("standby: open the log: %w", err), db.Close())
	}
	return l, nil
}

func (l *raftLog) Close() error { return l.db.Close() }

func (l *raftLog) end(which string) (i uint64, err error) {
	err = l.db.QueryRow("SELECT coalesce(" + which + "(i),0) FROM log").Scan(&i)
	return i, err
}

func (l *raftLog) FirstIndex() (uint64, error) { return l.end("min") }
func (l *raftLog) LastIndex() (uint64, error)  { return l.end("max") }

// prove reads the whole log, which must go on from the starting point without
// a gap. It returns the last entry that has pages for the file, or 0, and all
// the pages that these entries bring.
func (l *raftLog) prove(start base) (pages uint64, newer map[uint32]bool, err error) {
	term, err := l.GetUint64([]byte("CurrentTerm"))
	if err == nil && term < start.Term {
		err = fmt.Errorf("%w: this is not the log that belongs to this copy", store.ErrCorrupt)
	}
	last, old, failed := l.old(&start.SnapshotMeta)
	if err == nil && failed == nil && last == 0 {
		old, failed = l.elsewhere(&start.SnapshotMeta)
	}
	if err = errors.Join(err, failed); err != nil {
		return 0, nil, err
	}
	if old {
		if taking, err := l.Get(takingKey); err != nil || bytes.Equal(taking, place(&start.SnapshotMeta)) {
			return 0, nil, err // what a crash in take leaves, and follow puts right
		}
		return 0, nil, fmt.Errorf("%w: the log is older than this copy", store.ErrCorrupt)
	}
	newer = map[uint32]bool{}
	for i := start.Index + 1; i <= last; i++ {
		var e raft.Log
		if err := l.GetLog(i, &e); errors.Is(err, raft.ErrLogNotFound) {
			return 0, nil, fmt.Errorf("%w: entry %d of the log is missing", store.ErrCorrupt, i)
		} else if err != nil {
			return 0, nil, err
		}
		if e.Type == raft.LogCommand {
			pages = i
			p, _, err := decode(e.Data)
			if err != nil {
				return 0, nil, err
			}
			for _, no := range p.No {
				newer[no] = true
			}
		}
	}
	return pages, newer, nil
}

// entrySum is kept with each entry, which SQLite itself wouldn't check.
func entrySum(e *raft.Log) uint32 {
	head := binary.LittleEndian.AppendUint64(nil, e.Index)
	head = append(binary.LittleEndian.AppendUint64(head, e.Term), byte(e.Type))
	return crc32.Update(crc32.Checksum(head, castagnoli), castagnoli, e.Data)
}

func (l *raftLog) GetLog(i uint64, out *raft.Log) error {
	*out = raft.Log{Index: i}
	var sum uint32
	err := l.db.QueryRow("SELECT term, kind, data, sum FROM log WHERE i=?", i).Scan(&out.Term, &out.Type, &out.Data, &sum)
	if errors.Is(err, sql.ErrNoRows) {
		err = raft.ErrLogNotFound
		// A leader may ask a follower whether it has the entry its copy ends
		// with. Raft looks for that one only here, although the copy has it.
		if r := l.part.Load(); r != nil && r.State() == raft.Follower {
			if at, failed := l.base.at(); failed == nil && at != nil && at.Index == i {
				out.Term, out.Type = at.Term, baseMark
				return nil
			}
		}
	}
	if err == nil && sum != entrySum(out) {
		err = fmt.Errorf("%w: entry %d of the log is not what the queue wrote there", store.ErrCorrupt, i)
	}
	return err
}

// takingKey is there from before a received copy's starting point replaces the
// last one until the log follows. Only then is a log without the entries up to
// the starting point no sign of a disk that lost some or was put back.
var takingKey = []byte("Taking")

func place(at *raft.SnapshotMeta) []byte {
	return binary.BigEndian.AppendUint64(binary.BigEndian.AppendUint64(nil, at.Index), at.Term)
}

// elsewhere reports that a log without entries isn't the one that was emptied
// for this starting point, nor that of a queue that only begins.
func (l *raftLog) elsewhere(at *raft.SnapshotMeta) (bool, error) {
	noted, err := l.noted()
	if noted == nil {
		return at.Index > 1, err
	}
	return noted.Index != at.Index || noted.Term != at.Term, err
}

// clear drops every entry for the starting point at, but keeps the vote.
func (l *raftLog) clear(at *raft.SnapshotMeta) error {
	tx, err := l.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("DELETE FROM log"); err != nil {
		return err
	}
	if err := note(tx, at); err != nil {
		return err
	}
	return tx.Commit()
}

// startKey is where the log keeps what raft must know of the starting point: its
// place and the members then. The log is of use without the copy, but not
// without that. The entries that follow the noted one are always here.
var startKey = []byte("Start")

func (l *raftLog) note(at *raft.SnapshotMeta) error { return note(l.db, at) }

func note(db interface {
	Exec(string, ...any) (sql.Result, error)
}, at *raft.SnapshotMeta) error {
	raw, err := json.Marshal(at)
	if err == nil {
		_, err = db.Exec("INSERT OR REPLACE INTO stable VALUES(?,?)", startKey, binary.LittleEndian.AppendUint32(raw, pageSum(raw)))
	}
	if err == nil {
		_, err = db.Exec("DELETE FROM stable WHERE k=?", takingKey)
	}
	return err
}

// noted is nil before there was a starting point.
func (l *raftLog) noted() (*raft.SnapshotMeta, error) {
	raw, err := l.Get(startKey)
	if err != nil || raw == nil {
		return nil, err
	}
	end, at := len(raw)-4, &raft.SnapshotMeta{}
	if end < 0 || pageSum(raw[:end]) != binary.LittleEndian.Uint32(raw[end:]) {
		return nil, fmt.Errorf("%w: the log's note of where it begins is not what the queue wrote there", store.ErrCorrupt)
	}
	return at, json.Unmarshal(raw[:end], at)
}

// has reports whether the log holds this very entry.
func (l *raftLog) has(i, term uint64) (bool, error) {
	was, err := l.term(i)
	return was != 0 && was == term, err
}

// term is that of an entry, or 0 without one.
func (l *raftLog) term(i uint64) (term uint64, err error) {
	err = l.db.QueryRow("SELECT coalesce(max(term), 0) FROM log WHERE i=?", i).Scan(&term)
	return term, err
}

// old reports a log that is older than the starting point, or went another way.
// A log that goes on after
// the starting point isn't old, though an entry may be missing: what follows
// can be confirmed, and prove reports a gap.
func (l *raftLog) old(at *raft.SnapshotMeta) (last uint64, old bool, err error) {
	if last, err = l.LastIndex(); err != nil || last == 0 {
		return last, false, err
	}
	was, err := l.term(at.Index)
	return last, last < at.Index || was != 0 && was != at.Term, err
}

// follow drops an old log.
func (l *raftLog) follow(at *raft.SnapshotMeta) error {
	if at == nil {
		return nil
	}
	if _, old, err := l.old(at); err != nil || !old {
		return err
	}
	return l.clear(at)
}

func (l *raftLog) StoreLog(e *raft.Log) error { return l.StoreLogs([]*raft.Log{e}) }

func (l *raftLog) StoreLogs(logs []*raft.Log) error {
	if slices.ContainsFunc(logs, func(e *raft.Log) bool { return e.Type == baseMark }) {
		return errors.New("standby: a leader that lost its place sent no real entry")
	}
	tx, err := l.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	put, err := tx.Prepare("INSERT OR REPLACE INTO log VALUES(?,?,?,?,?)")
	if err != nil {
		return err
	}
	defer put.Close()
	for _, e := range logs {
		data := e.Data
		if data == nil {
			data = []byte{}
		}
		if _, err := put.Exec(e.Index, e.Term, e.Type, data, entrySum(e)); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (l *raftLog) DeleteRange(first, last uint64) error {
	_, err := l.db.Exec("DELETE FROM log WHERE i BETWEEN ? AND ?", first, last)
	return err
}

func (l *raftLog) Set(k, v []byte) error {
	_, err := l.db.Exec("INSERT OR REPLACE INTO stable VALUES(?,?)", k, v)
	return err
}

// Get answers a missing key with nothing, as raft asks.
func (l *raftLog) Get(k []byte) (v []byte, err error) {
	err = l.db.QueryRow("SELECT v FROM stable WHERE k=?", k).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return v, err
}

func (l *raftLog) SetUint64(k []byte, v uint64) error {
	return l.Set(k, binary.BigEndian.AppendUint64(nil, v))
}

func (l *raftLog) GetUint64(k []byte) (uint64, error) {
	v, err := l.Get(k)
	if err != nil || len(v) != 8 {
		return 0, err
	}
	return binary.BigEndian.Uint64(v), nil
}

// IsMonotonic has raft clear the log when a received copy replaces the
// database, so no gap is ever stored.
func (l *raftLog) IsMonotonic() bool { return true }
