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
	"sync"
	"sync/atomic"

	"github.com/hashicorp/raft"
	"modernc.org/sqlite"

	"mycelium/v7/internal/quietsql"
	"mycelium/v7/store"
)

// raftLog keeps the replicated log and this member's vote in a SQLite file of
// its own. A call returns once its change is synced, with two syncs for each
// batch: the log's and the proof's.
type raftLog struct {
	db   *sql.DB
	base *baseStore

	mu    sync.Mutex
	now   record // of the last change
	voted []byte // the term of a vote that Set is about to write
	proof *proof // nil if the log is only read

	part atomic.Pointer[raft.Raft] // once this member takes part
}

// baseMark is the kind of an entry that only stands for the starting point.
const baseMark raft.LogType = 255

// openLog opens the log of q, or an empty one. It can't change before proven or
// begin.
func openLog(q *store.Claim) (*raftLog, error) {
	path := logPath(q)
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

func (l *raftLog) Close() error {
	err := l.db.Close()
	if l.proof != nil {
		err = errors.Join(err, l.proof.f.Close())
	}
	return err
}

// misread marks a value of another kind than was written. SQLite hands out what
// a damaged page holds.
func misread(err error) error {
	var native *sqlite.Error
	if err == nil || errors.Is(err, sql.ErrNoRows) || errors.As(err, &native) || errors.Is(err, store.ErrCorrupt) {
		return err
	}
	return fmt.Errorf("%w: %w", store.ErrCorrupt, err)
}

func (l *raftLog) end(which string) (i uint64, err error) {
	err = l.db.QueryRow("SELECT coalesce(" + which + "(i),0) FROM log").Scan(&i)
	return i, misread(err)
}

func (l *raftLog) FirstIndex() (uint64, error) { return l.end("min") }
func (l *raftLog) LastIndex() (uint64, error)  { return l.end("max") }

// prove reads the whole log, which must go on from the starting point without
// a gap. It returns the last entry that has pages for the file, or 0, and all
// the pages that these entries bring.
func (l *raftLog) prove(start base) (pages uint64, newer map[uint32]bool, err error) {
	last, old, err := l.old(&start.SnapshotMeta)
	if err != nil || old {
		return 0, nil, err // follow drops these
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
	err := misread(l.db.QueryRow("SELECT term, kind, data, sum FROM log WHERE i=?", i).Scan(&out.Term, &out.Type, &out.Data, &sum))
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

// clear drops every entry for the starting point at, but keeps the vote.
func (l *raftLog) clear(at *raft.SnapshotMeta) {
	l.change(func(tx *sql.Tx) error {
		if _, err := tx.Exec("DELETE FROM log"); err != nil {
			return err
		}
		return note(tx, at)
	})
}

// startKey is where the log keeps what raft must know of the starting point: its
// place and the members then. The log is of use without the copy, but not
// without that. The entries that follow the noted one are always here.
var startKey = []byte("Start")

func (l *raftLog) note(at *raft.SnapshotMeta) {
	l.change(func(tx *sql.Tx) error { return note(tx, at) })
}

func note(tx *sql.Tx, at *raft.SnapshotMeta) error {
	raw, err := json.Marshal(at)
	if err == nil {
		_, err = tx.Exec("INSERT OR REPLACE INTO stable VALUES(?,?)", startKey, binary.LittleEndian.AppendUint32(raw, pageSum(raw)))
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

// members is the newest list of them here and its entry, which raft doesn't
// tell: the Index of its GetConfiguration is always 0.
func (l *raftLog) members() ([]raft.Server, uint64, error) {
	servers, index, err := l.changed()
	if err != nil || index != 0 {
		return servers, index, err
	}
	at, err := l.noted()
	if err != nil || at == nil {
		return nil, 0, err
	}
	return at.Configuration.Servers, at.ConfigurationIndex, nil
}

// changed is what the last entry about members says, or 0 if none is kept.
func (l *raftLog) changed() ([]raft.Server, uint64, error) {
	var i uint64
	var e raft.Log
	err := l.db.QueryRow("SELECT i FROM log WHERE kind=? ORDER BY i DESC LIMIT 1", raft.LogConfiguration).Scan(&i)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, 0, nil
	}
	if err == nil {
		err = l.GetLog(i, &e)
	}
	if err != nil {
		return nil, 0, err
	}
	return raft.DecodeConfiguration(e.Data).Servers, i, nil
}

// has reports whether the log holds this very entry.
func (l *raftLog) has(i, term uint64) (bool, error) {
	was, err := l.term(i)
	return was != 0 && was == term, err
}

// term is that of an entry, or 0 without one.
func (l *raftLog) term(i uint64) (term uint64, err error) {
	err = l.db.QueryRow("SELECT coalesce(max(term), 0) FROM log WHERE i=?", i).Scan(&term)
	return term, misread(err)
}

// old reports a log that ends before the starting point, or went another way: a
// received copy replaced that just before a crash. A log that goes on after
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
	l.clear(at)
	return nil
}

func (l *raftLog) StoreLog(e *raft.Log) error { return l.StoreLogs([]*raft.Log{e}) }

func (l *raftLog) StoreLogs(logs []*raft.Log) error {
	l.change(func(tx *sql.Tx) error {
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
		return nil
	})
	for _, e := range slices.Backward(logs) {
		if e.Type == raft.LogConfiguration {
			orEnd(hint{Servers: raft.DecodeConfiguration(e.Data).Servers}.keep(l.base.queue))
			break
		}
	}
	return nil
}

func (l *raftLog) DeleteRange(first, last uint64) error {
	l.change(func(tx *sql.Tx) error {
		_, err := tx.Exec("DELETE FROM log WHERE i BETWEEN ? AND ?", first, last)
		return err
	})
	return nil
}

// Raft writes a vote's term and then for whom, in two calls. Both go to disk with
// the second: a crash in between would leave the new term beside the candidate of
// an earlier vote, whom raft would then elect without a look at their log.
var (
	voteTermKey = []byte("LastVoteTerm")
	voteForKey  = []byte("LastVoteCand")
)

func (l *raftLog) Set(k, v []byte) error {
	l.change(func(tx *sql.Tx) error {
		if bytes.Equal(k, voteForKey) {
			if _, err := tx.Exec("INSERT OR REPLACE INTO stable VALUES(?,?)", voteTermKey, l.voted); err != nil {
				return err
			}
		}
		_, err := tx.Exec("INSERT OR REPLACE INTO stable VALUES(?,?)", k, v)
		return err
	})
	return nil
}

// Get answers a missing key with nothing, as raft asks.
func (l *raftLog) Get(k []byte) (v []byte, err error) {
	err = l.db.QueryRow("SELECT v FROM stable WHERE k=?", k).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return v, misread(err)
}

func (l *raftLog) SetUint64(k []byte, v uint64) error {
	raw := binary.BigEndian.AppendUint64(nil, v)
	if bytes.Equal(k, voteTermKey) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.voted = raw
		return nil
	}
	return l.Set(k, raw)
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
