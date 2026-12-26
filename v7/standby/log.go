package standby

import (
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"net/url"

	"github.com/hashicorp/raft"

	"mycelium/v7/internal/quietsql"
)

// raftLog keeps the replicated log and this member's vote in a SQLite file of
// its own. A call returns once its change is synced, with one sync for each
// batch.
type raftLog struct{ db *sql.DB }

func openLog(path string) (*raftLog, error) {
	u := url.URL{Scheme: "file", Path: path, RawQuery: "_pragma=page_size(16384)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)" +
		"&_pragma=fullfsync(ON)&_pragma=checkpoint_fullfsync(ON)&_pragma=busy_timeout(10000)&_txlock=immediate"}
	db := quietsql.Open(u.String())
	l := &raftLog{db}
	_, err := db.Exec("CREATE TABLE IF NOT EXISTS log(i INTEGER PRIMARY KEY, term INTEGER NOT NULL, kind INTEGER NOT NULL, data BLOB NOT NULL) STRICT;" +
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

func (l *raftLog) GetLog(i uint64, out *raft.Log) error {
	*out = raft.Log{Index: i}
	err := l.db.QueryRow("SELECT term, kind, data FROM log WHERE i=?", i).Scan(&out.Term, &out.Type, &out.Data)
	if errors.Is(err, sql.ErrNoRows) {
		return raft.ErrLogNotFound
	}
	return err
}

func (l *raftLog) StoreLog(e *raft.Log) error { return l.StoreLogs([]*raft.Log{e}) }

func (l *raftLog) StoreLogs(logs []*raft.Log) error {
	tx, err := l.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	put, err := tx.Prepare("INSERT OR REPLACE INTO log VALUES(?,?,?,?)")
	if err != nil {
		return err
	}
	defer put.Close()
	for _, e := range logs {
		data := e.Data
		if data == nil {
			data = []byte{}
		}
		if _, err := put.Exec(e.Index, e.Term, e.Type, data); err != nil {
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
