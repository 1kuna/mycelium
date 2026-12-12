// Package shared drives the queue's embedded Raft group.
package shared

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"

	"mycelium/v7/localfs"
	"mycelium/v7/store"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	_ "modernc.org/sqlite"
)

// The sealed initial configuration occupies index 1, term 1. A restart
// must find the original identity and hard state, never bootstrap new votes.
const Genesis = 1

func validateConfig(id store.ReplicaID, conf pb.ConfState) error {
	if !id.Valid() || len(conf.Voters) != 3 || len(conf.VotersOutgoing)+len(conf.LearnersNext) != 0 || conf.AutoLeave {
		return errors.New("shared: invalid initial configuration")
	}
	seen := make(map[uint64]bool)
	for _, group := range [][]uint64{conf.Voters, conf.Learners} {
		for _, peer := range group {
			if peer == 0 || raft.IsLocalMsgTarget(peer) || seen[peer] {
				return errors.New("shared: invalid or duplicate member")
			}
			seen[peer] = true
		}
	}
	if !seen[id.Member] {
		return errors.New("shared: local member absent")
	}
	return nil
}

func openDB(path, journal string) (*sql.DB, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	name := filepath.ToSlash(abs)
	if name[0] != '/' {
		name = "/" + name
	}
	u := url.URL{Scheme: "file", Path: name, RawQuery: "mode=rw&_pragma=locking_mode(EXCLUSIVE)&_pragma=journal_mode(" + journal + ")&_pragma=synchronous(FULL)"}
	db, err := sql.Open("sqlite", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

var ErrInvalidBootstrap = errors.New("shared: invalid durable bootstrap")

// Bootstrap creates one new member's log. All members must be provisioned
// from the same manifest. A partial creation cannot be mistaken for a join.
func Bootstrap(path string, id store.ReplicaID, conf pb.ConfState) error {
	if err := validateConfig(id, conf); err != nil {
		return err
	}
	// A previous process may have left an uncommitted log and sidecars.
	// Never reopen them or replace an existing member's term and vote.
	dir, err := os.MkdirTemp(filepath.Dir(path), ".raft-")
	if err != nil {
		return err
	}
	defer os.Remove(dir)
	staged := filepath.Join(dir, "raft.db")
	f, err := os.OpenFile(staged, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer os.Remove(staged)
	err = initializeLog(staged, id, conf)
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := os.Link(staged, path); err != nil {
		return err
	}
	return localfs.SyncParent(path)
}

func initializeLog(path string, id store.ReplicaID, conf pb.ConfState) (err error) {
	// Publish a self-contained database. Only the active member uses WAL.
	db, err := openDB(path, "DELETE")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`CREATE TABLE member(cluster TEXT NOT NULL, id TEXT NOT NULL,
		generation TEXT NOT NULL, manifest BLOB NOT NULL, sealed_seq INTEGER NOT NULL, config BLOB, hard BLOB);
		CREATE TABLE entries(idx INTEGER PRIMARY KEY CHECK(idx>1), term INTEGER NOT NULL CHECK(term>0), data BLOB)`); err != nil {
		return err
	}
	config, err := conf.Marshal()
	if err != nil {
		return err
	}
	hard, err := (&pb.HardState{Term: 1, Commit: Genesis}).Marshal()
	if err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT INTO member VALUES(?,?,?,?,?,?,?)", id.Cluster,
		strconv.FormatUint(id.Member, 10), id.Generation, id.Manifest[:], id.SealedSeq, config, hard); err != nil {
		return err
	}
	return tx.Commit()
}

// logStore serves raft.Storage directly from SQLite, keeping only the tip
// and fixed membership in memory. Only the RawNode owner accesses it.
type logStore struct {
	db   *sql.DB
	hard pb.HardState
	conf pb.ConfState
	last uint64
}

func openLog(path string, id store.ReplicaID) (*logStore, error) {
	db, err := openDB(path, "WAL")
	if err != nil {
		return nil, err
	}
	s := &logStore{db: db}
	if err := s.load(id); err != nil {
		return nil, errors.Join(ErrInvalidBootstrap, err, db.Close())
	}
	return s, nil
}

func (s *logStore) load(id store.ReplicaID) error {
	var config, hard []byte
	if err := s.db.QueryRow(`SELECT config,hard FROM member
		WHERE cluster=? AND id=? AND generation=? AND manifest=? AND sealed_seq=?`,
		id.Cluster, strconv.FormatUint(id.Member, 10), id.Generation, id.Manifest[:], id.SealedSeq).Scan(&config, &hard); err != nil {
		return fmt.Errorf("shared: cannot recover matching bootstrap identity: %w", err)
	}
	if err := s.conf.Unmarshal(config); err != nil {
		return err
	}
	if err := validateConfig(id, s.conf); err != nil {
		return err
	}
	if err := s.hard.Unmarshal(hard); err != nil {
		return err
	}
	var count uint64
	if err := s.db.QueryRow("SELECT count(*),coalesce(max(idx),1) FROM entries").Scan(&count, &s.last); err != nil {
		return err
	}
	if s.hard.Term == 0 || s.hard.Commit < Genesis || s.hard.Commit > s.last || s.last != Genesis+count {
		return errors.New("shared: incomplete durable log")
	}
	return nil
}

func (s *logStore) InitialState() (pb.HardState, pb.ConfState, error) {
	return s.hard, s.conf, nil
}

func (s *logStore) FirstIndex() (uint64, error) { return Genesis + 1, nil }
func (s *logStore) LastIndex() (uint64, error)  { return s.last, nil }

// No log prefix is discarded until snapshot installation is supported.
func (s *logStore) Snapshot() (pb.Snapshot, error) {
	return pb.Snapshot{}, raft.ErrSnapshotTemporarilyUnavailable
}

func (s *logStore) Term(index uint64) (uint64, error) {
	switch {
	case index < Genesis:
		return 0, raft.ErrCompacted
	case index == Genesis:
		return 1, nil
	case index > s.last:
		return 0, raft.ErrUnavailable
	}
	var term uint64
	err := s.db.QueryRow("SELECT term FROM entries WHERE idx=?", index).Scan(&term)
	return term, err
}

func (s *logStore) Entries(lo, hi, maxSize uint64) ([]pb.Entry, error) {
	if lo <= Genesis {
		return nil, raft.ErrCompacted
	}
	if hi > s.last+1 || hi < lo {
		return nil, raft.ErrUnavailable
	}
	rows, err := s.db.Query("SELECT idx,term,data FROM entries WHERE idx>=? AND idx<? ORDER BY idx", lo, hi)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []pb.Entry
	var size uint64
	for rows.Next() {
		var e pb.Entry
		if err := rows.Scan(&e.Index, &e.Term, &e.Data); err != nil {
			return nil, err
		}
		if e.Index != lo+uint64(len(result)) {
			return nil, raft.ErrUnavailable
		}
		size += uint64(e.Size())
		if len(result) != 0 && size > maxSize {
			return result, nil
		}
		result = append(result, e)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if uint64(len(result)) != hi-lo {
		return nil, raft.ErrUnavailable
	}
	return result, nil
}

func (s *logStore) persist(rd raft.Ready) error {
	if !raft.IsEmptySnap(rd.Snapshot) {
		return errors.New("shared: snapshot installation unavailable")
	}
	if len(rd.Entries) == 0 && raft.IsEmptyHardState(rd.HardState) {
		return nil
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	last, hard := s.last, s.hard
	if len(rd.Entries) > 0 {
		first := rd.Entries[0].Index
		if first <= hard.Commit || first > last+1 {
			return fmt.Errorf("shared: illegal suffix at %d (committed %d, last %d)", first, hard.Commit, last)
		}
		if _, err := tx.Exec("DELETE FROM entries WHERE idx>=?", first); err != nil {
			return err
		}
		last = first - 1
		for _, e := range rd.Entries {
			if e.Index != last+1 || e.Type != pb.EntryNormal || e.Term == 0 {
				return errors.New("shared: invalid or unsupported log entry")
			}
			if _, err := tx.Exec("INSERT INTO entries VALUES(?,?,?)", e.Index, e.Term, e.Data); err != nil {
				return err
			}
			last = e.Index
		}
	}
	if !raft.IsEmptyHardState(rd.HardState) {
		hard = rd.HardState
		if hard.Commit < s.hard.Commit || hard.Commit > last || hard.Term < s.hard.Term ||
			hard.Term == s.hard.Term && s.hard.Vote != 0 && hard.Vote != s.hard.Vote {
			return errors.New("shared: invalid hard state")
		}
		data, err := hard.Marshal()
		if err != nil {
			return err
		}
		if _, err := tx.Exec("UPDATE member SET hard=?", data); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.last, s.hard = last, hard
	return nil
}
