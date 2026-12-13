// Package shared drives the queue's embedded Raft group.
package shared

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"mycelium/v7/internal/command"
	"os"
	"strconv"

	"mycelium/v7/internal/memberfs"
	"mycelium/v7/store"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	_ "modernc.org/sqlite"
)

// The sealed initial configuration occupies index 1, term 1. A restart
// must find the original identity and hard state, never bootstrap new votes.
const Genesis = 1

// Bound both the in-memory bootstrap and recovery from disk. Each uint64
// uses at most ten varint bytes plus a tag, including unpacked protobufs.
const (
	maxMembers        = 256
	maxConfigBytes    = maxMembers * 11
	maxHardStateBytes = 3 * 11
)

func validateConfig(id store.ReplicaID, conf pb.ConfState) error {
	if err := id.Validate(); err != nil {
		return err
	}
	return validateMembership(id.Member, conf)
}

func validateMembership(member uint64, conf pb.ConfState) error {
	if len(conf.Voters) != 3 || len(conf.Learners) > maxMembers-3 ||
		len(conf.VotersOutgoing)+len(conf.LearnersNext) != 0 || conf.AutoLeave {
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
	if member != 0 && !seen[member] {
		return errors.New("shared: local member absent")
	}
	return nil
}

var ErrInvalidBootstrap = errors.New("shared: invalid durable bootstrap")

// The bootstrap contains only two tables and a single member row. Build
// it in memory so SQLite never has to reopen a staged pathname or sidecar.
func initializeLog(id store.ReplicaID, conf pb.ConfState, custody string) ([]byte, error) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`CREATE TABLE member(cluster TEXT NOT NULL, id TEXT NOT NULL,
		generation TEXT NOT NULL, manifest BLOB NOT NULL, sealed_seq INTEGER NOT NULL, config BLOB, hard BLOB, custody TEXT NOT NULL);
		CREATE TABLE entries(idx INTEGER PRIMARY KEY CHECK(idx>1), term INTEGER NOT NULL CHECK(term>0), data BLOB)`); err != nil {
		return nil, err
	}
	config, err := conf.Marshal()
	if err != nil {
		return nil, err
	}
	hard, err := (&pb.HardState{Term: 1, Commit: Genesis}).Marshal()
	if err != nil {
		return nil, err
	}
	if _, err := tx.Exec("INSERT INTO member VALUES(?,?,?,?,?,?,?,?)", id.Cluster,
		strconv.FormatUint(id.Member, 10), id.Generation, id.Manifest[:], id.SealedSeq, config, hard, custody); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	var data []byte
	err = conn.Raw(func(raw any) error {
		var err error
		data, err = raw.(interface{ Serialize() ([]byte, error) }).Serialize()
		return err
	})
	if err == nil && len(data) == 0 {
		return nil, ErrInvalidBootstrap
	}
	return data, err
}

// logStore serves raft.Storage directly from SQLite, keeping only the tip
// and fixed membership in memory. Only the RawNode owner accesses it.
type logStore struct {
	segments *segments
	db       *sql.DB
	hard     pb.HardState
	conf     pb.ConfState
	last     uint64
}

func openLogAt(root *os.Root, name string, id store.ReplicaID) (*logStore, error) {
	if err := id.Validate(); err != nil {
		return nil, errors.Join(ErrInvalidBootstrap, err)
	}
	db, custody, err := store.OpenRaftLog(root, name)
	if err != nil {
		return nil, errors.Join(ErrInvalidBootstrap, err)
	}
	s := &logStore{db: db}
	if err := s.load(id, custody); err != nil {
		return nil, errors.Join(ErrInvalidBootstrap, err, db.Close())
	}
	return s, nil
}

func (s *logStore) load(id store.ReplicaID, custody string) error {
	var config, hard []byte
	var original bool
	if err := s.db.QueryRow(`SELECT config,hard,custody=? FROM member
		WHERE cluster=? AND id=? AND generation=? AND manifest=? AND sealed_seq=?
		AND typeof(config)='blob' AND length(config)<=? AND typeof(hard)='blob' AND length(hard)<=?`,
		custody, id.Cluster, strconv.FormatUint(id.Member, 10), id.Generation, id.Manifest[:], id.SealedSeq,
		maxConfigBytes, maxHardStateBytes).Scan(&config, &hard, &original); err != nil {
		return fmt.Errorf("shared: cannot recover matching bootstrap identity: %w", err)
	}
	if !original {
		return memberfs.CopyHold("log")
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

// enableSegments runs before RawNode construction. A missing or damaged
// segment fences the member even when the affected suffix is uncommitted.
func (s *logStore) enableSegments(root *os.Root) error {
	files := &segments{root: root}
	first, err := s.FirstIndex()
	if err != nil {
		return err
	}
	for index := first; index <= s.last; index++ {
		entries, err := s.Entries(index, index+1, 0)
		if err != nil {
			return err
		}
		entry := entries[0]
		if entry.Type != pb.EntryNormal || len(entry.Data) == 0 {
			continue
		}
		pin, err := files.pin(entry.Data)
		if err != nil {
			return err
		}
		_, facts, err := pin.decode(io.Discard, entry.Data)
		if err := errors.Join(err, pin.Close()); err != nil {
			return err
		}
		if facts.Index != index || facts.Term != entry.Term || facts.Steps == 0 {
			return command.ErrIntegrity
		}
	}
	s.segments = files
	return nil
}

func (s *logStore) persist(rd raft.Ready) error {
	if !raft.IsEmptySnap(rd.Snapshot) {
		return errors.New("shared: snapshot installation unavailable")
	}
	if len(rd.Entries) == 0 && raft.IsEmptyHardState(rd.HardState) {
		return nil
	}
	if s.segments != nil {
		for _, entry := range rd.Entries {
			if entry.Type != pb.EntryNormal || len(entry.Data) == 0 {
				continue
			}
			_, facts, err := command.Inspect(entry.Data)
			if err != nil || facts.Index != entry.Index || facts.Term != entry.Term || facts.Steps == 0 {
				return command.ErrIntegrity
			}
			pin, err := s.segments.pin(entry.Data)
			if err != nil {
				return err
			}
			defer pin.Close()
		}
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
