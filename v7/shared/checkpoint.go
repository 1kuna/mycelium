package shared

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

// A snapshot's Raft metadata travels on the authenticated control lane.
// Only its immutable page stream travels on the bulk lane. Retain the
// trusted boundary in the log through interrupted installation and restart.
func checkpointRoot(snap pb.Snapshot) (paged.Root, error) {
	var root paged.Root
	m := snap.Metadata
	if err := verifyMembership(m.ConfState, m.Index); err != nil {
		return root, err
	}
	if len(snap.Data) != binary.Size(root) {
		return root, paged.ErrCorrupt
	}
	if _, err := binary.Decode(snap.Data, binary.BigEndian, &root); err != nil {
		return root, err
	}
	if root.Index != m.Index || root.Term != m.Term || m.Index < Genesis || m.Term == 0 || root.Version != paged.Format {
		return root, paged.ErrBase
	}
	return root, nil
}

func checkpointName(snap pb.Snapshot) string {
	return "checkpoint-" + segmentName(snap.Data)
}

func (s *logStore) recoverCheckpoint() error {
	var exists bool
	if err := s.db.QueryRow("SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='checkpoint')").Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return nil
	}
	var raw []byte
	if err := s.db.QueryRow("SELECT snapshot FROM checkpoint WHERE id=1 AND length(snapshot)<=?", maxConfigBytes*3+1024).Scan(&raw); err != nil {
		return err
	}
	if err := s.checkpoint.Unmarshal(raw); err != nil {
		return err
	}
	root, err := checkpointRoot(s.checkpoint)
	if err != nil || root.Index > s.hard.Commit || root.Term > s.hard.Term {
		return errors.Join(err, paged.ErrBase)
	}
	return nil
}

func (s *logStore) boundary() (uint64, uint64) {
	if raft.IsEmptySnap(s.checkpoint) {
		return Genesis, 1
	}
	return s.checkpoint.Metadata.Index, s.checkpoint.Metadata.Term
}

// A local checkpoint must match the descriptor in the committed log.
// Empty barriers advance the term and position only.
func (s *logStore) matchCommitted(root paged.Root) error {
	floor, _ := s.boundary()
	if root.Index > s.hard.Commit || root.Index < floor {
		return paged.ErrBase
	}
	term, err := s.Term(root.Index)
	if err != nil || term != root.Term {
		return errors.Join(err, paged.ErrBase)
	}
	for index := root.Index; index > floor; index-- {
		entries, err := s.Entries(index, index+1, 0)
		if err != nil {
			return err
		}
		e := entries[0]
		if e.Type == pb.EntryNormal && len(e.Data) == 0 {
			continue
		}
		if e.Type == pb.EntryConfChangeV2 {
			return s.matchMembership(index, root)
		}
		_, f, err := command.Inspect(e.Data)
		if err != nil || f.Index != index || f.Term != e.Term || f.ResultRoot != root.Digest || f.Sequence+1 != root.Sequence {
			return errors.Join(err, paged.ErrBase)
		}
		return nil
	}
	if floor == Genesis {
		return s.matchMembership(Genesis, root)
	}
	previous, err := checkpointRoot(s.checkpoint)
	if err != nil || previous.Digest != root.Digest || previous.Sequence != root.Sequence || previous.Cluster != root.Cluster {
		return paged.ErrBase
	}
	return nil
}

// The owner invokes this only after the checkpoint file and directory
// have synced and the complete stream has been verified independently.
func (s *logStore) recordCheckpoint(snap pb.Snapshot, hard pb.HardState, incoming bool) error {
	root, err := checkpointRoot(snap)
	if err != nil {
		return err
	}
	floor, _ := s.boundary()
	if root.Index <= floor || hard.Term < s.hard.Term || hard.Commit < s.hard.Commit ||
		hard.Term == s.hard.Term && s.hard.Vote != 0 && hard.Vote != s.hard.Vote {
		return paged.ErrBase
	}
	if incoming {
		if root.Index <= s.hard.Commit || hard.Commit != root.Index || hard.Term < root.Term {
			return paged.ErrBase
		}
	} else if hard != s.hard {
		return paged.ErrBase
	} else if err := s.matchCommitted(root); err != nil {
		return err
	}
	raw, err := snap.Marshal()
	if err != nil {
		return err
	}
	h, err := hard.Marshal()
	if err != nil {
		return err
	}
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec("CREATE TABLE IF NOT EXISTS checkpoint(id INTEGER PRIMARY KEY CHECK(id=1), snapshot BLOB NOT NULL)"); err != nil {
		return err
	}
	if _, err := tx.Exec("INSERT OR REPLACE INTO checkpoint VALUES(1,?)", raw); err != nil {
		return err
	}
	if _, err := tx.Exec("DELETE FROM entries WHERE idx<=? OR ?", root.Index, incoming); err != nil {
		return err
	}
	if err := resolveStaging(tx, hard.Commit); err != nil {
		return err
	}
	if _, err := tx.Exec("UPDATE member SET hard=?", h); err != nil {
		return err
	}
	if !raft.IsEmptySnap(s.checkpoint) {
		if _, err := tx.Exec("INSERT OR IGNORE INTO obsolete VALUES(?)", checkpointName(s.checkpoint)); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.checkpoint, s.hard = snap, hard
	if incoming {
		s.last = root.Index
	}
	return nil
}

func (s *logStore) resumeInstall(ctx context.Context, data *paged.Store) error {
	if raft.IsEmptySnap(s.checkpoint) {
		return nil
	}
	root, err := checkpointRoot(s.checkpoint)
	if err != nil {
		return err
	}
	current := data.Current()
	if current.Cluster != root.Cluster {
		return paged.ErrBase
	}
	if current.Index > root.Index || current == root {
		return nil
	}
	if current.Index == root.Index {
		return paged.ErrCorrupt
	}
	f, err := s.segments.root.Open(checkpointName(s.checkpoint))
	if err != nil {
		return err
	}
	defer f.Close()
	return data.InstallCommitted(ctx, f, root)
}

// installCheckpoint runs with the member fenced. The sender's committed
// boundary is authenticated separately from the file stream. Record the
// hard state only after both the stream and the private generation verify.
func (s *logStore) installCheckpoint(ctx context.Context, data *paged.Store, rd raft.Ready, expected paged.Root, src io.Reader) error {
	snap := rd.Snapshot
	root, err := checkpointRoot(snap)
	if err != nil || root != expected || root.Cluster != data.Current().Cluster || len(rd.Entries) != 0 || root.Index <= s.hard.Commit {
		return errors.Join(err, paged.ErrBase)
	}
	dir := s.segments.root
	name := checkpointName(snap)
	stage := name + ".pending"
	if err := dir.Remove(stage); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := dir.OpenFile(stage, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer dir.Remove(stage)
	defer f.Close()
	return data.InstallRaft(ctx, io.TeeReader(src, f), expected, func(v *paged.View) error {
		conf, err := s.membershipAt(v)
		if err != nil {
			return err
		}
		if err := snap.Metadata.ConfState.Equivalent(conf); err != nil {
			return err
		}
		if err := f.Sync(); err != nil {
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
		if err := dir.Rename(stage, name); err != nil {
			return err
		}
		if err := (logStage{root: dir}).syncParent((*os.File).Sync); err != nil {
			return err
		}
		return s.recordCheckpoint(snap, rd.HardState, true)
	})
}

// Save verifies and syncs the file before returning. Pin that exact
// generation by name before the prefix can disappear from the log.
func (s *logStore) compact(ctx context.Context, data *paged.Store) error {
	snap, err := s.saveCheckpoint(ctx, data)
	if err != nil {
		return err
	}
	return s.recordCheckpoint(snap, s.hard, false)
}

func (s *logStore) saveCheckpoint(ctx context.Context, data *paged.Store) (pb.Snapshot, error) {
	dir := s.segments.root
	var conf pb.ConfState
	root, err := data.SaveBound(ctx, dir, func(v *paged.View) error {
		var err error
		conf, err = s.membershipAt(v)
		return err
	})
	if err != nil {
		return pb.Snapshot{}, err
	}
	raw, err := binary.Append(nil, binary.BigEndian, root)
	if err != nil {
		return pb.Snapshot{}, err
	}
	snap := pb.Snapshot{Data: raw, Metadata: pb.SnapshotMetadata{Index: root.Index, Term: root.Term, ConfState: conf}}
	if err := dir.Rename("snapshot.bin", checkpointName(snap)); err != nil {
		return pb.Snapshot{}, err
	}
	if err := (logStage{root: dir}).syncParent((*os.File).Sync); err != nil {
		return pb.Snapshot{}, err
	}
	return snap, nil
}

// repairCommitted runs only with the owner stopped. Raft ignores a
// MsgSnap at or below commit. Verify the peer's image against the
// recipient's own committed prefix and preserve its vote and log.
func (s *logStore) repairCommitted(ctx context.Context, data *paged.Store, snap pb.Snapshot, src io.Reader) error {
	expected, err := checkpointRoot(snap)
	if err != nil {
		return err
	}
	if err := s.conf.Equivalent(snap.Metadata.ConfState); err != nil {
		return err
	}
	if err := s.matchCommitted(expected); err != nil {
		return err
	}
	return data.InstallCommitted(ctx, src, expected)
}
