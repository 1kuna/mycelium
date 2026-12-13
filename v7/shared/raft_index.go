package shared

import (
	"errors"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
)

// Raft's synchronous Storage calls run on the owner. Only the descriptor
// index lives there. Rebuild it from the verified suffix before joining.
type raftIndex struct {
	*raft.MemoryStorage
	initial pb.ConfState
}

const (
	descriptorLimit = 4096
	reservedEntries = 16
)

func (r *raftIndex) InitialState() (pb.HardState, pb.ConfState, error) {
	hard, _, err := r.MemoryStorage.InitialState()
	return hard, r.initial, err
}

func (r *raftIndex) Snapshot() (pb.Snapshot, error) {
	snap, err := r.MemoryStorage.Snapshot()
	if err == nil && snap.Metadata.Index == Genesis {
		return pb.Snapshot{}, raft.ErrSnapshotTemporarilyUnavailable
	}
	return snap, err
}

func recoverIndex(s *logStore) (*raftIndex, error) {
	floor, _ := s.boundary()
	if s.last-floor > descriptorLimit {
		return nil, ErrUnavailable
	}
	r := &raftIndex{MemoryStorage: raft.NewMemoryStorage(), initial: s.conf}
	snap := s.checkpoint
	if raft.IsEmptySnap(snap) {
		snap.Metadata = pb.SnapshotMetadata{Index: Genesis, Term: 1, ConfState: s.conf}
	}
	if err := r.ApplySnapshot(snap); err != nil {
		return nil, err
	}
	if err := r.SetHardState(s.hard); err != nil {
		return nil, err
	}
	for i := floor + 1; i <= s.last; {
		entries, err := s.Entries(i, min(i+64, s.last+1), maxDecisionBytes)
		if err != nil {
			return nil, err
		}
		if err := r.append(entries); err != nil {
			return nil, err
		}
		i += uint64(len(entries))
	}
	return r, nil
}

func (r *raftIndex) append(entries []pb.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	first, err := r.FirstIndex()
	if err != nil {
		return err
	}
	if entries[len(entries)-1].Index >= first+descriptorLimit {
		return ErrUnavailable
	}
	for _, entry := range entries {
		if entry.Type == pb.EntryNormal && len(entry.Data) > command.DescriptorSize() || len(entry.Data) > maxConfigBytes {
			return ErrFrameTooLarge
		}
	}
	return r.Append(entries)
}

func (r *raftIndex) admit(last uint64) bool {
	first, err := r.FirstIndex()
	return err == nil && last+1 < first+descriptorLimit-reservedEntries
}

func (r *raftIndex) covered(snap pb.Snapshot) error {
	if _, err := checkpointRoot(snap); err != nil {
		return err
	}
	m := snap.Metadata
	made, err := r.CreateSnapshot(m.Index, &m.ConfState, snap.Data)
	if err != nil || made.Metadata.Term != m.Term {
		return errors.Join(err, command.ErrIntegrity)
	}
	return r.Compact(m.Index)
}
