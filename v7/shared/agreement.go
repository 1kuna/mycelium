package shared

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"slices"

	"go.etcd.io/raft/v3/quorum"
	pb "go.etcd.io/raft/v3/raftpb"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
)

// Confirmation is received on a mutually authenticated peer lane. The
// sender identity comes from that lane. The digest covers all fixed
// choices, input hash and framing, effects, root and exact step count.
type confirmation struct {
	Cluster     [16]byte
	Descriptor  [32]byte
	Term, Index uint64
}

func confirmationFor(cluster [16]byte, entry pb.Entry) confirmation {
	return confirmation{Cluster: cluster, Descriptor: sha256.Sum256(entry.Data), Term: entry.Term, Index: entry.Index}
}

type reservation struct {
	want       confirmation
	leader     uint64
	voters     quorum.JointConfig
	votes      map[uint64]bool
	descriptor []byte
	resolved   bool
}

func reservePosition(base paged.Root, leader, term uint64, conf pb.ConfState, descriptor []byte) (*reservation, error) {
	_, f, err := command.Inspect(descriptor)
	if err != nil {
		return nil, err
	}
	if f.BaseRoot != base.Digest || f.BaseIndex != base.Index || f.BaseTerm != base.Term || f.Sequence != base.Sequence ||
		f.Index != base.Index+1 || f.Term != term || term < base.Term || f.Steps == 0 || f.Verdict != 1 || !slices.Contains(conf.Voters, leader) {
		return nil, paged.ErrBase
	}
	r := &reservation{leader: leader, descriptor: bytes.Clone(descriptor), votes: make(map[uint64]bool),
		want: confirmationFor(base.Cluster, pb.Entry{Term: term, Index: f.Index, Data: descriptor})}
	for i, group := range [][]uint64{conf.Voters, conf.VotersOutgoing} {
		if len(group) == 0 && i == 1 {
			continue
		}
		if len(group) != 3 {
			return nil, ErrInvalidBootstrap
		}
		r.voters[i] = make(quorum.MajorityConfig)
		for _, member := range group {
			if member == 0 {
				return nil, ErrInvalidBootstrap
			}
			r.voters[i][member] = struct{}{}
		}
		if len(r.voters[i]) != len(group) {
			return nil, ErrInvalidBootstrap
		}
	}
	return r, nil
}

func (r *reservation) confirm(peer uint64, ack confirmation) error {
	if r.resolved || ack != r.want {
		return command.ErrIntegrity
	}
	if _, ok := r.voters.IDs()[peer]; !ok {
		return ErrUnavailable
	}
	r.votes[peer] = true
	return nil
}

// The owner excludes configuration changes until the reservation resolves.
// Any failed final check burns this position with a barrier or steps down.
func (r *reservation) propose(term, tip uint64, fence func() error, submit func([]byte) error) error {
	if r.resolved || term != r.want.Term || tip+1 != r.want.Index {
		return ErrUnavailable
	}
	if !r.votes[r.leader] || r.voters.VoteResult(r.votes) != quorum.VoteWon {
		return errors.New("shared: preparation lacks matching majority")
	}
	r.resolved = true
	if err := fence(); err != nil {
		return err
	}
	return submit(r.descriptor)
}
