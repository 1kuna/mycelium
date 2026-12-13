package shared

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"slices"

	"go.etcd.io/raft/v3"

	"go.etcd.io/raft/v3/confchange"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"

	"mycelium/v7/internal/paged"
)

var membershipKey = paged.Key{Space: paged.Configuration, Owner: 4}

func verifyMembership(conf pb.ConfState, index uint64) error {
	if len(conf.Voters) != 3 || len(conf.VotersOutgoing) != 0 && len(conf.VotersOutgoing) != 3 ||
		len(conf.Voters)+len(conf.Learners)+len(conf.LearnersNext) > maxMembers || conf.Size() > maxConfigBytes*3 {
		return ErrInvalidBootstrap
	}
	for _, ids := range [][]uint64{conf.Voters, conf.Learners, conf.VotersOutgoing, conf.LearnersNext} {
		for _, peer := range ids {
			if peer == 0 || raft.IsLocalMsgTarget(peer) {
				return ErrInvalidBootstrap
			}
		}
	}
	tr := tracker.MakeProgressTracker(16, maxDecisionBytes)
	cfg, progress, err := confchange.Restore(confchange.Changer{Tracker: tr, LastIndex: index}, conf)
	if err != nil {
		return err
	}
	tr.Config, tr.Progress = cfg, progress
	return tr.ConfState().Equivalent(conf)
}

// The applied root, including both majorities and staged learners,
// controls restart. A vote or uncommitted configuration in the Raft log
// cannot change that applied membership.
func (s *logStore) recoverApplied(ctx context.Context, data *paged.Store) error {
	if err := s.resumeInstall(ctx, data); err != nil {
		return err
	}
	if err := data.VerifyConfirmations(ctx); err != nil {
		return err
	}
	err := data.ReadControl(ctx, func(v *paged.View) error {
		root := v.Root()
		term, err := s.Term(root.Index)
		if err != nil || term != root.Term || root.Index > s.hard.Commit {
			return errors.Join(err, paged.ErrBase)
		}
		conf, err := s.membershipAt(v)
		if err != nil {
			return err
		}
		if root.Index == s.checkpoint.Metadata.Index {
			if err := s.checkpoint.Metadata.ConfState.Equivalent(conf); err != nil {
				return err
			}
		}
		// Publication can survive a crash before its derived lookup row.
		// Only the last applied position can be missing that row.
		if root.Index == Genesis {
			if err := s.bindMembership(root); err != nil {
				return err
			}
		}
		if root.Index > max(Genesis, s.checkpoint.Metadata.Index) {
			entries, err := s.Entries(root.Index, root.Index+1, 0)
			if err != nil {
				return err
			}
			if entries[0].Type == pb.EntryConfChangeV2 {
				if err := s.bindMembership(root); err != nil {
					return err
				}
			}
		}
		if err := s.matchCommitted(root); err != nil {
			return err
		}
		if err := v.Verify(); err != nil {
			return err
		}
		s.conf = conf
		return nil
	})
	if err != nil {
		return err
	}
	if err := s.recoverStaging(); err != nil {
		return err
	}
	_, err = s.db.Exec("DELETE FROM staged; DELETE FROM obsolete")
	return err
}

func (s *logStore) applyMetadata(ctx context.Context, data *paged.Store, entry pb.Entry, apply func(pb.ConfChangeI) *pb.ConfState) error {
	base := data.Current()
	if entry.Index != base.Index+1 || entry.Index > s.hard.Commit || entry.Term < base.Term {
		return paged.ErrBase
	}
	next := paged.Position{Index: entry.Index, Term: entry.Term, Sequence: base.Sequence}
	conf := s.conf
	var raw []byte
	switch entry.Type {
	case pb.EntryNormal:
		if len(entry.Data) != 0 {
			return paged.ErrBase
		}
	case pb.EntryConfChangeV2:
		var change pb.ConfChangeV2
		if err := change.Unmarshal(entry.Data); err != nil {
			return err
		}
		conf = *apply(change)
		if err := verifyMembership(conf, next.Index); err != nil {
			return err
		}
		var err error
		raw, err = conf.Marshal()
		if err != nil {
			return err
		}
	default:
		return paged.ErrBase
	}
	if err := data.Update(ctx, base, next, func(b *paged.Batch) error {
		if raw == nil {
			return nil
		}
		return b.Put(membershipKey, 0, int64(len(raw)), bytes.NewReader(raw))
	}); err != nil {
		return err
	}
	s.conf = conf
	if raw != nil {
		return s.bindMembership(data.Current())
	}
	return nil
}

func (s *logStore) bindMembership(root paged.Root) error {
	raw, err := binary.Append(nil, binary.BigEndian, root)
	if err != nil {
		return err
	}
	if _, err = s.db.Exec("INSERT OR IGNORE INTO applied_config VALUES(?,?)", root.Index, raw); err != nil {
		return err
	}
	return s.matchMembership(root.Index, root)
}

func (s *logStore) matchMembership(index uint64, root paged.Root) error {
	var expected []byte
	if err := s.db.QueryRow("SELECT root FROM applied_config WHERE idx=?", index).Scan(&expected); err != nil {
		return err
	}
	var boundary paged.Root
	if _, err := binary.Decode(expected, binary.BigEndian, &boundary); err != nil || boundary.Index != index {
		return paged.ErrCorrupt
	}
	boundary.Position.Index = root.Index
	boundary.Position.Term = root.Term
	if boundary != root {
		return paged.ErrBase
	}
	return nil
}

func (s *logStore) membershipAt(v *paged.View) (pb.ConfState, error) {
	var conf pb.ConfState
	var buf bytes.Buffer
	err := v.CopyStructured(membershipKey, &buf)
	if errors.Is(err, paged.ErrMissing) {
		// Before the first membership edit use only the sealed configuration.
		var raw []byte
		if err := s.db.QueryRow("SELECT config FROM member").Scan(&raw); err != nil {
			return conf, err
		}
		buf.Write(raw)
	} else if err != nil {
		return conf, err
	}
	if err := conf.Unmarshal(buf.Bytes()); err != nil {
		return conf, err
	}
	return conf, verifyMembership(conf, v.Root().Index)
}

// A caught-up Raft log alone does not prove a replacement voter can
// serve the prefix. Require its independently verified applied root too.
func (o *commandOwner) checkChange(change pb.ConfChangeV2, base paged.Root, verified map[uint64]paged.Root) error {
	if change.Size() > maxConfigBytes {
		return ErrInvalidBootstrap
	}
	current := o.log.conf
	changer := confchange.Changer{Tracker: tracker.MakeProgressTracker(16, maxDecisionBytes), LastIndex: base.Index}
	cfg, progress, err := confchange.Restore(changer, current)
	if err != nil {
		return err
	}
	changer.Tracker.Config, changer.Tracker.Progress = cfg, progress
	for _, step := range change.Changes {
		if step.NodeID == 0 || raft.IsLocalMsgTarget(step.NodeID) {
			return ErrInvalidBootstrap
		}
		if step.Type == pb.ConfChangeAddNode {
			if !slices.Contains(current.Learners, step.NodeID) || verified[step.NodeID] != base || o.raw.Status().Progress[step.NodeID].Match < base.Index {
				return ErrUnavailable
			}
		}
	}
	switch {
	case change.LeaveJoint():
		cfg, progress, err = changer.LeaveJoint()
	case change.Transition == pb.ConfChangeTransitionJointExplicit:
		cfg, progress, err = changer.EnterJoint(false, change.Changes...)
	case change.Transition == pb.ConfChangeTransitionAuto && len(change.Changes) == 1:
		cfg, progress, err = changer.Simple(change.Changes...)
	default:
		return ErrInvalidBootstrap
	}
	if err != nil {
		return err
	}
	changer.Tracker.Config, changer.Tracker.Progress = cfg, progress
	return verifyMembership(changer.Tracker.ConfState(), base.Index+1)
}
