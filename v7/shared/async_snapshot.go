package shared

import (
	"context"
	"errors"
	"io"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"mycelium/v7/internal/paged"
)

type snapshotResult struct {
	snap pb.Snapshot
	err  error
}

// Save on the snapshot worker while appends continue. Only the append
// FIFO may publish coverage and reclaim a prefix. Apply may be ahead
// of the owner's notification, so check the durable log at publication.
func (r *asyncRound) maybeCompact(ctx context.Context) {
	s := r.asyncStorage
	first, err := s.index.FirstIndex()
	degraded := first <= r.debt.snapshotThrough && r.debt.snapshotThrough <= s.applied.Index
	if err != nil || s.installing || s.compacting || !degraded && s.applied.Index < first+descriptorLimit/2 {
		return
	}
	out := make(chan snapshotResult, 1)
	s.compacting = true
	s.building = out
	s.workers.Go(func() {
		snap, err := s.disk.saveCheckpoint(ctx, s.owner.member.data)
		out <- snapshotResult{snap, err}
	})
}

func (s *asyncStorage) saved(result snapshotResult) error {
	s.building = nil
	if result.err != nil {
		s.compacting = false
		if errors.Is(result.err, paged.ErrBusy) {
			return nil
		}
		return result.err
	}
	job := diskRequest{start: s.progress.cfg.Clock.Now(), compact: &result.snap}
	if err := s.appendLane.push(job); err != nil {
		return err
	}
	s.arm()
	return nil
}

// The authenticated descriptor is separate from the already received
// local stream. A redundant snapshot may produce no storage request.
func (d *asyncDriver) install(msg pb.Message, src io.ReadCloser) error {
	if src == nil {
		return nil
	}
	handed := false
	defer func() {
		if !handed {
			src.Close()
		}
	}()
	if msg.Snapshot == nil || d.owner.raw.HasReady() || d.compacting || d.installing || d.privateBusy || len(d.applyLane.pending)+len(d.waiting) > 0 {
		return nil
	}
	root, err := checkpointRoot(*msg.Snapshot)
	if err != nil || root.Cluster != d.program.Data.Current().Cluster || root.Term > msg.Term || root.Index <= d.durable {
		return nil
	}
	if err := d.owner.raw.Step(msg); err != nil && !errors.Is(err, raft.ErrStepPeerNotFound) {
		return err
	}
	return d.ready(d.read, func(snap pb.Snapshot) (paged.Root, io.ReadCloser, error) {
		if handed || snap.Metadata.Index != root.Index {
			return paged.Root{}, nil, paged.ErrBase
		}
		handed = true
		return root, src, nil
	})
}
