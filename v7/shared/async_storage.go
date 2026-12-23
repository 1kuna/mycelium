package shared

import (
	"context"
	"errors"
	"io"
	"slices"
	"sync"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/paged"
)

// Each local Raft thread has a bounded FIFO and its own worker. Only
// the owner reads completions and steps the embedded response messages.
const localQueueLimit = 16

type diskRequest struct {
	msg           pb.Message
	start         time.Time
	snapshot      io.ReadCloser
	expected      paged.Root
	configuration *pb.ConfState
	compact       *pb.Snapshot
}

type diskResult struct {
	request diskRequest
	err     error
}

type diskLane struct {
	todo    chan diskRequest
	done    chan diskResult
	pending []time.Time
}

func (l *diskLane) start(ctx context.Context, wg *sync.WaitGroup, run func(diskRequest) error) {
	l.todo = make(chan diskRequest, localQueueLimit)
	l.done = make(chan diskResult, localQueueLimit)
	wg.Go(func() {
		for {
			select {
			case <-ctx.Done():
				return
			case job := <-l.todo:
				if ctx.Err() != nil {
					if job.snapshot != nil {
						job.snapshot.Close()
					}
					return
				}
				err := run(job)
				select {
				case l.done <- diskResult{job, err}:
				case <-ctx.Done():
					return
				}
				if err != nil {
					return
				}
			}
		}
	})
}

func (l *diskLane) push(job diskRequest) error {
	if len(l.pending) >= localQueueLimit {
		return ErrUnavailable
	}
	l.pending = append(l.pending, job.start)
	l.todo <- job
	return nil
}

type asyncStorage struct {
	appliedAt             time.Time
	owner                 *commandOwner
	index                 *raftIndex
	disk                  *logStore
	appendLane, applyLane diskLane
	waiting               []diskRequest
	durable               uint64
	applied               paged.Position
	workers               sync.WaitGroup
	cancel                context.CancelFunc
	send                  func(pb.Message) error
	progress              *progress
	privateBusy           bool
	building              chan snapshotResult
	compacting            bool
	installing            bool
}

func storageReady(msg pb.Message) raft.Ready {
	rd := raft.Ready{HardState: pb.HardState{Term: msg.Term, Vote: msg.Vote, Commit: msg.Commit}, Entries: msg.Entries}
	if msg.Snapshot != nil {
		rd.Snapshot = *msg.Snapshot
	}
	return rd
}

func (s *asyncStorage) start(parent context.Context) {
	ctx, cancel := context.WithCancel(parent)
	s.cancel = cancel
	s.durable = s.disk.hard.Commit
	s.applied = s.owner.member.data.Current().Position
	s.appendLane.start(ctx, &s.workers, func(job diskRequest) error {
		if job.compact != nil {
			snap := *job.compact
			if err := s.disk.recordCheckpoint(snap, s.disk.hard, false); err != nil {
				return err
			}
			return s.disk.reclaimSegments()
		}
		rd := storageReady(job.msg)
		if job.snapshot != nil {
			defer job.snapshot.Close()
			return s.disk.installCheckpoint(ctx, s.owner.member.data, rd, job.expected, job.snapshot)
		}
		previous := s.disk.hard.Commit
		if err := s.disk.persist(rd); err != nil {
			return err
		}
		if previous != s.disk.hard.Commit {
			return s.disk.reclaimSegments()
		}
		return nil
	})
	// Application needs only the membership index and the durable commit
	// supplied by its owner. The append worker owns the mutable log tip.
	app := *s.disk
	applyCtx := context.WithValue(ctx, stepObserver{}, func() { s.progress.advance(&s.progress.applying) })
	s.applyLane.start(ctx, &s.workers, func(job diskRequest) error {
		for _, entry := range job.msg.Entries {
			app.hard.Commit = entry.Index
			if entry.Type == pb.EntryNormal && len(entry.Data) > 0 {
				if err := s.owner.member.applyCommitted(applyCtx, entry); err != nil {
					return err
				}
			} else {
				if err := app.applyMetadata(ctx, s.owner.member.data, entry, func(pb.ConfChangeI) *pb.ConfState { return job.configuration }); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func (s *asyncStorage) close() {
	s.progress.withdraw()
	s.cancel()
	s.workers.Wait()
	s.owner.disconnect()
	close(s.appendLane.todo)
	for job := range s.appendLane.todo {
		if job.snapshot != nil {
			job.snapshot.Close()
		}
	}
}

func (s *asyncStorage) dispatch(job diskRequest) error {
	msg := job.msg
	switch msg.Type {
	case pb.MsgStorageAppend:
		if msg.To != raft.LocalAppendThread {
			return ErrUnavailable
		}
		if msg.Snapshot != nil && (s.privateBusy || s.installing || s.compacting || job.snapshot == nil || len(s.applyLane.pending) != 0 || len(s.waiting) != 0) {
			return ErrUnavailable
		}
		if msg.Snapshot != nil {
			s.installing = true
		}
		job.msg.Entries = slices.Clone(msg.Entries)
		if err := s.appendLane.push(job); err != nil {
			return err
		}
	case pb.MsgStorageApply:
		if msg.To != raft.LocalApplyThread || len(msg.Entries) != 1 || len(s.waiting)+len(s.applyLane.pending) >= localQueueLimit {
			return ErrUnavailable
		}
		s.waiting = append(s.waiting, job)
	default:
		return s.deliver(msg)
	}
	if err := s.submitDurable(); err != nil {
		return err
	}
	s.arm()
	return nil
}

// Commit in RawNode can lead the local disk. Delay even an already
// verified result until its commit is durable on this member.
func (s *asyncStorage) submitDurable() error {
	for !s.privateBusy && len(s.waiting) > 0 {
		job := s.waiting[0]
		e := job.msg.Entries[0]
		if e.Index > s.durable {
			return nil
		}
		if e.Type == pb.EntryConfChangeV2 {
			var change pb.ConfChangeV2
			if err := change.Unmarshal(e.Data); err != nil {
				return err
			}
			job.configuration = s.owner.raw.ApplyConfChange(change)
			if err := verifyMembership(*job.configuration, e.Index); err != nil {
				return err
			}
		}
		s.appliedAt = time.Now()
		if err := s.applyLane.push(job); err != nil {
			return err
		}
		s.waiting[0] = diskRequest{}
		s.waiting = s.waiting[1:]
	}
	return nil
}

func (s *asyncStorage) deliver(msg pb.Message) error {
	if msg.To == s.owner.raw.BasicStatus().ID {
		return s.owner.raw.Step(msg)
	}
	if raft.IsLocalMsgTarget(msg.To) || raft.IsLocalMsg(msg.Type) {
		return ErrUnavailable
	}
	if err := s.send(msg); err != nil {
		s.owner.raw.ReportUnreachable(msg.To)
		if msg.Type == pb.MsgSnap {
			s.owner.raw.ReportSnapshot(msg.To, raft.SnapshotFailure)
		}
	}
	return nil
}

func (s *asyncStorage) complete(result diskResult) error {
	if s.progress.stopped() || result.err != nil {
		return errors.Join(ErrWithdrawn, result.err)
	}
	job := result.request
	msg := job.msg
	lane := &s.appendLane
	if msg.Type == pb.MsgStorageApply {
		lane = &s.applyLane
	}
	if len(lane.pending) == 0 || lane.pending[0] != job.start {
		return ErrUnavailable
	}
	lane.pending = lane.pending[1:]
	if job.compact != nil {
		s.compacting = false
		if err := s.index.covered(*job.compact); err != nil {
			return err
		}
		s.owner.log.checkpoint = *job.compact
	} else if msg.Type == pb.MsgStorageAppend {
		if msg.Snapshot != nil {
			s.installing = false
			s.owner.log.checkpoint = *msg.Snapshot
			s.owner.pending = nil
			if err := s.index.ApplySnapshot(*msg.Snapshot); err != nil {
				return err
			}
			s.applied = job.expected.Position
			s.owner.log.conf = msg.Snapshot.Metadata.ConfState
			s.owner.log.last = s.applied.Index
		}
		if err := s.index.append(msg.Entries); err != nil {
			return err
		}
		if n := len(msg.Entries); n > 0 {
			s.owner.log.last = msg.Entries[n-1].Index
		}
		hard := storageReady(msg).HardState
		if !raft.IsEmptyHardState(hard) {
			if err := s.index.SetHardState(hard); err != nil {
				return err
			}
			s.durable = hard.Commit
			s.owner.log.hard = hard
		}
		if err := s.owner.releaseDurable(msg.Entries); err != nil {
			return err
		}
	} else {
		e := msg.Entries[0]
		if e.Index != s.applied.Index+1 || e.Index > s.durable {
			return paged.ErrBase
		}
		s.progress.mu.Lock()
		s.progress.applying = time.Time{}
		s.progress.mu.Unlock()
		s.applied.Index, s.applied.Term = e.Index, e.Term
		if job.configuration != nil {
			s.owner.log.conf = *job.configuration
		}
		if e.Type == pb.EntryNormal && len(e.Data) > 0 {
			s.applied.Sequence++
		}
		if p := s.owner.pending; p != nil && e.Index >= p.want.Index {
			s.owner.pending = nil
		}
	}
	for _, response := range msg.Responses {
		if err := s.deliver(response); err != nil {
			return err
		}
	}
	if err := s.submitDurable(); err != nil {
		return err
	}
	s.arm()
	return nil
}

func (s *asyncStorage) arm() {
	p := s.progress
	p.mu.Lock()
	defer p.mu.Unlock()
	p.local = time.Time{}
	if len(s.appendLane.pending) > 0 {
		p.local = s.appendLane.pending[0]
	}
	if len(s.applyLane.pending) == 0 {
		p.applying = time.Time{}
	} else if p.applying.Before(s.applyLane.pending[0]) {
		p.applying = s.applyLane.pending[0]
	}
}

func openAsync(ctx context.Context, cfg Config, disk *logStore, m *preparedMember, send func(pb.Message) error) (*asyncStorage, error) {
	if cfg.Clock == nil || cfg.Disconnect == nil || cfg.LocalTimeout <= 0 || cfg.CommitTimeout <= 0 || send == nil || disk.segments == nil || m.files != disk.segments || m.replay == nil {
		return nil, ErrInvalidBootstrap
	}
	if err := disk.recoverApplied(ctx, m.data); err != nil {
		return nil, err
	}
	index, err := recoverIndex(disk)
	if err != nil {
		return nil, err
	}
	// The owner tracks only acknowledged positions. Disk jobs mutate their
	// own copy of this metadata and publish it through ordered completions.
	acknowledged := *disk
	owner, err := makeCommandOwner(cfg.Member, &acknowledged, m, index, true)
	if err != nil {
		return nil, err
	}
	s := &asyncStorage{owner: owner, index: index, disk: disk, send: send, progress: &progress{}}
	s.progress.start(cfg)
	s.start(ctx)
	return s, nil
}

func (s *asyncStorage) ready(read func(raft.ReadState), snapshot func(pb.Snapshot) (paged.Root, io.ReadCloser, error)) error {
	node := s.owner.raw
	for node.HasReady() {
		if s.progress.stopped() {
			return ErrWithdrawn
		}
		now := s.progress.cfg.Clock.Now()
		rd := node.Ready()
		status := node.BasicStatus()
		if status.RaftState != raft.StateLeader {
			s.progress.stepDown()
		} else if len(rd.Entries) > 0 {
			s.progress.mu.Lock()
			if s.progress.pending == 0 {
				s.progress.pending = rd.Entries[0].Index
				s.progress.commit = now.Add(s.progress.cfg.CommitTimeout)
			}
			s.progress.mu.Unlock()
		}
		s.progress.committed(status.Commit)
		for _, msg := range rd.Messages {
			job := diskRequest{msg: msg, start: now}
			if msg.Type == pb.MsgStorageAppend && msg.Snapshot != nil {
				if snapshot == nil {
					return ErrUnavailable
				}
				var err error
				job.expected, job.snapshot, err = snapshot(*msg.Snapshot)
				if err != nil {
					return err
				}
			}
			if err := s.dispatch(job); err != nil {
				if job.snapshot != nil {
					job.snapshot.Close()
				}
				return err
			}
		}
		for _, state := range rd.ReadStates {
			read(state)
		}
	}
	return nil
}
