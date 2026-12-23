package shared

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"

	"mycelium/v7/internal/paged"
)

// Under contention control gets eight of every nine turns.
const controlBurst = 8

// Only this loop steps the RawNode. Each event is one bounded unit of
// work. Workers hand back completed transfers rather than open-ended
// callbacks which could issue a blocking read on the owner.
type peerEvent struct {
	from                                 uint64
	connected, disconnected, unreachable bool
	accepted                             chan struct{}
	message                              pb.Message
	boot, connection                     [16]byte
	pin                                  *segmentPin
	snapshot                             io.ReadCloser
	prepare                              bool
	ack                                  *confirmation
}

type validationRequest struct {
	id    transferID
	entry pb.Entry
}

type validationResult struct {
	id    transferID
	entry pb.Entry
	ack   confirmation
	err   error
}

type asyncDriver struct {
	*asyncRound
	bootState            *bootState
	firstLeader          chan struct{}
	lead                 atomic.Uint64
	term                 atomic.Uint64
	termMu               sync.Mutex
	termContext          context.Context
	endTerm              context.CancelFunc
	changed              chan struct{}
	control, bulk        chan peerEvent
	ticks                chan struct{}
	commands, background chan *decisionCall
	queued               *validationRequest
	validation           chan validationResult
	validationStop       context.CancelFunc
	replyPeer            func(transferID, confirmation) error
	done                 chan struct{}
}

func newAsyncDriver(ctx context.Context, cfg Config, disk *logStore, program CommandProgram, debt replayWindow, send func(pb.Message) error, prepare func(uint64, pb.Entry) error, reply func(transferID, confirmation) error) (*asyncDriver, error) {
	if len(debt.limits) == 0 || cfg.Clock == nil || disk == nil || disk.segments == nil || program.Data == nil || program.Prepare == nil || program.Replay == nil || prepare == nil || reply == nil {
		return nil, ErrInvalidBootstrap
	}
	m := &preparedMember{data: program.Data, files: disk.segments, replay: program.Replay}
	// Probe each independent write path before allowing even a new process
	// to campaign. A read-only reopen cannot establish recovered storage.
	start := cfg.Clock.Now()
	if err := program.Data.Probe(ctx); err != nil {
		return nil, err
	}
	if err := disk.segments.probe(); err != nil {
		return nil, err
	}
	boot := &bootState{cfg: cfg, log: disk, send: send}
	if err := boot.beginBoot(); err != nil {
		return nil, err
	}
	if cfg.Clock.Now().Sub(start) >= cfg.LocalTimeout {
		return nil, ErrWithdrawn
	}
	storage, err := openAsync(ctx, cfg, disk, m, send)
	if err != nil {
		return nil, err
	}
	boot.log = storage.owner.log
	round := &asyncRound{asyncStorage: storage, program: program, debt: debt, preparePeer: prepare}
	binary.BigEndian.PutUint64(round.boot[:8], cfg.Member)
	binary.BigEndian.PutUint64(round.boot[8:], boot.incarnation)
	d := &asyncDriver{firstLeader: make(chan struct{}), asyncRound: round, bootState: boot, changed: make(chan struct{}, 1), control: make(chan peerEvent, 64), bulk: make(chan peerEvent, 8), ticks: make(chan struct{}, 1), commands: make(chan *decisionCall, 16), background: make(chan *decisionCall, 8), replyPeer: reply, done: make(chan struct{})}
	return d, nil
}

// A preparation may overtake the preceding commit or apply completion.
// Keep one descriptor. The lane owns its pin until replacement or append.
func (d *asyncDriver) advanceOwner(ctx context.Context) error {
	if err := d.advance(); err != nil || d.queued == nil {
		return err
	}
	id, e := d.queued.id, d.queued.entry
	lane := d.owner.lanes[id.From]
	status := d.owner.raw.BasicStatus()
	if lane == nil || lane.pin == nil || lane.id != id || status.Term != id.SendingTerm || status.Lead != id.From || d.applied.Index > id.PreviousIndex {
		d.queued = nil
		return nil
	}
	if d.privateBusy || d.installing || len(d.applyLane.pending) != 0 || len(d.waiting) != 0 || d.applied.Index < id.PreviousIndex {
		return nil
	}
	d.queued = nil
	if d.owner.canValidate(id, e) != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(ctx)
	d.validationStop = cancel
	out := make(chan validationResult, 1)
	d.validation = out
	d.privateBusy = true
	p := d.progress
	p.mu.Lock()
	p.private = p.cfg.Clock.Now()
	p.mu.Unlock()
	ctx = context.WithValue(ctx, stepObserver{}, func() { p.advance(&p.private) })
	d.workers.Go(func() {
		ack, err := d.owner.member.validate(ctx, e)
		out <- validationResult{id, e, ack, err}
	})
	return nil
}

func (d *asyncDriver) validated(v validationResult) error {
	d.validationStop()
	d.validationStop = nil
	d.validation = nil
	d.privateBusy = false
	p := d.progress
	p.mu.Lock()
	stopped := p.check(p.cfg.Clock.Now())
	p.private = time.Time{}
	p.mu.Unlock()
	if stopped {
		return ErrWithdrawn
	}
	if err := d.submitDurable(); err != nil {
		return err
	}
	d.arm()
	if storageFault(v.err) {
		return errors.Join(ErrWithdrawn, v.err)
	}
	if v.err != nil || d.owner.canValidate(v.id, v.entry) != nil {
		return nil
	}
	if err := d.replyPeer(v.id, v.ack); err != nil {
		d.owner.raw.ReportUnreachable(v.id.From)
	}
	return nil
}

func (d *asyncDriver) receive(ctx context.Context, event peerEvent) error {
	m := event.message
	o := d.owner
	conf := o.log.conf
	peer := event.from
	if event.accepted != nil {
		defer close(event.accepted)
	}
	if peer == 0 || peer == d.progress.cfg.Member || (!slices.Contains(conf.Voters, peer) && !slices.Contains(conf.VotersOutgoing, peer) && !slices.Contains(conf.Learners, peer) && !slices.Contains(conf.LearnersNext, peer)) {
		return event.release()
	}
	if event.unreachable {
		o.raw.ReportUnreachable(peer)
		o.raw.ReportSnapshot(peer, raft.SnapshotFailure)
		return nil
	}
	if event.connected && event.boot != [16]byte{} && event.connection != [16]byte{} && event.pin == nil {
		o.connect(peer, event.boot, event.connection)
		return nil
	}
	if event.connection != [16]byte{} {
		lane := o.lanes[peer]
		if lane == nil || lane.connection != event.connection {
			return event.release()
		}
		if event.disconnected {
			delete(o.lanes, peer)
			return lane.release()
		}
	}
	if event.snapshot != nil {
		if m.Type != pb.MsgSnap || m.From != peer || m.To != d.progress.cfg.Member || m.Term == 0 {
			event.snapshot.Close()
			return nil
		}
		return d.install(m, event.snapshot)
	}
	if event.ack != nil {
		return d.confirm(peer, *event.ack)
	}
	if m.From != peer || m.To != d.progress.cfg.Member || raft.IsLocalMsg(m.Type) {
		if event.pin != nil {
			event.pin.Close()
		}
		return nil
	}
	if event.pin != nil {
		id := event.pin.transfer
		if len(m.Entries) != 1 || m.Type != pb.MsgApp || peer != id.From || !id.matches(m.Entries[0]) {
			event.pin.Close()
			return nil
		}
		if err := o.staged(id, event.pin); err != nil {
			return nil
		}
	}
	if m.Term == 0 {
		return d.bootState.handleProbe(m)
	}
	switch m.Type {
	case pb.MsgApp:
		if len(m.Entries) > 1 {
			return nil
		}
		if len(m.Entries) == 1 {
			e := m.Entries[0]
			switch e.Type {
			case pb.EntryNormal:
				if len(e.Data) > 0 {
					l := o.lanes[peer]
					if l == nil || l.pin == nil || !l.id.matches(e) {
						return nil
					}
					if event.prepare {
						d.queued = &validationRequest{id: l.id, entry: e}
						return d.advanceOwner(ctx)
					}
					if err := o.append(m, l.id, l.pin); err != nil && !errors.Is(err, raft.ErrStepPeerNotFound) {
						return err
					}
					return nil
				}
			case pb.EntryConfChangeV2:
				if len(e.Data) > maxConfigBytes {
					return nil
				}
			default:
				return nil
			}
		}
	case pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp, pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgTimeoutNow:
		if m.Type == pb.MsgTimeoutNow && d.bootState.rejoining {
			return nil
		}
		if len(m.Entries) > 0 || m.Snapshot != nil || m.Size() > 4096 {
			return nil
		}
	default:
		return nil
	}
	if event.prepare {
		return nil
	}
	err := o.raw.Step(m)
	if errors.Is(err, raft.ErrStepPeerNotFound) {
		return nil
	}
	return err
}

func (d *asyncDriver) tick() error {
	if d.bootState.rejoining {
		d.owner.raw.TickQuiesced()
		if d.applied.Index < d.durable {
			return nil
		}
		d.bootState.probeVoters()
		return nil
	}
	d.owner.raw.Tick()
	return nil
}

func (d *asyncDriver) run(ctx context.Context) error {
	defer close(d.done)
	defer d.shutdown()
	controls := 0
	for {
		if d.progress.stopped() {
			return ErrWithdrawn
		}
		if err := d.ready(d.read, nil); err != nil {
			return err
		}
		if err := d.advanceOwner(ctx); err != nil {
			return err
		}
		if d.owner.raw.HasReady() {
			continue
		}
		d.maybeCompact(ctx)
		status := d.owner.raw.BasicStatus()
		d.lead.Store(status.Lead)
		var foreground, background chan *decisionCall
		if !d.bootState.rejoining && d.leader(status.Term) {
			d.setTerm(status.Term)
			select {
			case <-d.firstLeader:
			default:
				if d.firstLeader != nil {
					close(d.firstLeader)
				}
			}
			if d.call == nil && !d.privateBusy && d.owner.pending == nil {
				foreground, background = d.commands, d.background
			}
		} else {
			d.setTerm(0)
			// A caller can have observed the old term just before a step
			// down. Drain those requests so it can release its spool.
			foreground, background = d.commands, d.background
		}
		if d.validationStop != nil && status.RaftState != raft.StateFollower {
			d.validationStop()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-d.ticks:
			if err := d.tick(); err != nil {
				return err
			}
			continue
		default:
		}
		select {
		case event := <-d.control:
			if err := d.receive(ctx, event); err != nil {
				return err
			}
			continue
		default:
		}
		if len(foreground) > 0 && (controls < controlBurst || len(background) == 0) {
			background = nil
		}
		if len(background) > 0 && controls >= controlBurst {
			foreground = nil
		}
		var err error
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-d.progress.done:
			return ErrWithdrawn
		case <-d.ticks:
			err = d.tick()
		case event := <-d.control:
			err = d.receive(ctx, event)
		case event := <-d.bulk:
			err = d.receive(ctx, event)
		case snapshot := <-d.building:
			err = d.saved(snapshot)
		case result := <-d.appendLane.done:
			err = d.complete(result)
		case result := <-d.applyLane.done:
			err = d.complete(result)
		case result := <-d.work:
			err = d.prepared(result)
		case result := <-d.validation:
			err = d.validated(result)
		case c := <-foreground:
			controls = min(controlBurst, controls+1)
			if e := d.admit(c); e != nil {
				c.done <- decisionReply{err: e}
			}
		case c := <-background:
			controls = 0
			if e := d.admit(c); e != nil {
				c.done <- decisionReply{err: e}
			}
		}
		if err != nil {
			return err
		}
	}
}

func (d *asyncDriver) shutdown() {
	d.setTerm(0)
	d.progress.withdraw()
	if d.stop != nil {
		d.stop()
	}
	if d.validationStop != nil {
		d.validationStop()
	}
	d.close()
	if d.work != nil {
		result := <-d.work
		d.result = &result
	}
	if d.call != nil {
		d.finish(ErrWithdrawn)
	}
	d.workers.Wait()
	for len(d.bulk) > 0 {
		event := <-d.bulk
		if event.snapshot != nil {
			event.snapshot.Close()
		}
		if pin := event.pin; pin != nil {
			pin.Close()
		}
	}
}

// A permanent failure while staging must withdraw the member even when
// every client immediately retries and peer heartbeats continue.
func storageFault(err error) bool {
	var db *sqlite.Error
	if errors.As(err, &db) {
		// SQLite extended result codes keep the primary code in the low byte.
		switch db.Code() & 0xff {
		case sqlite3.SQLITE_READONLY, sqlite3.SQLITE_IOERR, sqlite3.SQLITE_CORRUPT, sqlite3.SQLITE_FULL, sqlite3.SQLITE_CANTOPEN:
			return true
		}
	}
	return errors.Is(err, syscall.ENOSPC) || errors.Is(err, syscall.EIO) || errors.Is(err, syscall.EROFS) || errors.Is(err, paged.ErrCorrupt)
}

func (d *asyncDriver) setTerm(term uint64) {
	d.termMu.Lock()
	defer d.termMu.Unlock()
	if d.term.Swap(term) != term {
		if d.endTerm != nil {
			d.endTerm()
		}
		if term != 0 {
			d.termContext, d.endTerm = context.WithCancel(context.Background())
		}
		select {
		case d.changed <- struct{}{}:
		default:
		}
	}
}
