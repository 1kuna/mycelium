package shared

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

type Peer struct {
	Member          uint64
	Certificate     *x509.Certificate
	Listen, Address string
}

type MemberConfig struct {
	store.ReplicaID
	Seed                              paged.Root
	Log                               string
	Clock                             contract.Clock
	Identity                          tls.Certificate
	Peers                             []Peer
	BulkBytesPerSecond, SnapshotBytes int64
	LocalTimeout, CommitTimeout, Tick time.Duration
	ReplayFixed, ReplayStep           time.Duration
	ReservedSteps                     uint64
}

// Member owns the Raft log and the peer connections. Its caller owns
// the projection and must keep it open until Close returns.
type Member struct {
	network *peerNetwork
	driver  *asyncDriver
	cancel  context.CancelFunc
	done    chan struct{}
	err     error
}

// WaitExpiryReaders joins first contact with both voters. A quorum can
// elect a leader while the third voter is still opening its projection.
func (m *Member) WaitExpiryReaders(ctx context.Context, term uint64) error {
	leadership, err := m.Leadership(term)
	if err != nil {
		return err
	}
	for _, route := range m.network.routes {
		select {
		case <-route.ready:
		case <-ctx.Done():
			return ctx.Err()
		case <-leadership.Done():
			return ErrUnavailable
		case <-m.done:
			return ErrUnavailable
		}
	}
	if !m.DetachedExpiryReady() {
		return ErrUnavailable
	}
	return nil
}

// DetachedExpiryReady requires positive evidence from both other voters
// before the first new command is proposed.
func (m *Member) DetachedExpiryReady() bool {
	for _, route := range m.network.routes {
		w := route.writer.Load()
		if w == nil || w.sockets.control.ConnectionState().NegotiatedProtocol != peerProtocol(controlPeer) {
			return false
		}
	}
	return true
}

func OpenMember(parent context.Context, cfg MemberConfig, program CommandProgram) (*Member, error) {
	if cfg.Clock == nil || cfg.Tick <= 0 || program.Data == nil || len(cfg.Peers) != 2 {
		return nil, ErrInvalidBootstrap
	}
	current := program.Data.Current()
	if cfg.Seed.Index != Genesis || cfg.Seed.Term != 1 || cfg.Seed.Sequence != cfg.SealedSeq ||
		cfg.Cluster != hex.EncodeToString(cfg.Seed.Cluster[:]) || current.Cluster != cfg.Seed.Cluster ||
		current.Index == Genesis && current != cfg.Seed {
		return nil, ErrInvalidBootstrap
	}
	root, err := os.OpenRoot(filepath.Dir(cfg.Log))
	if err != nil {
		return nil, err
	}
	disk, err := openCommandLog(root, filepath.Base(cfg.Log), cfg.ReplicaID)
	if err != nil {
		root.Close()
		return nil, err
	}
	ctx, cancel := context.WithCancel(parent)
	var endpoints []peerEndpoint
	started := false
	defer func() {
		if !started {
			cancel()
			for _, p := range endpoints {
				p.listen.Close()
			}
			disk.db.Close()
			root.Close()
		}
	}()
	voters := disk.conf.Voters
	limit := pairLimit{cfg.ReplayFixed, cfg.ReplayStep, cfg.ReservedSteps}
	if !limit.allows(1, 1) || len(voters) != 3 || len(disk.conf.Learners) != 0 {
		return nil, ErrInvalidBootstrap
	}
	window := replayWindow{limits: map[voterPair]pairLimit{}, remaining: map[uint64]uint64{}}
	for i, voter := range voters {
		window.remaining[voter] = 0
		for _, other := range voters[:i] {
			window.limits[voterPair{min(voter, other), max(voter, other)}] = limit
		}
	}
	for _, p := range cfg.Peers {
		if _, ok := window.remaining[p.Member]; !ok || p.Member == cfg.Member {
			return nil, ErrInvalidBootstrap
		}
		addr, err := net.ResolveTCPAddr("tcp", p.Listen)
		if err != nil {
			return nil, err
		}
		listener, err := net.ListenTCP("tcp", addr)
		if err != nil {
			return nil, err
		}
		endpoints = append(endpoints, peerEndpoint{p.Member, p.Certificate, listener, p.Address})
	}
	limits := peerLimits{cfg.LocalTimeout, max(cfg.CommitTimeout, 2*time.Minute), cfg.BulkBytesPerSecond, cfg.SnapshotBytes}
	network, err := newPeerNetwork(ctx, program.Data.Current().Cluster, cfg.Member, cfg.Identity, endpoints, limits)
	if err != nil {
		return nil, err
	}
	conf := Config{ReplicaID: cfg.ReplicaID, Clock: cfg.Clock, Transport: network, LocalTimeout: cfg.LocalTimeout, CommitTimeout: cfg.CommitTimeout}
	d, err := newAsyncDriver(ctx, conf, disk, program, window, network.send, network.prepare, network.reply)
	if err != nil {
		return nil, err
	}
	network.start(d)
	d.workers.Go(func() { program.Data.RunCollection(network.ctx) })
	d.workers.Go(func() {
		for {
			select {
			case <-network.ctx.Done():
				return
			case <-cfg.Clock.After(cfg.Tick):
				select {
				case d.ticks <- struct{}{}:
				default:
				}
			}
		}
	})
	started = true
	m := &Member{network: network, driver: d, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(m.done)
		err := d.run(ctx)
		if errors.Is(err, context.Canceled) {
			err = nil
		}
		cancel()
		m.err = errors.Join(err, disk.db.Close(), root.Close())
	}()
	return m, nil
}

func (m *Member) Close() error {
	m.cancel()
	<-m.done
	return m.err
}

func (m *Member) Done() <-chan struct{}              { return m.done }
func (m *Member) LeadershipChanged() <-chan struct{} { return m.driver.changed }

func (m *Member) FirstLeader() <-chan struct{} { return m.driver.firstLeader }

// Leader is a forwarding hint. Only the receiver's term barrier can
// authorize a read or a decision.
func (m *Member) Leader() uint64 { return m.driver.lead.Load() }

func (m *Member) LeaderTerm() uint64 { return m.driver.term.Load() }

func (m *Member) Barrier(ctx context.Context, term uint64) (paged.Root, error) {
	reply := m.submit(&decisionCall{ctx: ctx, term: term}, false)
	return reply.root, reply.err
}

func (m *Member) Decide(ctx context.Context, term uint64, in command.Input, src *io.SectionReader, f command.Facts, background bool, fence func() error) (Candidate, paged.Root, error) {
	if src == nil {
		return Candidate{}, paged.Root{}, command.ErrFormat
	}
	reply := m.submit(&decisionCall{queued: time.Now(), ctx: ctx, term: term, input: in, src: src, choices: f, fence: fence}, background)
	return reply.candidate, reply.root, reply.err
}

func (m *Member) submit(call *decisionCall, background bool) decisionReply {
	d := m.driver
	if call.term == 0 || call.term != d.term.Load() {
		return decisionReply{err: ErrUnavailable}
	}
	ch := d.commands
	if background {
		ch = d.background
	}
	call.done = make(chan decisionReply, 1)
	select {
	case ch <- call:
	case <-call.ctx.Done():
		return decisionReply{err: call.ctx.Err()}
	case <-d.done:
		return decisionReply{err: ErrWithdrawn}
	default:
		return decisionReply{err: ErrUnavailable}
	}
	// Wait until the owner releases the spool, even after cancellation.
	select {
	case result := <-call.done:
		return result
	case <-d.done:
		return decisionReply{err: ErrWithdrawn}
	}
}

// Leadership ends for every subscriber when this member loses its term.
func (m *Member) Leadership(term uint64) (context.Context, error) {
	d := m.driver
	d.termMu.Lock()
	defer d.termMu.Unlock()
	if term == 0 || term != d.term.Load() {
		return nil, ErrUnavailable
	}
	return d.termContext, nil
}

// CheckStopped verifies that a stopped voter has applied its entire durable
// log. Callers hold the projection lock through permanent retirement.
func CheckStopped(path string, id store.ReplicaID, applied paged.Root) error {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer root.Close()
	disk, err := openCommandLog(root, filepath.Base(path), id)
	if err != nil {
		return err
	}
	defer disk.db.Close()
	term, err := disk.Term(applied.Index)
	if err != nil {
		return err
	}
	if applied.Index != disk.last || applied.Index != disk.hard.Commit || term != applied.Term || id.Cluster != hex.EncodeToString(applied.Cluster[:]) {
		return ErrUnavailable
	}
	return nil
}
