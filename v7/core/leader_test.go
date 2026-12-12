package core

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/shared"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

type peerFrame struct {
	from, to uint64
	data     []byte
}

type peerLink struct {
	id   uint64
	wire chan peerFrame
}

func (p peerLink) Send(to uint64, data []byte) { p.wire <- peerFrame{p.id, to, data} }
func (peerLink) Disconnect()                   {}

type voters struct {
	t       *testing.T
	drivers [4]*shared.Driver
	wire    chan peerFrame
}

func newVoters(t *testing.T, e *env) *voters {
	t.Helper()
	v := &voters{t: t, wire: make(chan peerFrame, 256)}
	source := e.q.db
	journal, err := source.StartJournal(nil)
	if err != nil {
		t.Fatal(err)
	}
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	for _, member := range conf.Voters {
		dir := t.TempDir()
		logPath, queuePath := filepath.Join(dir, "log.db"), filepath.Join(dir, "queue.db")
		id := store.ReplicaID{Cluster: "test", Member: member, Generation: "first", Manifest: sha256.Sum256([]byte("manifest")), SealedSeq: source.Seq()}
		if _, err := journal.BackupSeed(t.Context(), queuePath); err != nil {
			t.Fatal(err)
		}
		if err := store.BindReplica(queuePath, id); err != nil {
			t.Fatal(err)
		}
		if err := shared.Bootstrap(logPath, id, conf); err != nil {
			t.Fatal(err)
		}
		d, err := shared.OpenDriver(logPath, queuePath, shared.Config{
			ReplicaID: id, Clock: e.clock, Transport: peerLink{member, v.wire},
			LocalTimeout: 2 * time.Second, CommitTimeout: 4 * time.Second,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { d.Close() })
		v.drivers[member] = d
	}
	for _, d := range v.drivers[1:] {
		if err := d.Tick(); err != nil {
			t.Fatal(err)
		}
	}
	v.drain()
	for range 25 {
		if err := v.drivers[1].Tick(); err != nil {
			t.Fatal(err)
		}
		v.drain()
		if v.drivers[1].LeaderTerm() != 0 {
			return v
		}
	}
	t.Fatal("no ready leader")
	return nil
}

func (v *voters) deliver(p peerFrame) {
	v.t.Helper()
	if err := v.drivers[p.to].Step(p.from, p.data); err != nil {
		v.t.Fatal(err)
	}
}

func (v *voters) drain() {
	v.t.Helper()
	for range 1000 {
		synctest.Wait()
		select {
		case p := <-v.wire:
			v.deliver(p)
		default:
			return
		}
	}
	v.t.Fatal("message storm")
}

func (v *voters) open(cfg Config) *Leader {
	v.t.Helper()
	var l *Leader
	var err error
	go func() { l, err = OpenLeader(v.t.Context(), cfg, v.drivers[1]) }()
	v.drain()
	if err != nil || l == nil {
		v.t.Fatalf("open leader: %v", err)
	}
	return l
}

func (v *voters) holdProposal() {
	v.t.Helper()
	for {
		synctest.Wait()
		select {
		case p := <-v.wire:
			var msg pb.Message
			if err := msg.Unmarshal(p.data); err != nil {
				v.t.Fatal(err)
			}
			if msg.Type == pb.MsgApp && len(msg.Entries) > 0 {
				v.wire <- p
				return
			}
			v.deliver(p)
		default:
			v.t.Fatal("writer did not propose")
		}
	}
}

func TestLeaderSettingPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEnv(t)
		const key = contract.SettingRelease
		const first = `{"targets":{"cpu":{"version":"one"}}}`
		const second = `{"targets":{"cpu":{"version":"two"}}}`
		if err := e.q.SetSetting(t.Context(), key, []byte(first)); err != nil {
			t.Fatal(err)
		}
		v := newVoters(t, e)
		if _, err := OpenLeader(t.Context(), e.cfg, v.drivers[2]); !errors.Is(err, shared.ErrUnavailable) {
			t.Fatalf("opened follower: %v", err)
		}
		l := v.open(e.cfg)
		stale := v.open(e.cfg)
		base := l.applied
		op := WithOperationID(t.Context(), "change")
		done := make(chan error, 1)
		go func() { done <- l.SetSetting(op, key, []byte(second)) }()
		synctest.Wait()
		if !l.q.mu.TryLock() {
			t.Fatal("writer held queue mutex during ReadIndex")
		}
		l.q.mu.Unlock()

		// Deliver only the read barrier. Hold the proposed entry back from
		// both followers so another read queues behind its publication.
		v.holdProposal()
		ctx, cancel := context.WithCancel(WithOperationID(t.Context(), "queued"))
		defer cancel()
		queued := make(chan error, 1)
		go func() { queued <- l.SetSetting(ctx, key, nil) }()
		var read []byte
		var readErr error
		go func() { read, readErr = l.Setting(t.Context(), key) }()
		synctest.Wait()
		if !l.q.mu.TryLock() {
			t.Fatal("caller held queue mutex while waiting behind publication")
		}
		before := l.q.fleet.Targets["cpu"].Version
		l.q.mu.Unlock()
		if before != "one" || len(done) != 0 || read != nil || readErr != nil {
			t.Fatalf("premature publication or reply: %q %s %v", before, read, readErr)
		}
		cancel()
		if err := <-queued; !errors.Is(err, context.Canceled) {
			t.Fatalf("queued write: %v", err)
		}
		v.drain()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if readErr != nil || string(read) != second || l.q.fleet.Targets["cpu"].Version != "two" || l.applied != base+1 {
			t.Fatalf("memory and SQLite diverged: %s %v %+v at %d", read, readErr, l.q.fleet, l.applied)
		}
		for _, d := range v.drivers[1:] {
			if err := d.LocalSnapshot(func(tx *store.Tx) error {
				b, err := readSetting(tx, key)
				if err == nil && string(b) != second {
					t.Errorf("replica setting: %s", b)
				}
				return err
			}); err != nil {
				t.Fatal(err)
			}
		}
		go func() { done <- l.SetSetting(op, key, []byte(second)) }()
		v.drain()
		if err := <-done; err != nil || l.applied != base+1 {
			t.Fatalf("retry consumed a sequence: %v", err)
		}
		go func() { done <- l.SetSetting(op, key, []byte(first)) }()
		v.drain()
		if err := <-done; !errors.Is(err, store.ErrOperationConflict) {
			t.Fatalf("changed request reused a receipt: %v", err)
		}
		go func() { _, err := stale.Setting(t.Context(), key); done <- err }()
		v.drain()
		if err := <-done; !errors.Is(err, shared.ErrUnavailable) {
			t.Fatalf("stale image served a read: %v", err)
		}
		go func() { done <- stale.SetSetting(WithOperationID(t.Context(), "stale"), key, nil) }()
		v.drain()
		if err := <-done; !errors.Is(err, shared.ErrUnavailable) {
			t.Fatalf("stale image proposed a write: %v", err)
		}
	})
}
