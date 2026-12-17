package shared

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"modernc.org/sqlite"

	"mycelium/v7/contract"
)

func TestAsyncStorageOrder(t *testing.T) {
	m := newRehearsalMember(t, 2)
	clock := contract.NewFakeClock(time.Unix(100, 0))
	cfg := Config{Clock: clock, Disconnect: func() {}, ReplicaID: testReplicaID(2), LocalTimeout: time.Second, CommitTimeout: 2 * time.Second}
	var sent []pb.Message
	s, err := openAsync(t.Context(), cfg, m.log, m.preparedMember, func(msg pb.Message) error { sent = append(sent, msg); return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	// Hold the only SQLite connection. Heartbeats and term lookups must
	// progress while no append result can reach the owner.
	conn, err := m.log.db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	step := func(msg pb.Message) {
		t.Helper()
		if err := s.owner.raw.Step(msg); err != nil {
			t.Fatal(err)
		}
		if err := s.ready(func(raft.ReadState) { t.Fatal("unexpected read") }, nil); err != nil {
			t.Fatal(err)
		}
	}
	step(pb.Message{Type: pb.MsgApp, From: 1, To: 2, Term: 2, Index: 1, LogTerm: 1, Commit: 2, Entries: []pb.Entry{{Index: 2, Term: 2}}})
	step(pb.Message{Type: pb.MsgHeartbeat, From: 1, To: 2, Term: 2, Commit: 2})
	if len(sent) != 1 || sent[0].Type != pb.MsgHeartbeatResp || m.data.Current().Index != 1 {
		t.Fatal("premature response or publication", sent)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	finish := func(lane *diskLane) {
		t.Helper()
		select {
		case result := <-lane.done:
			if err := s.complete(result); err != nil {
				t.Fatal(err)
			}
			if err := s.ready(func(raft.ReadState) { t.Fatal("unexpected read") }, nil); err != nil {
				t.Fatal(err)
			}
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		}
	}
	finish(&s.appendLane)
	if len(sent) != 2 || sent[1].Type != pb.MsgAppResp || s.applied.Index != 1 || s.durable != 2 {
		t.Fatal("append response order", sent)
	}
	finish(&s.applyLane)
	if m.data.Current().Index != 2 || s.applied.Index != 2 || s.owner.raw.BasicStatus().Applied != 2 {
		t.Fatal("missing publication")
	}
}

var appendStallID atomic.Uint64

func TestAsyncAppendStallDisconnects(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	name := fmt.Sprintf("stall_append_%d", appendStallID.Add(1))
	sqlite.MustRegisterScalarFunction(name, 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
		close(entered)
		<-release
		return nil, nil
	})
	m := newRehearsalMember(t, 2)
	clock := contract.NewFakeClock(time.Unix(100, 0))
	disconnected := make(chan struct{})
	cfg := Config{Clock: clock, Disconnect: func() { close(disconnected) }, ReplicaID: testReplicaID(2),
		LocalTimeout: time.Second, CommitTimeout: 10 * time.Second}
	var sent []pb.Message
	s, err := openAsync(ctx, cfg, m.log, m.preparedMember, func(msg pb.Message) error { sent = append(sent, msg); return nil })
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()

	defer unblock()
	if _, err := m.log.db.ExecContext(ctx, "CREATE TEMP TRIGGER stall BEFORE INSERT ON entries BEGIN SELECT "+name+"(); END"); err != nil {
		t.Fatal(err)
	}
	step := func(msg pb.Message) {
		t.Helper()
		if err := s.owner.raw.Step(msg); err != nil {
			t.Fatal(err)
		}
		if err := s.ready(func(raft.ReadState) { t.Fatal("unexpected read") }, nil); err != nil {
			t.Fatal(err)
		}
	}
	step(pb.Message{Type: pb.MsgApp, From: 1, To: 2, Term: 2, Index: 1, LogTerm: 1, Commit: 2, Entries: []pb.Entry{{Index: 2, Term: 2}}})
	select {
	case <-entered:
	case result := <-s.appendLane.done:
		t.Fatalf("append completed before reaching the SQLite stall: %v", result.err)
	case <-ctx.Done():
		t.Fatal("append never entered the SQLite insert")
	}
	step(pb.Message{Type: pb.MsgHeartbeat, From: 1, To: 2, Term: 2, Commit: 2})
	if len(sent) != 1 || sent[0].Type != pb.MsgHeartbeatResp {
		t.Fatalf("heartbeat could not pass the blocked append: %v", sent)
	}
	// Leave the owner idle. The watchdog itself must disconnect the member
	// at the local deadline while the SQLite insert is still blocked.
	clock.Advance(cfg.LocalTimeout)
	select {
	case <-disconnected:
	case <-ctx.Done():
		t.Fatal("watchdog waited for the blocked append")
	}
	unblock()
	select {
	case result := <-s.appendLane.done:
		if result.err != nil {
			t.Fatalf("resumed append did not reach durable storage: %v", result.err)
		}
		if err := s.complete(result); !errors.Is(err, ErrWithdrawn) {
			t.Fatalf("withdrawn owner accepted a late append completion: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("append did not finish after release")
	}
	if len(sent) != 1 || s.durable != Genesis || m.data.Current().Index != Genesis {
		t.Fatal("late append completion escaped withdrawal")
	}
}
