package shared

import (
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/contract"
)

func TestAsyncStorageOrder(t *testing.T) {
	m := newRehearsalMember(t, 2)
	clock := contract.NewFakeClock(time.Unix(100, 0))
	cfg := Config{Clock: clock, Transport: &link{closed: make(chan struct{})}, ReplicaID: testReplicaID(2), LocalTimeout: time.Second, CommitTimeout: 2 * time.Second}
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
