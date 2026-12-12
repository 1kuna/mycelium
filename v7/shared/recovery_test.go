package shared

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"modernc.org/sqlite"
)

var barrierID atomic.Uint64

func TestBlockedVoter(t *testing.T) {
	for _, id := range []uint64{1, 2, 3} {
		t.Run(fmt.Sprint(id), func(t *testing.T) {
			// Stop inside the actual SQLite insert. The Raft owner cannot
			// process even a tick while this write is outstanding.
			entered, release := make(chan struct{}), make(chan struct{})
			name := fmt.Sprintf("stall_%d", barrierID.Add(1))
			sqlite.MustRegisterScalarFunction(name, 0, func(*sqlite.FunctionContext, []driver.Value) (driver.Value, error) {
				close(entered)
				<-release
				return nil, nil
			})
			m := cluster(t)
			leader := m.campaign()
			slow := m.peers[id].node
			if _, err := slow.log.db.Exec("CREATE TEMP TRIGGER stall BEFORE INSERT ON entries BEGIN SELECT " + name + "(); END"); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			if id == 1 {
				term := leader.LeaderTerm()
				go func() { done <- leader.Propose(term, []byte("blocked")) }()
			} else {
				m.propose(leader, "healthy")
				for i, msg := range m.queue {
					if msg.to == id && msg.kind == pb.MsgApp {
						m.queue = slices.Delete(m.queue, i, i+1)
						go func() { done <- slow.Step(1, msg.data) }()
						break
					}
				}
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			defer func() {
				close(release)
				select {
				case err := <-done:
					if !errors.Is(err, ErrWithdrawn) {
						t.Errorf("blocked owner resumed: %v", err)
					}
				case <-ctx.Done():
					t.Error("owner did not exit")
				}
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("owner never reached disk barrier")
			}
			m.clock.Advance(3 * time.Second)
			select {
			case <-slow.cfg.Transport.(*link).closed:
			case <-ctx.Done():
				t.Fatal("watchdog waited for disk")
			}
			if id == 1 {
				m.propose(m.successor(), "healthy")
			}
			m.drain()
			for _, r := range m.peers[1:] {
				if r.node != slow && !slices.Equal(r.values, []string{"healthy"}) {
					t.Fatalf("peer %d applied %v before unblocking", r.id.Member, r.values)
				}
			}
		})
	}
}

func TestRestartReplaysOnlyCommittedSuffix(t *testing.T) {
	m := cluster(t)
	leader := m.campaign()
	m.propose(leader, "first")
	m.drain()
	interrupted := errors.New("crash after durable commit")
	leader.cfg.Apply = func(pb.Entry) error { return interrupted }
	m.propose(leader, "second")
	var err error
	for len(m.queue) > 0 && err == nil {
		p := m.queue[0]
		m.queue = m.queue[1:]
		err = m.deliver(p)
	}
	if !errors.Is(err, interrupted) || leader.log.hard.Commit != m.peers[1].applied+1 {
		t.Fatalf("missed committed suffix: %v", err)
	}
	m.queue = nil
	for range 2 {
		m.stop(1)
		m.start(1)
		if !slices.Equal(m.peers[1].values, []string{"first", "second"}) {
			t.Fatalf("recovered %v", m.peers[1].values)
		}
	}
}

func TestPersistReplacesSuffixAtomically(t *testing.T) {
	path := filepath.Join(t.TempDir(), "raft.db")
	id := Identity{"test", 1}
	conf := pb.ConfState{Voters: []uint64{1, 2, 3}}
	if err := Bootstrap(path, id, conf); err != nil {
		t.Fatal(err)
	}
	if Bootstrap(path, id, conf) == nil {
		t.Fatal("bootstrapped over existing state")
	}
	if _, err := openLog(path, Identity{"test", 2}); err == nil {
		t.Fatal("reused another member's vote")
	}
	log, err := openLog(path, id)
	if err != nil {
		t.Fatal(err)
	}
	defer log.db.Close()
	first := raft.Ready{
		HardState: pb.HardState{Term: 2, Vote: 1, Commit: 2},
		Entries:   []pb.Entry{{Index: 2, Term: 2}, {Index: 3, Term: 2}, {Index: 4, Term: 2}},
	}
	if err := log.persist(first); err != nil {
		t.Fatal(err)
	}
	if _, err := log.db.Exec("CREATE TEMP TRIGGER fault BEFORE UPDATE ON member BEGIN SELECT RAISE(ABORT,'disk'); END"); err != nil {
		t.Fatal(err)
	}
	replacement := raft.Ready{
		HardState: pb.HardState{Term: 3, Vote: 2, Commit: 3},
		Entries:   []pb.Entry{{Index: 3, Term: 3}},
	}
	if log.persist(replacement) == nil {
		t.Fatal("failed hard state write reported success")
	}
	if err := log.db.Close(); err != nil {
		t.Fatal(err)
	}
	log, err = openLog(path, id)
	if err != nil {
		t.Fatal(err)
	}
	defer log.db.Close()
	if term, err := log.Term(3); err != nil || term != 2 || log.last != 4 || log.hard != first.HardState {
		t.Fatalf("torn suffix %d %v %v", term, log.hard, err)
	}
	if err := log.persist(replacement); err != nil {
		t.Fatal(err)
	}
	if log.last != 3 || log.hard != replacement.HardState || log.persist(replacement) == nil {
		t.Fatal("failed to replace just the uncommitted suffix")
	}
}
