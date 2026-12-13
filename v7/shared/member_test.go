package shared

import (
	"context"
	"crypto/tls"
	"net"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestMemberFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	g := asyncPair{t: t}
	var certs [3]tls.Certificate
	var addresses [3][3]string
	var listeners []net.Listener
	for i := range certs {
		certs[i] = laneIdentity(t, [16]byte{1}, uint64(i+1))
		for j := range certs {
			if i == j {
				continue
			}
			l, err := net.Listen("tcp", "127.0.0.1:0")
			g.check(err)
			listeners = append(listeners, l)
			addresses[i][j] = l.Addr().String()
		}
	}
	for _, l := range listeners {
		g.check(l.Close())
	}
	events := make(chan *Member, 3)
	for i, cert := range certs {
		id := uint64(i + 1)
		fixture := newTestMember(t, id, nil)
		g.check(fixture.log.db.Close())
		fixture.log = nil
		t.Cleanup(func() { fixture.data.Close() })
		cfg := MemberConfig{ReplicaID: testReplicaID(id), Log: fixture.path, Identity: cert, Clock: contract.SystemClock{}, Tick: 50 * time.Millisecond, LocalTimeout: 3 * time.Second, CommitTimeout: 5 * time.Second, ReplayFixed: time.Second, ReplayStep: time.Millisecond, BulkBytesPerSecond: 64 << 20, SnapshotBytes: 128 << 20}
		for j, other := range certs {
			if i != j {
				cfg.Peers = append(cfg.Peers, Peer{uint64(j + 1), other.Leaf, addresses[i][j], addresses[j][i]})
			}
		}
		m, err := OpenMember(ctx, cfg, fixture.program())
		g.check(err)
		t.Cleanup(func() {
			if err := m.Close(); err != nil {
				t.Error(err)
			}
		})
		go func() {
			for {
				select {
				case <-m.LeadershipChanged():
					select {
					case events <- m:
					case <-ctx.Done():
						return
					}
				case <-m.Done():
					return
				}
			}
		}()
	}
	var previous uint64
	for round := uint64(1); round <= 2; round++ {
		var leader *Member
		for leader == nil {
			select {
			case m := <-events:
				if m.LeaderTerm() > previous {
					leader = m
				}
			case <-ctx.Done():
				t.Fatal("no elected successor", ctx.Err())
			}
		}
		term := leader.LeaderTerm()
		c := g.callAt(ctx, term)
		_, root, err := leader.Decide(ctx, term, c.input, c.src, c.choices, false, nil)
		g.check(err)
		read, err := leader.Barrier(ctx, term)
		g.check(err)
		if read != root || root.Sequence != round {
			t.Fatalf("read after decision: %+v want %+v at sequence %d", read, root, round)
		}
		previous = term
		g.check(leader.Close())
	}
}
