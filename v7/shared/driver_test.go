package shared

import (
	"context"
	"errors"
	"slices"
	"testing"
	"testing/synctest"

	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Driver owns member one. Let it finish each turn before inspecting the
// in-memory transport, including admission of a newly unblocked request.
func drive(t *testing.T, m *network, d *Driver) {
	t.Helper()
	for range 1000 {
		synctest.Wait()
		if len(m.queue) == 0 {
			return
		}
		p := m.queue[0]
		m.queue = m.queue[1:]
		var err error
		if p.to == 1 {
			err = d.Step(p.link.from, p.data)
		} else {
			err = m.deliver(p)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	t.Fatal("message storm")
}

func TestDriverSchedulesAfterCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := queueCluster(t)
		firstPeer := m.peers[1]
		cfg := firstPeer.node.cfg
		m.stop(1)
		cfg.Apply, cfg.Applied = nil, 0
		cfg.Transport = &link{1, m, make(chan struct{})}
		d, err := OpenDriver(firstPeer.path, firstPeer.queuePath, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		for range 25 {
			if err := d.Tick(); err != nil {
				t.Fatal(err)
			}
			drive(t, m, d)
			if d.LeaderTerm() != 0 {
				break
			}
		}
		term := d.LeaderTerm()
		if term == 0 {
			t.Fatal("driver failed to elect and apply a term barrier")
		}
		var order []string
		write := func(ctx context.Context, id string, priority Priority) <-chan error {
			result := make(chan error, 1)
			go func() {
				reply, err := d.Write(ctx, term, priority, store.Operation{ID: id}, func(tx *store.Tx) ([]byte, error) {
					order = append(order, id)
					return []byte(id), tx.Put(store.Settings, id, true)
				})
				if err == nil && string(reply.Value) != id {
					err = errors.New("wrong receipt")
				}
				result <- err
			}()
			synctest.Wait()
			return result
		}

		first := write(t.Context(), "first", Control)
		background := write(t.Context(), "logs", Background)
		control := write(t.Context(), "cancel", Control)
		ctx, cancel := context.WithCancel(t.Context())
		abandoned := write(ctx, "abandoned", Control)
		cancel()
		if err := <-abandoned; !errors.Is(err, context.Canceled) {
			t.Fatalf("queued cancellation: %v", err)
		}
		if err := d.Tick(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if len(order) != 0 || d.node.queue.pending == nil {
			t.Fatal("ran a writer before the first read barrier")
		}
		drive(t, m, d)
		for _, result := range []<-chan error{first, control, background} {
			if err := <-result; err != nil {
				t.Fatal(err)
			}
		}
		if !slices.Equal(order, []string{"first", "cancel", "logs"}) {
			t.Fatalf("preparation order %v", order)
		}
		for _, peer := range m.peers[2:] {
			if peer.node.queue.Seq() != 4 {
				t.Fatalf("member %d at sequence %d", peer.id.Member, peer.node.queue.Seq())
			}
		}
	})
}

func TestDriverBoundsControlBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := queueCluster(t)
		d := startDriver(m.campaign())
		m.peers[1].node = nil
		defer d.Close()
		term := d.LeaderTerm()
		// Hold the first barrier while both classes queue. Keep control
		// backlogged across two background turns, with no clock advance.
		const readers = 17
		results := make(chan error, readers+2)
		reads := 0
		var turns []int
		for range readers {
			go func() {
				_, err := d.Read(t.Context(), term, func(*store.Tx) ([]byte, error) {
					reads++
					return nil, nil
				})
				results <- err
			}()
		}
		synctest.Wait()
		for _, id := range []string{"log", "maintenance"} {
			go func() {
				_, err := d.Write(t.Context(), term, Background, store.Operation{ID: id}, func(*store.Tx) ([]byte, error) {
					turns = append(turns, reads)
					return nil, nil
				})
				results <- err
			}()
		}
		synctest.Wait()
		drive(t, m, d)
		for range readers + 2 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if reads != readers || !slices.Equal(turns, []int{8, 16}) {
			t.Fatalf("background turns after %v reads, total %d", turns, reads)
		}
	})
}

func TestDriverFencesQueuedCalls(t *testing.T) {
	for _, stop := range []string{"step down", "withdraw"} {
		t.Run(stop, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				m := queueCluster(t)
				n := m.campaign()
				d := startDriver(n)
				m.peers[1].node = nil
				defer d.Close()
				term := d.LeaderTerm()
				results := make(chan error, 2)
				go func() {
					_, err := d.Read(t.Context(), term, neverExecute)
					results <- err
				}()
				synctest.Wait()
				go func() {
					_, err := d.Write(t.Context(), term, Background, store.Operation{ID: "late"}, neverExecute)
					results <- err
				}()
				synctest.Wait()
				if n.queue.pending == nil || len(results) != 0 {
					t.Fatal("expected a pending read and a queued writer")
				}
				want := ErrUnavailable
				if stop == "withdraw" {
					want = ErrWithdrawn
					if err := d.Close(); err != nil {
						t.Fatal(err)
					}
				} else {
					msg := pb.Message{Type: pb.MsgHeartbeat, From: 2, To: 1, Term: term + 1, Commit: n.applied}
					data, err := msg.Marshal()
					if err != nil {
						t.Fatal(err)
					}
					if err := d.Step(2, data); err != nil {
						t.Fatal(err)
					}
				}
				for range 2 {
					if err := <-results; !errors.Is(err, want) {
						t.Fatalf("fence: %v, want %v", err, want)
					}
				}
				if d.LeaderTerm() != 0 {
					t.Fatal("term remained available after leadership ended")
				}
			})
		})
	}
}
