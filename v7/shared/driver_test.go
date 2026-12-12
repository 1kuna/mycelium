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
				}, nil)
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
				}, nil)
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

func TestDriverChargesRefusedControlTurns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := queueCluster(t)
		d := startDriver(m.campaign())
		m.peers[1].node = nil
		defer d.Close()
		term := d.LeaderTerm()
		var order []string
		record := func(name string) func(*store.Tx) ([]byte, error) {
			return func(*store.Tx) ([]byte, error) {
				order = append(order, name)
				return nil, nil
			}
		}
		results := make(chan error, 3)
		go func() {
			_, err := d.Read(t.Context(), term, record("first"))
			results <- err
		}()
		synctest.Wait()
		// A nil callback is refused by the owner before issuing ReadIndex.
		// Each refusal must still spend a turn while logs are waiting.
		refused := make(chan error, 7)
		go func() {
			_, err := d.Write(t.Context(), term, Background, store.Operation{ID: "logs"}, record("logs"), nil)
			results <- err
		}()
		for range 7 {
			go func() {
				_, err := d.Read(t.Context(), term, nil)
				refused <- err
			}()
		}
		synctest.Wait()
		go func() {
			_, err := d.Read(t.Context(), term, record("next"))
			results <- err
		}()
		drive(t, m, d)
		for range 7 {
			if err := <-refused; !errors.Is(err, ErrUnavailable) {
				t.Fatalf("expected refused control: %v", err)
			}
		}
		for range 3 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if !slices.Equal(order, []string{"first", "logs", "next"}) {
			t.Fatalf("refused controls skipped the budget: %v", order)
		}
	})
}

func TestDriverPublishesCancelledCommitOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := queueCluster(t)
		n := m.campaign()
		d := startDriver(n)
		m.peers[1].node = nil
		defer d.Close()
		term := d.LeaderTerm()
		op := store.Operation{ID: "publish"}
		var published []uint64
		publish := func(seq uint64) {
			if seq != n.queue.Seq() || n.raw.BasicStatus().Applied >= n.queue.pending.proposal {
				t.Error("publication outside the SQLite apply to Raft advance interval")
			}
			select {
			case <-n.queue.pending.ready:
				t.Error("replied before publication")
			default:
			}
			published = append(published, seq)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			_, err := d.Write(ctx, term, Control, op, func(tx *store.Tx) ([]byte, error) {
				return []byte("outcome"), tx.Put(store.Settings, "value", true)
			}, publish)
			done <- err
		}()
		synctest.Wait()
		ack := m.holdReadAck()
		if err := d.Step(ack.link.from, ack.data); err != nil {
			t.Fatal(err)
		}
		if n.queue.pending.proposal == 0 || len(published) != 0 {
			t.Fatal("expected an unpublished proposal")
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		go func() {
			reply, err := d.Write(t.Context(), term, Control, op, neverExecute, publish)
			if err == nil && (!reply.Replayed || string(reply.Value) != "outcome") {
				err = errors.New("missing replayed outcome")
			}
			done <- err
		}()
		drive(t, m, d)
		if err := <-done; err != nil || !slices.Equal(published, []uint64{2}) {
			t.Fatalf("published sequences %v: %v", published, err)
		}
	})
}

func TestDriverStepDownAtCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := queueCluster(t)
		n := m.campaign()
		d := startDriver(n)
		m.peers[1].node = nil
		defer d.Close()
		term := d.LeaderTerm()
		done := make(chan error, 1)
		go func() {
			_, err := d.Write(t.Context(), term, Control, store.Operation{ID: "admitted"}, func(tx *store.Tx) ([]byte, error) {
				return nil, tx.Put(store.Settings, "value", true)
			}, func(seq uint64) {
				t.Errorf("former leader published sequence %d", seq)
			})
			done <- err
		}()
		synctest.Wait()
		ack := m.holdReadAck()
		if err := d.Step(ack.link.from, ack.data); err != nil {
			t.Fatal(err)
		}
		p := n.queue.pending
		if p == nil || p.proposal == 0 || p.proposal != n.log.last || n.log.hard.Commit >= p.proposal {
			t.Fatal("expected a durable, uncommitted proposal")
		}
		// The successor retained the decision. Its heartbeat ends our term
		// and commits our entry in the very same Ready.
		msg := pb.Message{Type: pb.MsgHeartbeat, From: 2, To: 1, Term: term + 1, Commit: p.proposal}
		data, err := msg.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Step(2, data); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, ErrUnavailable) {
			t.Fatalf("admitted writer escaped step-down: %v", err)
		}
		if d.LeaderTerm() != 0 || n.applied != p.proposal || n.queue.Seq() != 2 {
			t.Fatal("former leader did not apply the committed proposal as a follower")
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
					_, err := d.Write(t.Context(), term, Background, store.Operation{ID: "late"}, neverExecute, nil)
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

func TestDriverSnapshotDuringStepDown(t *testing.T) {
	for _, kind := range []string{"heartbeat", "append", "fragmented"} {
		t.Run(kind, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { blockedStepDown(t, kind) })
		})
	}
}

func blockedStepDown(t *testing.T, kind string) {
	m := queueCluster(t)
	n := m.campaign()
	d := startDriver(n)
	m.peers[1].node = nil
	defer d.Close()
	term := d.LeaderTerm()
	release := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		result <- d.CurrentSnapshot(t.Context(), term, func(tx *store.Tx) error {
			_, err := tx.Sequence()
			<-release
			return err
		})
	}()
	drive(t, m, d)
	lost := n.queue.lost

	msg := pb.Message{Type: pb.MsgHeartbeat, From: 2, To: 1, Term: term + 1, Commit: n.applied}
	if kind != "heartbeat" {
		msg.Type, msg.Index, msg.LogTerm = pb.MsgApp, n.applied, term
	}
	if kind == "fragmented" {
		msg.Context = make([]byte, maxAppendFrame)
	}
	data, err := msg.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if kind == "fragmented" {
		if err := m.peers[2].node.sendParts(1, data); err != nil {
			t.Fatal(err)
		}
		if len(m.queue) < 2 {
			t.Fatal("expected multiple append frames")
		}
		for _, part := range m.queue[:len(m.queue)-1] {
			if err := d.Step(2, part.data); err != nil {
				t.Fatal(err)
			}
		}
		data = m.queue[len(m.queue)-1].data
		select {
		case <-lost:
			t.Fatal("incomplete append revoked replies")
		default:
		}
	}

	// An append blocks on the previous entry's term inside RawNode.Step.
	// A heartbeat gets as far as persisting the higher term in Ready.
	conn, err := n.log.db.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	stepped := make(chan error, 1)
	go func() { stepped <- d.Step(2, data) }()
	synctest.Wait()
	close(release)
	synctest.Wait()
	if d.LeaderTerm() != term || len(stepped) != 0 || n.log.db.Stats().WaitCount == 0 {
		t.Fatal("missed the stale cache window")
	}
	select {
	case err := <-result:
		if !errors.Is(err, ErrUnavailable) {
			t.Fatalf("snapshot escaped during blocked step-down: %v", err)
		}
	default:
		t.Fatal("late projection waited on the blocked owner")
	}
	select {
	case <-lost:
	default:
		t.Fatal("term still live during blocked step-down")
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	if err := <-stepped; err != nil {
		t.Fatal(err)
	}
}

func TestDriverSnapshotWithdrawal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := queueCluster(t)
		n := m.campaign()
		d := startDriver(n)
		m.peers[1].node = nil
		defer d.Close()
		done := make(chan error, 1)
		release := make(chan struct{})
		go func() {
			done <- d.CurrentSnapshot(t.Context(), d.LeaderTerm(), func(*store.Tx) error {
				<-release
				return nil
			})
		}()
		drive(t, m, d)
		n.progress.withdraw()
		close(release)
		if err := <-done; !errors.Is(err, ErrWithdrawn) {
			t.Fatalf("snapshot escaped withdrawal: %v", err)
		}
	})
}
