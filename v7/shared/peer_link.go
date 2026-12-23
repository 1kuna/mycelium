package shared

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
)

// One writer owns a connection incarnation. Reconnect replaces the entire
// mailbox, so partially transmitted appends never resume on another pair.
type peerWriter struct {
	id                                      peerIdentity
	limits                                  peerLimits
	sockets                                 *peerSockets
	files                                   *segments
	control, appends, validation, snapshots chan peerPacket
	closed                                  atomic.Bool
	term                                    atomic.Uint64
	sending                                 atomic.Pointer[peerBulkSend]
}

type peerBulkSend struct {
	term   uint64
	cancel context.CancelFunc
}

func newPeerWriter(id peerIdentity, limits peerLimits, sockets *peerSockets, files *segments) *peerWriter {
	return &peerWriter{id: id, limits: limits, sockets: sockets, files: files,
		control: make(chan peerPacket, 63), appends: make(chan peerPacket, 1),
		validation: make(chan peerPacket, 1), snapshots: make(chan peerPacket, 1)}
}

func (w *peerWriter) enqueue(m pb.Message, prepare bool, ack *confirmation) error {
	if w.closed.Load() {
		return ErrUnavailable
	}
	p, err := packetFor(m, prepare, ack)
	if err != nil {
		return err
	}
	lane := bulkPeer
	queue := w.appends
	switch {
	case ack != nil || prepare:
		queue = w.validation
	case controlType(m.Type):
		lane = controlPeer
		queue = w.control
	case m.Type == pb.MsgSnap:
		queue = w.snapshots
	}
	if err := p.header.validate(lane, w.id.local, w.id.remote); err != nil {
		return err
	}
	if m.Type != pb.MsgPreVote && m.Type != pb.MsgPreVoteResp {
		for term := w.term.Load(); m.Term > term; term = w.term.Load() {
			if w.term.CompareAndSwap(term, m.Term) {
				if sending := w.sending.Load(); sending != nil && sending.term < m.Term {
					sending.cancel()
					return ErrUnavailable
				}
				break
			}
		}
	}
	if lane == controlPeer {
		p.deadline = time.Now().Add(w.limits.progress)
	}
	p.context = bytes.Clone(p.context)
	// Entry bytes and recovery probes are immutable and remain reachable
	// through this single mailbox slot. The owner never copies a bulk frame.
	select {
	case queue <- p:
		return nil
	default:
		return ErrUnavailable
	}
}

func (w *peerWriter) prepare(entry pb.Entry) error {
	_, facts, err := command.Inspect(entry.Data)
	if err != nil {
		return err
	}
	return w.enqueue(pb.Message{Type: pb.MsgApp, From: w.id.local, To: w.id.remote, Term: entry.Term, Index: facts.BaseIndex, LogTerm: facts.BaseTerm, Entries: []pb.Entry{entry}}, true, nil)
}

func (w *peerWriter) reply(ack confirmation) error {
	return w.enqueue(pb.Message{Type: pb.MsgAppResp, From: w.id.local, To: w.id.remote, Term: ack.Term}, false, &ack)
}

func (w *peerWriter) next(ctx context.Context, lane peerLane) (peerPacket, error) {
	if lane == controlPeer {
		select {
		case <-ctx.Done():
			return peerPacket{}, ctx.Err()
		case p := <-w.control:
			return p, nil
		}
	}
	select {
	case p := <-w.appends:
		return p, nil
	default:
	}
	select {
	case p := <-w.validation:
		return p, nil
	default:
	}
	select {
	case <-ctx.Done():
		return peerPacket{}, ctx.Err()
	case p := <-w.appends:
		return p, nil
	case p := <-w.validation:
		return p, nil
	case p := <-w.snapshots:
		return p, nil
	}
}

func (w *peerWriter) write(ctx context.Context, lane peerLane, disconnect context.CancelFunc) error {
	stream := peerStream{conn: w.sockets.control, limits: w.limits}
	if lane == bulkPeer {
		stream.conn = w.sockets.bulk
		stream.buffer = make([]byte, maxAppendFrame)
	}
	for {
		p, err := w.next(ctx, lane)
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			return ErrUnavailable
		}
		if lane == controlPeer {
			if err := stream.conn.SetWriteDeadline(p.deadline); err != nil {
				return err
			}
			if err := p.write(stream.conn); err != nil {
				return err
			}
			continue
		}
		if p.header.Term != 0 {
			w.sending.Store(&peerBulkSend{term: p.header.Term, cancel: disconnect})
			if p.header.Term < w.term.Load() {
				return ErrUnavailable
			}
		}
		err = stream.send(ctx, w.files, p)
		w.sending.Store(nil)
		if err != nil {
			return err
		}
	}
}

func (w *peerWriter) run(ctx context.Context) {
	defer w.closed.Store(true)
	w.sockets.run(ctx, w.write, true)
}

// Any failed lane cancels the connection. Closing the sockets on context
// cancellation also interrupts a stalled credit read or write.
func (s *peerSockets) run(ctx context.Context, run func(context.Context, peerLane, context.CancelFunc) error, watchIdle bool) {
	ctx, cancel := context.WithCancel(ctx)
	closeSockets := sync.OnceFunc(s.close)
	defer closeSockets()
	stop := context.AfterFunc(ctx, closeSockets)
	defer stop()
	var wg sync.WaitGroup
	if watchIdle {
		// Notice the receiver closing an idle pair before the next send.
		wg.Go(func() {
			defer cancel()
			var data [1]byte
			s.control.Read(data[:])
		})
	}
	wg.Go(func() {
		defer cancel()
		run(ctx, controlPeer, cancel)
	})
	run(ctx, bulkPeer, cancel)
	cancel()
	wg.Wait()
}

type peerReader struct {
	id      peerIdentity
	sockets *peerSockets
	limits  peerLimits
	driver  *asyncDriver
}

func (r *peerReader) run(ctx context.Context) {
	s := r.sockets
	ready := make(chan struct{})
	event := peerEvent{from: r.id.remote, connected: true, boot: s.boot, connection: s.connection, accepted: ready}
	select {
	case r.driver.control <- event:
	case <-ctx.Done():
		s.close()
		return
	}
	select {
	case <-ready:
	case <-ctx.Done():
		s.close()
		return
	}
	s.run(ctx, r.read, false)
	select {
	case r.driver.control <- peerEvent{from: r.id.remote, connection: s.connection, disconnected: true}:
	case <-ctx.Done():
	}
}

func (r *peerReader) read(ctx context.Context, lane peerLane, _ context.CancelFunc) error {
	queue := r.driver.control
	stream := peerStream{conn: r.sockets.control, limits: r.limits}
	if lane == bulkPeer {
		queue = r.driver.bulk
		stream.conn = r.sockets.bulk
		stream.buffer = make([]byte, maxAppendFrame)
	}
	for {
		// An idle bulk lane is normal. Its first byte starts the frame deadline.
		if err := stream.conn.SetDeadline(time.Time{}); err != nil {
			return err
		}
		var first [1]byte
		if _, err := io.ReadFull(stream.conn, first[:]); err != nil {
			return err
		}
		if err := stream.renew(0); err != nil {
			return err
		}
		event, err := readPeerFrame(io.MultiReader(bytes.NewReader(first[:]), stream.conn), lane, r.id.remote, r.id.local)
		if err != nil {
			return err
		}
		event.boot, event.connection = r.sockets.boot, r.sockets.connection
		if lane == bulkPeer {
			if err := stream.receive(ctx, r.driver.owner.member.files, r.id.cluster, &event); err != nil {
				return err
			}
		}
		select {
		case queue <- event:
		case <-ctx.Done():
			event.release()
			return ctx.Err()
		default:
			event.release()
			return ErrUnavailable
		}
	}
}

func (e peerEvent) release() error {
	var err error
	if e.snapshot != nil {
		err = e.snapshot.Close()
	}
	if e.pin != nil {
		err = errors.Join(err, e.pin.Close())
	}
	return err
}
