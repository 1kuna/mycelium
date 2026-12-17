package shared

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"

	"mycelium/v7/internal/command"
	"mycelium/v7/internal/membertest"
)

func TestPeerTransferContinuesPastTwoMinutes(t *testing.T) {
	body := bytes.Repeat([]byte{0x6b}, 160<<10)
	src, err := os.CreateTemp(t.TempDir(), "segment")
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	if _, err := src.Write(body); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		left, right := net.Pipe()
		defer left.Close()
		defer right.Close()
		limits := peerLimits{progress: time.Second, bytesPerSecond: 1 << 10, snapshotBytes: int64(len(body))}
		send := peerStream{conn: left, limits: limits, buffer: make([]byte, maxAppendFrame)}
		receive := peerStream{conn: right, limits: limits, buffer: make([]byte, maxAppendFrame)}
		sent := make(chan error, 1)
		go func() { sent <- send.sendFile(t.Context(), src, uint64(len(body))) }()
		got := make([]byte, len(body))
		err := receive.receiveFile(uint64(len(body)), func(offset uint64, part []byte) error {
			copy(got[offset:], part)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := <-sent; err != nil {
			t.Fatal(err)
		}
		if time.Since(begin) <= 2*time.Minute || !bytes.Equal(got, body) {
			t.Fatal("paced transfer did not deliver all bytes past two minutes")
		}
	})
}

func peerIdentities(t *testing.T) (peerIdentity, peerIdentity) {
	cluster := [16]byte{1}
	a, b := membertest.Identity(t, PeerName(cluster, 1), 1), membertest.Identity(t, PeerName(cluster, 2), 2)
	return peerIdentity{cluster, 1, 2, a, b.Leaf}, peerIdentity{cluster, 2, 1, b, a.Leaf}
}

func lanePair(t *testing.T, a, b peerIdentity, boot [16]byte) (*peerSockets, *peerSockets, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	type result struct {
		s   *peerSockets
		err error
	}
	accepted := make(chan result, 1)
	go func() {
		s, err := b.pair(ctx, time.Second, true, [16]byte{}, func(context.Context, peerLane) (net.Conn, error) {
			return listener.Accept()
		})
		accepted <- result{s, err}
	}()
	var dialer net.Dialer
	out, err := a.pair(ctx, time.Second, false, boot, func(ctx context.Context, lane peerLane) (net.Conn, error) {
		return dialer.DialContext(ctx, "tcp", listener.Addr().String())
	})
	if err != nil {
		listener.Close()
	}
	in := <-accepted
	if out != nil {
		t.Cleanup(out.close)
	}
	if in.s != nil {
		t.Cleanup(in.s.close)
	}
	return out, in.s, errors.Join(err, in.err)
}

func TestPeerTLSBinding(t *testing.T) {
	a, b := peerIdentities(t)
	var boot [16]byte
	binary.BigEndian.PutUint64(boot[:8], a.local)
	binary.BigEndian.PutUint64(boot[8:], 7)
	first, server, err := lanePair(t, a, b, boot)
	if err != nil {
		t.Fatal(err)
	}
	if first.connection != server.connection || first.boot != server.boot || server.boot != boot {
		t.Fatal("identity changed")
	}
	next, _, err := lanePair(t, a, b, boot)
	if err != nil || next.connection == first.connection {
		t.Fatal("redial reused binding", err)
	}
	bad := b
	bad.peer = membertest.Identity(t, PeerName(a.cluster, a.local), a.local).Leaf
	if _, _, err := lanePair(t, a, bad, boot); err == nil {
		t.Fatal("accepted another certificate with the same name")
	}
	bad = b
	bad.cluster[0]++
	if _, err := bad.tlsConfig(controlPeer, true); err == nil {
		t.Fatal("accepted foreign cluster")
	}
}

func peerListener(t *testing.T) *net.TCPListener {
	t.Helper()
	l, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

type peerAcceptContext struct {
	context.Context
	accepting chan struct{}
}

func (c peerAcceptContext) Deadline() (time.Time, bool) {
	select {
	case c.accepting <- struct{}{}:
	default:
	}
	return c.Context.Deadline()
}

func TestPeerListenerLifetime(t *testing.T) {
	for _, name := range []string{"idle", "partial pair"} {
		t.Run(name, func(t *testing.T) {
			a, b := peerIdentities(t)
			listener := peerListener(t)
			address := listener.Addr().String()
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			limits := peerLimits{progress: 500 * time.Millisecond, bytesPerSecond: 1, snapshotBytes: 1}
			// Wait for the server to enter its first accept path before
			// testing cancellation. A cancellation before start is weaker.
			waiting := peerAcceptContext{ctx, make(chan struct{}, 1)}
			n, err := newPeerNetwork(waiting, b.cluster, b.local, b.certificate, []peerEndpoint{{a.local, a.certificate.Leaf, listener, address}}, limits)
			if err != nil {
				t.Fatal(err)
			}
			d := &asyncDriver{asyncRound: &asyncRound{}, control: make(chan peerEvent, 1)}
			done := make(chan struct{})
			go func() {
				defer close(done)
				n.connect(d, n.routes[a.local], true)
			}()
			select {
			case <-waiting.accepting:
			case <-ctx.Done():
				t.Fatal("listener did not start accepting")
			}
			if name == "partial pair" {
				var boot [16]byte
				binary.BigEndian.PutUint64(boot[:8], a.local)
				boot[15] = 1
				var dialer net.Dialer
				var control net.Conn
				var withheldBulk bool
				_, err := a.pair(ctx, 3*time.Second, false, boot, func(ctx context.Context, lane peerLane) (net.Conn, error) {
					if lane == controlPeer {
						conn, err := dialer.DialContext(ctx, "tcp", address)
						control = conn
						return conn, err
					}
					withheldBulk = true
					// Withhold the bulk socket and wait for the server to
					// close the authenticated control socket on timeout.
					deadline, _ := ctx.Deadline()
					if err := control.SetReadDeadline(deadline); err != nil {
						return nil, err
					}
					var buf [1]byte
					if _, err := control.Read(buf[:]); err != nil {
						return nil, err
					}
					return nil, errors.New("unexpected data on the unpaired control socket")
				})
				if !withheldBulk || !errors.Is(err, io.EOF) || len(d.control) != 0 {
					t.Fatalf("partial pair was not discarded: %v", err)
				}
			}
			n.disconnect()
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Fatal("listener did not stop on shutdown")
			}
			if err := listener.SetDeadline(time.Now()); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("listener remained open: %v", err)
			}
		})
	}
}

func TestCheckinSpillNegotiation(t *testing.T) {
	network := &peerNetwork{routes: map[uint64]*peerRoute{2: {}, 3: {}}}
	ctx := context.WithValue(t.Context(), checkinSpillCapability{}, network.checkinSpillReady)
	if !errors.Is(RequireCheckinSpill(ctx), ErrUnavailable) {
		t.Fatal("disconnected peers counted as capable")
	}
	connect := func(member uint64, legacy bool) {
		cluster := [16]byte{1}
		a := membertest.Identity(t, PeerName(cluster, 1), 1)
		b := membertest.Identity(t, PeerName(cluster, member), member)
		client, err := (peerIdentity{cluster, 1, member, a, b.Leaf}).tlsConfig(controlPeer, false)
		if err != nil {
			t.Fatal(err)
		}
		server, err := (peerIdentity{cluster, member, 1, b, a.Leaf}).tlsConfig(controlPeer, true)
		if err != nil {
			t.Fatal(err)
		}
		if legacy {
			server.NextProtos = []string{"myce-raft/1/1"}
		}
		left, right := net.Pipe()
		t.Cleanup(func() { left.Close(); right.Close() })
		conn := tls.Client(left, client)
		handshake, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- tls.Server(right, server).HandshakeContext(handshake) }()
		if err := conn.HandshakeContext(handshake); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		network.routes[member].writer.Store(&peerWriter{sockets: &peerSockets{control: conn}})
	}
	connect(2, false)
	connect(3, true)
	if !errors.Is(RequireCheckinSpill(ctx), ErrUnavailable) {
		t.Fatal("legacy peer counted as capable")
	}
	connect(3, false)
	if err := RequireCheckinSpill(ctx); err != nil {
		t.Fatal(err)
	}
	if err := RequireCheckinSpill(t.Context()); err != nil {
		t.Fatal("standalone needs no peer capability", err)
	}
}

func TestPeerControlFrame(t *testing.T) {
	for _, kind := range []pb.MessageType{pb.MsgHeartbeat, pb.MsgHeartbeatResp, pb.MsgAppResp, pb.MsgVote, pb.MsgVoteResp, pb.MsgPreVote, pb.MsgPreVoteResp, pb.MsgTimeoutNow} {
		m := pb.Message{From: 1, To: 2, Type: kind, Term: 7, LogTerm: 4, Index: 5, Commit: 5, Context: []byte("barrier")}
		p, err := packetFor(m, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		var data bytes.Buffer
		if err := p.write(&data); err != nil {
			t.Fatal(err)
		}
		event, err := readPeerFrame(&data, controlPeer, 1, 2)
		if err != nil || event.message.String() != m.String() || data.Len() != 0 {
			t.Fatal(kind, err)
		}
		for _, bad := range []peerFrame{
			{From: 1, To: 2, Type: pb.MsgApp, Term: 7},
			{From: 2, To: 1, Type: kind, Term: 7},
			{From: 1, To: 2, Type: kind, Term: 7, Context: 1 << 31},
			{From: 1, To: 2, Type: kind, Term: 7, Data: 1},
		} {
			if err := binary.Write(&data, binary.BigEndian, bad); err != nil {
				t.Fatal(err)
			}
			if _, err := readPeerFrame(&data, controlPeer, 1, 2); !errors.Is(err, command.ErrFormat) && !errors.Is(err, errPeerIdentity) && !errors.Is(err, ErrFrameTooLarge) {
				t.Fatal("read beyond invalid header", err)
			}
		}
	}
}

func TestPeerBulkCreditIsolation(t *testing.T) {
	g := newAsyncPair(t)
	a, b := peerIdentities(t)
	out, in, err := lanePair(t, a, b, g.a.boot)
	g.check(err)
	limits := peerLimits{progress: 3 * time.Second, bytesPerSecond: 64 << 20, snapshotBytes: 128 << 20}
	entry, data := g.left.prepare(t, g.a.applied.Term, "true")
	g.left.receive(t, 2, entry, data, entry.Term)
	w := newPeerWriter(a, limits, out, g.left.files)
	ctx, cancel := context.WithCancel(g.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		w.run(ctx)
	}()
	defer func() { cancel(); <-done }()
	g.check(w.prepare(entry))
	// Stop at the first uncredited byte. Exercise real TLS reads while the
	// bulk writer is waiting and one following append fills its mailbox.
	g.check(in.bulk.SetReadDeadline(time.Now().Add(2 * time.Second)))
	event, err := readPeerFrame(in.bulk, bulkPeer, a.local, b.local)
	g.check(err)
	if !event.prepare {
		t.Fatal("missing preparation")
	}
	g.check(w.enqueue(event.message, false, nil))
	if !errors.Is(w.enqueue(event.message, false, nil), ErrUnavailable) {
		t.Fatal("unbounded append mailbox")
	}
	for i := range 64 {
		m := pb.Message{From: 1, To: 2, Type: pb.MsgHeartbeat, Term: entry.Term, Context: []byte{byte(i)}}
		if i%2 == 0 {
			m.Type = pb.MsgVote
		}
		g.check(w.enqueue(m, false, nil))
		g.check(in.control.SetReadDeadline(time.Now().Add(time.Second)))
		got, err := readPeerFrame(in.control, controlPeer, 1, 2)
		g.check(err)
		if got.message.Type != m.Type || !slices.Equal(got.message.Context, m.Context) {
			t.Fatal("control traffic reordered")
		}
	}
	stream := peerStream{conn: in.bulk, limits: limits, buffer: make([]byte, maxAppendFrame)}
	event.boot, event.connection = in.boot, in.connection
	g.check(stream.receive(ctx, g.right.files, b.cluster, &event))
	if event.pin == nil || event.pin.transfer.Connection != in.connection {
		t.Fatal("received an unbound preparation")
	}
	g.check(event.pin.Close())
	next, err := readPeerFrame(in.bulk, bulkPeer, 1, 2)
	g.check(err)
	if next.prepare || !bytes.Equal(next.message.Entries[0].Data, entry.Data) {
		t.Fatal("append passed its preparation")
	}
}

func TestPeerDecision(t *testing.T) {
	g := newAsyncPair(t)
	a, b := peerIdentities(t)
	left, right := peerListener(t), peerListener(t)
	ctx, cancel := context.WithCancel(g.ctx)
	defer cancel()
	limits := peerLimits{progress: time.Second, bytesPerSecond: 64 << 20, snapshotBytes: 128 << 20}
	attach := func(d *asyncDriver, id peerIdentity, in, out *net.TCPListener) *peerNetwork {
		endpoint := peerEndpoint{id.remote, id.peer, in, out.Addr().String()}
		n, err := newPeerNetwork(ctx, id.cluster, id.local, id.certificate, []peerEndpoint{endpoint}, limits)
		g.check(err)
		d.send, d.preparePeer, d.replyPeer = n.send, n.prepare, n.reply
		n.start(d)
		return n
	}
	first := attach(g.a, a, left, right)
	second := attach(g.b, b, right, left)
	for _, d := range []*asyncDriver{g.a, g.b} {
		select {
		case event := <-d.control:
			if !event.connected {
				t.Fatal("expected authenticated pair")
			}
			g.check(d.receive(ctx, event))
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	// The server publishes its connection event before the client may
	// have installed its writer.
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for !first.checkinSpillReady() || !second.checkinSpillReady() {
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	calls := []*decisionCall{g.call(ctx), g.call(ctx)}
	calls[1].src = nil
	owners := make(chan error, 2)
	for _, d := range []*asyncDriver{g.a, g.b} {
		go func() { owners <- d.run(ctx) }()
	}
	defer func() {
		cancel()
		for range 2 {
			if err := <-owners; !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}
	}()
	for _, c := range calls {
		g.a.commands <- c
		select {
		case reply := <-c.done:
			g.check(reply.err)
			if reply.root.Index != 3 || reply.root.Sequence != 1 {
				t.Fatal(reply.root)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}
