package shared

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"sync/atomic"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
)

// A listener is dedicated to one enrolled sender. A stalled or
// unrecognized TLS client can occupy only that peer's handshake slot.
type peerEndpoint struct {
	member      uint64
	certificate *x509.Certificate
	listen      *net.TCPListener
	address     string
}

type peerRoute struct {
	peerEndpoint
	identity peerIdentity
	writer   atomic.Pointer[peerWriter]
	ready    chan struct{}
}

type peerNetwork struct {
	ctx    context.Context
	cancel context.CancelFunc
	routes map[uint64]*peerRoute
	limits peerLimits
}

func (n *peerNetwork) checkinSpillReady() bool {
	protocol := checkinSpillProtocol(controlPeer)
	for _, route := range n.routes {
		w := route.writer.Load()
		if w == nil || w.sockets.control.ConnectionState().NegotiatedProtocol != protocol {
			return false
		}
	}
	return true
}

func newPeerNetwork(ctx context.Context, cluster [16]byte, member uint64, certificate tls.Certificate, peers []peerEndpoint, limits peerLimits) (*peerNetwork, error) {
	if !limits.valid() || len(peers) == 0 || len(peers) >= maxMembers {
		return nil, ErrInvalidBootstrap
	}
	routes := make(map[uint64]*peerRoute, len(peers))
	for _, peer := range peers {
		identity := peerIdentity{cluster, member, peer.member, certificate, peer.certificate}
		if peer.listen == nil || peer.address == "" || routes[peer.member] != nil {
			return nil, ErrInvalidBootstrap
		}
		if _, err := identity.tlsConfig(controlPeer, true); err != nil {
			return nil, err
		}
		routes[peer.member] = &peerRoute{peerEndpoint: peer, identity: identity, ready: make(chan struct{})}
	}
	ctx, cancel := context.WithCancel(ctx)
	return &peerNetwork{ctx, cancel, routes, limits}, nil
}

func (n *peerNetwork) start(driver *asyncDriver) {
	for _, route := range n.routes {
		driver.workers.Go(func() { n.connect(driver, route, false) })
		driver.workers.Go(func() { n.connect(driver, route, true) })
	}
}

func (n *peerNetwork) connect(driver *asyncDriver, r *peerRoute, server bool) {
	if server {
		stop := context.AfterFunc(n.ctx, func() { r.listen.Close() })
		defer stop()
		defer r.listen.Close()
	}
	for n.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(n.ctx, n.limits.progress)
		sockets, err := r.identity.pair(ctx, server, driver.boot, func(ctx context.Context, lane peerLane) (net.Conn, error) {
			var c *net.TCPConn
			if server {
				until, _ := ctx.Deadline()
				if err := r.listen.SetDeadline(until); err != nil {
					return nil, err
				}
				conn, err := r.listen.AcceptTCP()
				if err != nil {
					return nil, err
				}
				c = conn
			} else {
				var dialer net.Dialer
				conn, err := dialer.DialContext(ctx, "tcp", r.address)
				if err != nil {
					return nil, err
				}
				c = conn.(*net.TCPConn)
			}
			if err := c.SetWriteBuffer(128 << 10); err != nil {
				c.Close()
				return nil, err
			}
			if err := c.SetReadBuffer(128 << 10); err != nil {
				c.Close()
				return nil, err
			}
			return c, nil
		})
		cancel()
		if err == nil {
			if server {
				reader := peerReader{r.identity, sockets, n.limits, driver}
				reader.run(n.ctx)
			} else {
				w := newPeerWriter(r.identity, n.limits, sockets, driver.owner.member.files)
				r.writer.Store(w)
				select {
				case <-r.ready:
				default:
					close(r.ready)
				}
				w.run(n.ctx)
				r.writer.Store(nil)
				select {
				case driver.control <- peerEvent{from: r.member, unreachable: true}:
				case <-n.ctx.Done():
					return
				}
			}
		}
		select {
		case <-n.ctx.Done():
			return
		case <-time.After(min(n.limits.progress/4, 250*time.Millisecond)):
		}
	}
}

func (n *peerNetwork) active(member uint64) (*peerWriter, error) {
	if route := n.routes[member]; route != nil && n.ctx.Err() == nil {
		if w := route.writer.Load(); w != nil {
			return w, nil
		}
	}
	return nil, ErrUnavailable
}

func (n *peerNetwork) send(m pb.Message) error {
	w, err := n.active(m.To)
	if err != nil {
		return err
	}
	return w.enqueue(m, false, nil)
}

func (n *peerNetwork) prepare(peer uint64, entry pb.Entry) error {
	w, err := n.active(peer)
	if err != nil {
		return err
	}
	return w.prepare(entry)
}

func (n *peerNetwork) reply(id transferID, ack confirmation) error {
	w, err := n.active(id.From)
	if err != nil {
		return err
	}
	return w.reply(ack)
}

// Only the boot probe uses Node's legacy transport signature. Lack of
// admission leaves the voter fenced until its next successful probe.
func (n *peerNetwork) Send(to uint64, data []byte) {
	var m pb.Message
	if len(data) <= maxAppendFrame && m.Unmarshal(data) == nil && m.Term == 0 && m.To == to {
		n.send(m)
	}
}

func (n *peerNetwork) Disconnect() { n.cancel() }
