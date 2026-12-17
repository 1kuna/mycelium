package shared

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"time"
)

// Enrollment supplies a distinct pinned leaf for each member. Addresses
// can change independently of the durable identity and cluster.
type peerIdentity struct {
	cluster       [16]byte
	local, remote uint64
	certificate   tls.Certificate
	peer          *x509.Certificate
}

func PeerName(cluster [16]byte, member uint64) string {
	return fmt.Sprintf("%d.%x.queue.invalid", member, cluster)
}

var errPeerIdentity = errors.New("shared: peer identity mismatch")

type peerLane uint8

const (
	controlPeer peerLane = iota + 1
	bulkPeer
)

// The frames are unchanged. The protocol name attests to the executor
// support needed to confirm a check-in that spills its edit log.
func checkinSpillProtocol(lane peerLane) string {
	return fmt.Sprintf("myce-raft/1+checkin-spill/%d", lane)
}

func (id peerIdentity) tlsConfig(lane peerLane, server bool) (*tls.Config, error) {
	if id.local == 0 || id.remote == 0 || id.local == id.remote || id.cluster == [16]byte{} || id.peer == nil || len(id.certificate.Certificate) == 0 {
		return nil, errPeerIdentity
	}
	name := PeerName(id.cluster, id.remote)
	if len(id.peer.DNSNames) != 1 || id.peer.DNSNames[0] != name {
		return nil, errPeerIdentity
	}
	local, err := x509.ParseCertificate(id.certificate.Certificate[0])
	if err != nil || len(local.DNSNames) != 1 || local.DNSNames[0] != PeerName(id.cluster, id.local) {
		return nil, errPeerIdentity
	}
	roots := x509.NewCertPool()
	roots.AddCert(id.peer)
	pin := sha256.Sum256(id.peer.Raw)
	legacy := fmt.Sprintf("myce-raft/1/%d", lane)
	spill := checkinSpillProtocol(lane)
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{id.certificate},
		NextProtos: []string{spill, legacy}, SessionTicketsDisabled: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			if (state.NegotiatedProtocol != spill && state.NegotiatedProtocol != legacy) || len(state.PeerCertificates) != 1 || sha256.Sum256(state.PeerCertificates[0].Raw) != pin {
				return errPeerIdentity
			}
			return nil
		},
	}
	if server {
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
		cfg.ClientCAs = roots
	} else {
		cfg.RootCAs = roots
		cfg.ServerName = name
	}
	return cfg, nil
}

// One outgoing pair has one writer per socket. Bulk credits travel back
// over the bulk socket. No reader or credit wait can hold up a vote.
type peerSockets struct {
	control, bulk    *tls.Conn
	boot, connection [16]byte
}

func (s *peerSockets) close() {
	// Closing the underlying sockets also interrupts stalled TLS writes.
	for _, conn := range []*tls.Conn{s.control, s.bulk} {
		if conn != nil {
			conn.NetConn().Close()
		}
	}
}

// Establish the control lane first. Its TLS exporter binds the second
// connection to this exact handshake, including across same-boot redials.
// Both sides acknowledge the binding before either socket admits frames.
func (id peerIdentity) pair(ctx context.Context, progress time.Duration, server bool, boot [16]byte, open func(context.Context, peerLane) (net.Conn, error)) (_ *peerSockets, err error) {
	var cancel context.CancelFunc
	if !server {
		ctx, cancel = context.WithTimeout(ctx, progress)
		defer cancel()
	}
	s := &peerSockets{boot: boot}
	defer func() {
		if err != nil {
			s.close()
		}
	}()
	for _, lane := range []peerLane{controlPeer, bulkPeer} {
		cfg, err := id.tlsConfig(lane, server)
		if err != nil {
			return nil, err
		}
		raw, err := open(ctx, lane)
		if err != nil {
			return nil, err
		}
		// Idle accept is interruptible by closing the listener. Its progress
		// budget starts on the first accepted socket and covers both handshakes.
		if server && lane == controlPeer {
			ctx, cancel = context.WithTimeout(ctx, progress)
			defer cancel()
		}
		var conn *tls.Conn
		if server {
			conn = tls.Server(raw, cfg)
		} else {
			conn = tls.Client(raw, cfg)
		}
		if lane == controlPeer {
			s.control = conn
		} else {
			s.bulk = conn
		}
		deadline, _ := ctx.Deadline()
		if err := conn.SetDeadline(deadline); err != nil {
			return nil, err
		}
		if err := conn.HandshakeContext(ctx); err != nil {
			return nil, err
		}
		if lane == controlPeer {
			state := conn.ConnectionState()
			key, err := state.ExportKeyingMaterial("myce-raft-pair", id.cluster[:], 16)
			if err != nil {
				return nil, err
			}
			copy(s.connection[:], key)
		}
		if err := s.bind(conn, server, lane, id); err != nil {
			return nil, err
		}
		if err := conn.SetDeadline(time.Time{}); err != nil {
			return nil, err
		}
	}
	return s, nil
}

type peerBinding struct {
	Boot, Connection [16]byte
}

func (s *peerSockets) bind(conn net.Conn, server bool, lane peerLane, id peerIdentity) error {
	expected := peerBinding{s.boot, s.connection}
	if !server {
		if err := binary.Write(conn, binary.BigEndian, expected); err != nil {
			return err
		}
	}
	var got peerBinding
	if err := binary.Read(conn, binary.BigEndian, &got); err != nil {
		return err
	}
	if server && lane == controlPeer {
		if binary.BigEndian.Uint64(got.Boot[:8]) != id.remote || binary.BigEndian.Uint64(got.Boot[8:]) == 0 {
			return errPeerIdentity
		}
		s.boot = got.Boot
		expected.Boot = got.Boot
	}
	if got != expected {
		return errPeerIdentity
	}
	if server {
		return binary.Write(conn, binary.BigEndian, got)
	}
	return nil
}
