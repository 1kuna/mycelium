package standby

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"net"
	"time"

	"github.com/hashicorp/raft"
)

// link is how members reach each other: TLS 1.3, where both sides show the
// queue's own joining identity. Only members hold its key.
type link struct {
	net.Listener
	tls *tls.Config
}

const linkProtocol = "mycelium-standby" // no other listener with this identity takes its connections

var errStranger = errors.New("standby: not a member of this queue")

func newLink(addr string, id tls.Certificate) (*link, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	c := &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{id}, NextProtos: []string{linkProtocol},
		ClientAuth: tls.RequireAnyClientCert, InsecureSkipVerify: true, // the exact check below replaces both
		VerifyConnection: func(s tls.ConnectionState) error {
			if s.NegotiatedProtocol != linkProtocol || len(s.PeerCertificates) == 0 || !bytes.Equal(s.PeerCertificates[0].Raw, id.Certificate[0]) {
				return errStranger
			}
			return nil
		},
	}
	return &link{Listener: tls.NewListener(l, c), tls: c}, nil
}

func (l *link) Dial(to raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return (&tls.Dialer{Config: l.tls}).DialContext(ctx, "tcp", string(to))
}
