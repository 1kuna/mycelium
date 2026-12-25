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
	config func() (*tls.Config, error)
}

// linkProtocol goes with the group's lineage. No other listener with this
// identity takes its connections, and neither does a member of another group:
// a queue restored from a copy or backup must not hear from the one before it.
const linkProtocol = "mycelium-standby/"

var errStranger = errors.New("standby: not a member of this queue")

func newLink(addr string, id tls.Certificate, lineage func() (string, error)) (*link, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	config := func() (*tls.Config, error) {
		line, err := lineage()
		if err != nil || line == "" { // a new member that has yet to hear it
			return nil, errors.Join(errStranger, err)
		}
		protocol := linkProtocol + line
		return &tls.Config{
			MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{id}, NextProtos: []string{protocol},
			ClientAuth: tls.RequireAnyClientCert, InsecureSkipVerify: true, // the exact check below replaces both
			VerifyConnection: func(s tls.ConnectionState) error {
				if s.NegotiatedProtocol != protocol || len(s.PeerCertificates) == 0 || !bytes.Equal(s.PeerCertificates[0].Raw, id.Certificate[0]) {
					return errStranger
				}
				return nil
			},
		}, nil
	}
	serve := &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return config() }}
	return &link{Listener: tls.NewListener(l, serve), config: config}, nil
}

func (l *link) Dial(to raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	c, err := l.config()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return (&tls.Dialer{Config: c}).DialContext(ctx, "tcp", string(to))
}
