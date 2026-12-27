package standby

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"io"
	"log"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/raft"
)

// link is how members reach each other: TLS 1.3, where both sides show the
// queue's own joining identity. Only members hold its key.
type link struct {
	net.Listener
	config func(protocol string) (*tls.Config, error)
	heard  map[string]chan net.Conn // by protocol
	over   chan struct{}
	end    sync.Once
}

// linkProtocol goes with the group's lineage. No other listener with this
// identity takes its connections, and neither does a member of another group:
// a queue restored from a copy or backup must not hear from the one before it.
const linkProtocol = "mycelium-standby/"

// keyProtocol asks for the key to the queue's copies: see Node.AskKey.
const keyProtocol = "mycelium-standby-key/"

var errStranger = errors.New("standby: not a member of this queue")

// newLink listens for both protocols, or for only one.
func newLink(addr string, id tls.Certificate, only string, lineage func() (string, error)) (*link, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	config := func(only string) (*tls.Config, error) {
		line, err := lineage()
		if err != nil || line == "" { // a new member that has yet to hear it
			return nil, errors.Join(errStranger, err)
		}
		protocols := []string{linkProtocol + line, keyProtocol + line}
		if only != "" {
			protocols = []string{only + line}
		}
		return &tls.Config{
			MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{id}, NextProtos: protocols,
			ClientAuth: tls.RequireAnyClientCert, InsecureSkipVerify: true, // the exact check below replaces both
			VerifyConnection: func(s tls.ConnectionState) error {
				if !slices.Contains(protocols, s.NegotiatedProtocol) || len(s.PeerCertificates) == 0 || !bytes.Equal(s.PeerCertificates[0].Raw, id.Certificate[0]) {
					return errStranger
				}
				return nil
			},
		}, nil
	}
	serve := &tls.Config{GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) { return config(only) }}
	in := &link{Listener: tls.NewListener(l, serve), config: config, over: make(chan struct{}),
		heard: map[string]chan net.Conn{linkProtocol: make(chan net.Conn), keyProtocol: make(chan net.Conn)}}
	go in.hear()
	return in, nil
}

func (l *link) hear() {
	for {
		c, err := l.Listener.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		} else if err != nil {
			log.Printf("standby: %v", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			t := c.(*tls.Conn)
			if err := t.HandshakeContext(ctx); err != nil {
				c.Close()
				return
			}
			said := t.ConnectionState().NegotiatedProtocol
			select {
			case l.heard[said[:strings.Index(said, "/")+1]] <- c:
			case <-l.over:
				c.Close()
			}
		}()
	}
}

func (l *link) accept(protocol string) (net.Conn, error) {
	select {
	case c := <-l.heard[protocol]:
		return c, nil
	case <-l.over:
		return nil, net.ErrClosed
	}
}

// Accept takes the next connection of raft's.
func (l *link) Accept() (net.Conn, error) { return l.accept(linkProtocol) }

func (l *link) Close() error {
	// GiveKey returns as soon as over closes. Its caller needs the port back.
	var err error
	l.end.Do(func() {
		err = l.Listener.Close()
		close(l.over)
	})
	return err
}

func (l *link) Dial(to raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	return l.dial(linkProtocol, to, timeout)
}

func (l *link) dial(protocol string, to raft.ServerAddress, timeout time.Duration) (net.Conn, error) {
	c, err := l.config(protocol)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return (&tls.Dialer{Config: c}).DialContext(ctx, "tcp", string(to))
}

// giveKey hands the key to the members that ask. Without it on this machine they
// hear so at once.
func (l *link) giveKey(members func() []raft.Server, key func() string) {
	for {
		c, err := l.accept(keyProtocol)
		if err != nil {
			return
		}
		c.SetDeadline(time.Now().Add(2 * time.Second))
		from, _, _ := net.SplitHostPort(c.RemoteAddr().String())
		if key != nil && slices.ContainsFunc(members(), func(s raft.Server) bool {
			at, _, _ := net.SplitHostPort(string(s.Address))
			return at == from
		}) {
			io.WriteString(c, key())
		}
		c.Close()
	}
}

// GiveKey does only that until ctx ends, for a home that can't take part. The
// others may all have started anew, and wait for the key, as it does for them. To
// raft it isn't there, so nobody hands it the lead.
func GiveKey(ctx context.Context, c Config, members []raft.Server) {
	l, err := newLink(c.Listen, *c.Identity, keyProtocol, func() (string, error) { return Lineage(c.Queue) })
	if err != nil {
		log.Printf("standby: %v", err)
		return
	}
	defer context.AfterFunc(ctx, func() { l.Close() })()
	l.giveKey(func() []raft.Server { return members }, c.Key)
}

// AskKey asks the other members for the key to the queue's copies. The queue's
// home keeps it on disk, and may be up with a copy that can't run the queue, so
// that nothing but this link answers there.
func (n *Node) AskKey() string {
	for _, s := range n.Servers() {
		if n.link == nil || s.ID == n.ID() {
			continue
		}
		c, err := n.link.dial(keyProtocol, s.Address, 2*time.Second)
		if err != nil {
			continue
		}
		c.SetDeadline(time.Now().Add(2 * time.Second))
		key, _ := io.ReadAll(io.LimitReader(c, 1<<10))
		c.Close()
		if len(key) > 0 {
			return string(key)
		}
	}
	return ""
}
