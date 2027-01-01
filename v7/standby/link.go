package standby

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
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

// roll is what a member has as the group's voters, from which entry of the log.
type roll struct {
	ID     raft.ServerID
	Index  uint64
	Voters []raft.ServerID
}

func (r roll) same(o roll) bool { return r.Index == o.Index && slices.Equal(r.Voters, o.Voters) }

func (n *Node) roll() roll {
	r := roll{ID: n.ID()}
	servers, index, err := n.logs.members()
	if err != nil {
		log.Printf("standby: %v", err)
		return r
	}
	r.Index = index
	for _, s := range servers {
		if s.Suffrage == raft.Voter {
			r.Voters = append(r.Voters, s.ID)
		}
	}
	return r
}

// answer hears what others ask over keyProtocol, one line each: "roll", or
// "key" and the ID of the member that asks for it. Only home answers that. known
// are the members it knows of, and own its roll, or nil if it takes no part.
func (l *link) answer(own func() roll, known func() []raft.Server, key func() string) {
	for {
		c, err := l.accept(keyProtocol)
		if err != nil {
			return
		}
		go func() {
			defer c.Close()
			c.SetDeadline(time.Now().Add(askWait))
			line, err := bufio.NewReader(io.LimitReader(c, 1<<10)).ReadString('\n')
			what, id, _ := strings.Cut(strings.TrimSuffix(line, "\n"), " ")
			switch {
			case err != nil:
			case what == "roll" && own != nil:
				json.NewEncoder(c).Encode(own())
			case what == "key" && key != nil && l.belongs(raft.ServerID(id), c.RemoteAddr(), own, known()):
				c.SetDeadline(time.Now().Add(askWait))
				io.WriteString(c, key())
			}
		}()
	}
}

// belongs reports whether the member id asks, from its own address, and still
// has a vote. A machine that was removed shows the same identity as the members,
// and this one may have been away meanwhile, so its own word isn't enough: the
// newest roll that anyone has must name the one that asks, and most voters in it
// must have that same roll. So must another machine, voter or not, unless this
// one takes no part and has no roll to compare. The only voter can't have been
// removed without a newer roll of its own, since it gave the next one its vote.
func (l *link) belongs(id raft.ServerID, from net.Addr, own func() roll, known []raft.Server) bool {
	host, _, _ := net.SplitHostPort(from.String())
	if !slices.ContainsFunc(known, func(s raft.Server) bool {
		at, _, _ := net.SplitHostPort(string(s.Address))
		return s.ID == id && at == host
	}) {
		return false
	}
	var rolls []roll
	if own != nil {
		rolls = append(rolls, own())
	}
	said := make(chan roll)
	for _, s := range known {
		go func() {
			var r roll
			if json.Unmarshal([]byte(l.ask(s.Address, "roll")), &r) != nil || r.ID != s.ID { // or another is there now
				r = roll{}
			}
			said <- r
		}()
	}
	for range known {
		r := <-said
		if !slices.ContainsFunc(rolls, func(o roll) bool { return o.ID == r.ID }) { // it can be known at two addresses
			rolls = append(rolls, r)
		}
	}
	newest := slices.MaxFunc(rolls, func(a, b roll) int { return cmp.Compare(a.Index, b.Index) })
	have, another := 0, own == nil
	for _, r := range rolls {
		if !r.same(newest) {
			continue
		}
		another = another || r.ID != id
		if slices.Contains(newest.Voters, r.ID) {
			have++
		}
	}
	return slices.Contains(newest.Voters, id) && another && have > len(newest.Voters)/2
}

// askWait bounds each step of a question, so that one machine that is off
// doesn't hold up the rest.
const askWait = 2 * time.Second

// ask returns the answer of the machine at that address, or "".
func (l *link) ask(at raft.ServerAddress, what string) string {
	c, err := l.dial(keyProtocol, at, askWait)
	if err != nil {
		return ""
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(3 * askWait)) // home asks the others first
	if _, err := io.WriteString(c, what+"\n"); err != nil {
		return ""
	}
	said, err := io.ReadAll(io.LimitReader(c, 1<<10))
	if err != nil {
		return ""
	}
	return string(said)
}

// GiveKey does only that until ctx ends, for a home that can't take part. The
// others may all have started anew, and wait for the key, as it does for them. To
// raft it isn't there, so nobody hands it the lead.
func GiveKey(ctx context.Context, c Config, known []raft.Server) {
	l, err := newLink(c.Listen, *c.Identity, keyProtocol, func() (string, error) { return Lineage(c.Queue) })
	if err != nil {
		log.Printf("standby: %v", err)
		return
	}
	defer context.AfterFunc(ctx, func() { l.Close() })()
	l.answer(nil, func() []raft.Server { return known }, c.Key)
}

// AskKey asks the other members for the key to the queue's copies. The queue's
// home keeps it on disk, and may be up with a copy that can't run the queue, so
// that nothing but this link answers there.
func (n *Node) AskKey() string {
	for _, s := range n.Servers() {
		if n.link == nil || s.ID == n.ID() {
			continue
		}
		if key := n.link.ask(s.Address, "key "+string(n.ID())); key != "" {
			return key
		}
	}
	return ""
}
