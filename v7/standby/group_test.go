package standby

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
)

func identity(t *testing.T) *tls.Certificate {
	t.Helper()
	public, key, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	c := &x509.Certificate{SerialNumber: big.NewInt(1)}
	der, err := x509.CreateCertificate(rand.Reader, c, c, public, key)
	must(t, err)
	return &tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// fleet is a group whose members run here. Its clock moves only when told.
type fleet struct {
	t        *testing.T
	id       *tls.Certificate
	now      time.Time
	machines []Machine
	members  map[string]*queue
	leader   string
	group    *Group
	starts   int
}

func (f *fleet) start(machine string, seeds bool) {
	f.t.Helper()
	f.starts++
	c := Config{ID: fmt.Sprintf("%s/%d", machine, f.starts), Listen: address(f.t), Identity: f.id, Queue: take(f.t, f.t.TempDir()), Joins: !seeds, Silence: 300 * time.Millisecond}
	if seeds {
		seed(f.t, c)
	}
	n, err := Start(c)
	must(f.t, err)
	f.members[machine] = &queue{Node: n}
	if seeds {
		f.lead(machine)
	}
}

// later lets time go by in which everyone else was heard.
func (f *fleet) later() {
	f.now = f.now.Add(goneFor)
	for name, q := range f.members {
		f.group.heard[raft.ServerID(q.cfg.ID)] = heard{Report{Applied: q.Raft.AppliedIndex(), Home: name == "home"}, f.now}
	}
	for _, m := range f.machines {
		f.group.asked[m.ID] = f.now
	}
}

func (f *fleet) lead(machine string) {
	f.t.Helper()
	f.members[machine].lead(f.t)
	f.leader = machine
	f.group = &Group{Node: f.members[machine].Node, Home: machine == "home", Machines: func() []Machine { return f.machines }, Now: func() time.Time { return f.now }}
}

// run is some seconds in the life of the group.
func (f *fleet) run() (moveTo raft.ServerID) {
	f.t.Helper()
	for range 20 {
		for _, m := range f.machines {
			q := f.members[m.ID]
			if begin, end := f.group.Ask(m.ID, q != nil); begin {
				f.start(m.ID, false)
			} else if end {
				must(f.t, q.Close())
				delete(f.members, m.ID)
			}
		}
		for name, q := range f.members {
			if name == f.leader {
				continue
			}
			_, port, _ := net.SplitHostPort(q.cfg.Listen)
			p, _ := net.LookupPort("tcp", port)
			f.group.Hear(Report{ID: q.cfg.ID, Port: p, Applied: q.Raft.AppliedIndex(), Home: name == "home"}, net.IPv4(127, 0, 0, 1), net.IPv4(127, 0, 0, 1))
		}
		if to := f.group.Step(); to != "" {
			moveTo = to
		}
		f.now = f.now.Add(ReportEvery)
		time.Sleep(50 * time.Millisecond)
	}
	return moveTo
}

func (f *fleet) want(votes, copies string) {
	f.t.Helper()
	var v, c []string
	for _, m := range f.machines {
		for _, s := range f.group.Node.Servers() {
			if MachineOf(s.ID) == m.ID && s.Suffrage == raft.Voter {
				v = append(v, m.ID)
			} else if MachineOf(s.ID) == m.ID {
				c = append(c, m.ID)
			}
		}
	}
	if got := strings.Join(v, " "); got != votes || strings.Join(c, " ") != copies {
		f.t.Fatalf("votes: %s, copies: %s; want %s and %s", got, strings.Join(c, " "), votes, copies)
	}
}

// The group finds its members, replaces one that dies, and goes home.
func TestTheGroupKeepsThreeMembers(t *testing.T) {
	t.Parallel()
	f := &fleet{t: t, id: identity(t), now: time.Unix(1_800_000_000, 0), members: map[string]*queue{},
		machines: []Machine{{"home", true, true}, {"b", true, true}, {"laptop", false, true}}}
	f.start("home", true)
	f.run()
	f.want("home", "b") // two machines: one decides, the other has a copy

	f.machines = append(f.machines, Machine{"c", true, true}, Machine{"d", true, true})
	put(t, f.members["home"].db, "a", "kept")
	f.run()
	f.want("home b c", "")

	// Its owner wants to say when another takes over, and then not any more.
	f.group.Votes = func() bool { return false }
	f.run()
	f.want("home", "b c")
	f.group.Votes = nil
	f.run()
	f.want("home b c", "")

	// A program without the queue's identity gets nowhere.
	l, err := newLink("127.0.0.1:0", *identity(t))
	must(t, err)
	defer l.Close()
	if c, err := l.Dial(raft.ServerAddress(f.members["b"].cfg.Listen), time.Second); err == nil {
		if _, err = c.Read(make([]byte, 1)); err == nil || strings.Contains(err.Error(), "timeout") {
			t.Error("a stranger was let in")
		}
		c.Close()
	}

	must(t, f.members["b"].Raft.Shutdown().Error()) // it dies
	delete(f.members, "b")
	f.run()
	f.want("home b c", "") // perhaps only for a moment
	f.later()
	f.run()
	f.want("home c d", "")

	// Its home goes away for a moment, and gets the queue back.
	home := f.members["home"]
	put(t, home.db, "a", "moved")
	// On a busy computer a move can run out of time. The queue then stays.
	for err := errors.New("not yet"); err != nil; {
		if err = home.Move(raft.ServerID(f.members["c"].cfg.ID)); err != nil {
			t.Log(err)
			must(t, t.Context().Err())
			put(t, home.db, "a", "moved")
		}
	}
	f.lead("c")
	if get(t, f.members["c"].db, "a") != "moved" {
		t.Error("a decision is lost")
	}
	home.db.Close()
	must(t, home.Close())
	c := home.cfg
	c.Queue = take(t, strings.TrimSuffix(c.Queue.Dir(), "/standby"))
	n, err := Start(c)
	must(t, err)
	f.members["home"] = &queue{Node: n}
	if to := f.run(); to != "" {
		t.Fatalf("it moves to %s at once", to)
	}
	f.later()
	if to := f.run(); MachineOf(to) != "home" {
		t.Fatalf("it moves to %q, not home", to)
	}

	// The owner wants none on two of them: one decides alone again.
	for i := range f.machines {
		f.machines[i].Fit = f.machines[i].ID == "home" || f.machines[i].ID == "c"
	}
	f.run()
	f.want("c", "home")
	f.members["c"].db.Close()
	for _, q := range f.members {
		must(t, q.Close())
	}
}
