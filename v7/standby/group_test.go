package standby

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/contract"
	"mycelium/v7/store"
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
	line     string
	group    *Group
	full     bool // no machine has room to run the queue
	give     map[string]func() string
	off      map[string]time.Duration // how far a machine's clock is off
}

func newFleet(t *testing.T, machines ...string) *fleet {
	f := &fleet{t: t, id: identity(t), now: time.Unix(1_800_000_000, 0), members: map[string]*queue{}, off: map[string]time.Duration{}}
	for _, m := range machines {
		f.machines = append(f.machines, Machine{m, true, true})
	}
	return f
}

func (f *fleet) start(machine string, seeds bool) {
	f.t.Helper()
	c := Config{Key: f.give[machine], Machine: machine, Listen: address(f.t), Identity: f.id, Queue: take(f.t, f.t.TempDir()), Joins: !seeds, Silence: time.Second} // a Mac can take most of that over a few syncs
	if seeds {
		seed(f.t, c)
	}
	n, err := Start(c)
	must(f.t, err)
	q := &queue{Node: n}
	f.members[machine] = q
	f.t.Cleanup(func() { // before its folder goes
		if q.db != nil {
			q.db.Close()
		}
		q.Close() // or the one that runs in its place by now
	})
	if seeds {
		f.lead(machine)
		f.line, err = Lineage(c.Queue)
		must(f.t, err)
	} else {
		n.Admit(f.group.Node.Raft.CurrentTerm()) // which the leader's replies tell it, and
		must(f.t, SetLineage(c.Queue, f.line))
	}
}

// later lets time go by in which everyone else was heard.
func (f *fleet) later() {
	f.now = f.now.Add(goneFor)
	for name, q := range f.members {
		f.group.heard[raft.ServerID(q.cfg.ID)] = heard{Report: Report{Applied: q.Raft.AppliedIndex(), Home: name == "home", Ready: true}, at: f.now, same: true}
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
			if begin, end := f.group.Ask(m.ID, q != nil, f.now.Add(f.off[m.ID])); begin {
				f.start(m.ID, false)
			} else if end {
				must(f.t, q.Close())
				delete(f.members, m.ID)
			}
		}
		f.report()
		if to := f.group.Step(); to != "" {
			moveTo = to
		}
		f.now = f.now.Add(ReportEvery)
		time.Sleep(50 * time.Millisecond)
	}
	return moveTo
}

// becomes lets the group live on until it has these members, however slow this
// computer is.
func (f *fleet) becomes(votes, copies string) {
	f.t.Helper()
	for start := time.Now(); ; {
		f.run()
		if v, c := f.has(); v == votes && c == copies || time.Since(start) > time.Minute {
			break
		}
	}
	f.want(votes, copies)
}

func (f *fleet) want(votes, copies string) {
	f.t.Helper()
	if v, c := f.has(); v != votes || c != copies {
		f.t.Fatalf("votes: %s, copies: %s; want %s and %s", v, c, votes, copies)
	}
}

func (f *fleet) has() (votes, copies string) {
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
	return strings.Join(v, " "), strings.Join(c, " ")
}

// A member that only holds a copy can't confirm who leads: it had no say in that.
func TestOnlyVotersConfirm(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home", "b", "c", "d")
	f.start("home", true)
	f.becomes("home b c", "")
	home := f.members["home"]
	f.start("d", false)
	d := f.members["d"]
	must(t, home.Raft.AddNonvoter(d.ID(), raft.ServerAddress(d.cfg.Listen), 0, 0).Error())
	must(t, home.Confirm())
	for _, m := range []string{"b", "c"} {
		must(t, f.members[m].Close())
	}
	if err := home.Confirm(); err == nil {
		t.Error("the queue goes on, although no other voter answers")
	}
}

// A voter that is off isn't asked all the time, and a request that waits for its
// answer goes on once it has no vote.
func TestAVoterThatIsOff(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home", "b")
	f.start("home", true)
	f.start("b", false)
	home, b := f.members["home"], f.members["b"]
	asked := &counting{Transport: home.trans}
	home.trans = asked
	must(t, home.Raft.AddVoter(b.ID(), raft.ServerAddress(b.cfg.Listen), 0, 0).Error())
	must(t, home.Confirm())
	done := make(chan error, 1)
	over := func(what string) {
		t.Helper()
		select {
		case err := <-done:
			must(t, err)
		case <-time.After(10 * time.Second):
			t.Fatal(what)
		}
	}
	agreed := home.ask()
	time.Sleep(200 * time.Millisecond) // b answers before anyone waits for it
	go func() { done <- agreed() }()
	over("the request waits for an answer that is there")
	asked.off.Store(true) // to these questions, while b goes on with the log
	go func() { done <- home.Confirm() }()
	time.Sleep(time.Second)
	if n := asked.times.Load(); n == 0 || n > 10 {
		t.Errorf("b was asked %d times in a second", n)
	}
	must(t, home.Raft.DemoteVoter(b.ID(), 0, 0).Error())
	over("the request waits for one that has no vote any more")
}

type counting struct {
	raft.Transport
	off   atomic.Bool
	times atomic.Int64
}

func (c *counting) AppendEntries(id raft.ServerID, at raft.ServerAddress, ask *raft.AppendEntriesRequest, said *raft.AppendEntriesResponse) error {
	if c.off.Load() {
		c.times.Add(1)
		return errors.New("off")
	}
	return c.Transport.AppendEntries(id, at, ask, said)
}

func TestTheHomeKeepsAnAddressItHas(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home", "b")
	f.start("home", true)
	f.start("b", false)
	home, r := f.members["home"], f.members["b"].Report()
	_, port, _ := net.SplitHostPort(home.cfg.Listen)
	from := net.IPv4(127, 0, 0, 1)
	for _, c := range []struct{ was, here, now string }{
		{"", "127.0.0.1", "127.0.0.1"}, {"127.0.0.1", "192.0.2.1", "127.0.0.1"}, {"192.0.2.2", "127.0.0.1", "127.0.0.1"},
	} {
		must(t, home.Raft.AddVoter(home.ID(), raft.ServerAddress(net.JoinHostPort(c.was, port)), 0, 0).Error())
		f.group.Hear(r, from, net.ParseIP(c.here))
		if at := home.addressOf(home.ID()); at != raft.ServerAddress(net.JoinHostPort(c.now, port)) {
			t.Errorf("at %q, and reached at %s, it is noted at %s", c.was, c.here, at)
		}
	}
}

// A home that loses its log knows the others by the file members. An earlier
// release left none, so a start writes it.
func TestAStartNotesTheMembers(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home", "b")
	f.start("home", true)
	f.becomes("home", "b")
	home := f.members["home"]
	c := home.cfg
	must(t, home.db.Close())
	home.db = nil
	off := func(lost ...string) {
		t.Helper()
		must(t, home.Close())
		for _, name := range lost {
			must(t, os.RemoveAll(filepath.Join(c.Queue.Dir(), name)))
		}
		c.Queue = take(t, filepath.Dir(c.Queue.File()))
	}
	off("members")
	n, err := Start(c)
	must(t, err)
	home.Node = n
	off("log.db", "log.db-wal", "log.db-shm", baseName)
	known, _, err := Known(c)
	if !errors.Is(err, store.ErrCorrupt) || !slices.ContainsFunc(known, func(s raft.Server) bool { return MachineOf(s.ID) == "b" }) {
		t.Errorf("home knows %v: %v", known, err)
	}
}

// The group finds its members, replaces one that dies, and goes home.
func TestTheGroupKeepsThreeMembers(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home", "b")
	f.machines = append(f.machines, Machine{"laptop", false, true})
	f.start("home", true)
	f.becomes("home", "b") // two machines: one decides, the other has a copy

	f.machines = append(f.machines, Machine{"future", true, true}, Machine{"c", true, true}, Machine{"d", true, true})
	f.off["future"] = 96 * time.Hour
	put(t, f.members["home"].db, "a", "kept")
	f.becomes("home b c", "")

	// A program without the queue's identity gets nowhere.
	// Nor does a member of another queue that has it.
	for _, stranger := range []struct {
		id   *tls.Certificate
		line string
	}{{identity(t), f.line}, {f.id, "another"}, {f.id, ""}} {
		l, err := newLink("127.0.0.1:0", *stranger.id, "", func() (string, error) { return stranger.line, nil })
		must(t, err)
		defer l.Close()
		if c, err := l.Dial(raft.ServerAddress(f.members["b"].cfg.Listen), time.Second); err == nil {
			if _, err = c.Read(make([]byte, 1)); err == nil || strings.Contains(err.Error(), "timeout") {
				t.Error("a stranger was let in")
			}
			c.Close()
		}
	}

	must(t, f.members["b"].Raft.Shutdown().Error()) // it dies
	delete(f.members, "b")
	f.becomes("home b c", "") // perhaps only for a moment
	f.later()
	f.becomes("home c d", "")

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
	f.full = true
	f.later()
	if to := f.run(); MachineOf(to) == "home" {
		t.Fatal("it moves to a home without room for it")
	}
	f.full = false
	f.run()
	f.later()
	if to := f.run(); MachineOf(to) != "home" {
		t.Fatalf("it moves to %q, not home", to)
	}

	// The owner wants none on two of them: one decides alone again.
	for i := range f.machines {
		f.machines[i].Fit = f.machines[i].ID == "home" || f.machines[i].ID == "c"
	}
	f.becomes("home c", "") // the home will, once the queue is there
	f.full = true
	f.becomes("c", "home") // unless it can't
	f.members["c"].db.Close()
	for _, q := range f.members {
		must(t, q.Close())
	}
}

func (f *fleet) kill(machine string) {
	f.t.Helper()
	must(f.t, f.members[machine].Raft.Shutdown().Error())
	delete(f.members, machine)
	f.now = f.now.Add(2 * silentFor) // but it isn't gone
	f.report()
}

// report has every member that runs tell the leader how far it is.
func (f *fleet) report() {
	for name, q := range f.members {
		if name == f.leader {
			continue
		}
		_, port, _ := net.SplitHostPort(q.cfg.Listen)
		p, _ := net.LookupPort("tcp", port)
		r := q.Report()
		r.Port, r.Home, r.Ready, r.Now = p, name == "home", !f.full, f.now.Add(f.off[name])
		copy := f.group.Hear(r, net.IPv4(127, 0, 0, 1), net.IPv4(127, 0, 0, 1))
		q.Compared(copy)
		if copy == contract.CopyReplace {
			must(f.t, q.Close())
			f.start(name, false)
		}
	}
}

// goesOn reports that a majority still follows the leader.
func (f *fleet) goesOn() {
	f.t.Helper()
	for range 30 {
		if f.members[f.leader].Raft.VerifyLeader().Error() != nil {
			f.t.Fatalf("nobody leads, with %v", f.members[f.leader].Servers())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// No change of the members stops the queue while one of three is down.
func TestAChangeWaitsForTheMembersThatStay(t *testing.T) {
	t.Parallel()
	t.Run("one is ruled out", func(t *testing.T) {
		t.Parallel()
		f := newFleet(t, "home", "b", "c")
		f.start("home", true)
		f.becomes("home b c", "")
		f.kill("c")
		f.machines[1].Fit = false
		f.group.Step()
		f.goesOn()
	})
	for _, dead := range []string{"b", "c"} {
		t.Run("home returns without "+dead, func(t *testing.T) {
			t.Parallel()
			f := newFleet(t, "x", "b", "c")
			f.start("x", true)
			f.becomes("x b c", "")
			f.machines = append(f.machines, Machine{"home", true, true})
			f.start("home", false)
			f.report()
			f.kill(dead)
			for start := time.Now(); f.members["home"].Raft.AppliedIndex() == 0; time.Sleep(20 * time.Millisecond) {
				if time.Since(start) > 30*time.Second {
					t.Fatal("home gets no copy")
				}
			}
			f.report()
			f.group.Step()
			f.goesOn()
		})
		t.Run("the copies end without "+dead, func(t *testing.T) {
			t.Parallel()
			f := newFleet(t, "home", "b", "c")
			f.start("home", true)
			f.becomes("home b c", "")
			f.kill(dead)
			home := f.members["home"]
			must(t, home.db.Close())
			_, err := home.End()
			must(t, err)
			if alone, err := Alone(home.cfg); !alone || err != nil {
				t.Errorf("home can't go on alone: %v", err)
			}
		})
	}
}

// A machine that never manages to hold a copy makes way for others.
func TestABrokenMachineMakesWay(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home", "broken", "b")
	f.start("home", true)
	step := func() (began string) {
		for _, m := range f.machines {
			if begin, _ := f.group.Ask(m.ID, f.members[m.ID] != nil, f.now); begin && m.ID != "broken" && f.members[m.ID] == nil {
				f.start(m.ID, false)
				began = m.ID
			}
		}
		f.report()
		f.group.Step()
		f.now = f.now.Add(AskEvery)
		return began
	}
	for range 400 { // over an hour
		step()
	}
	f.machines = append(f.machines, Machine{"new", true, true})
	for range 200 {
		if step() == "new" {
			return
		}
	}
	t.Error("a sound machine never gets a copy")
}

// One that can't run the queue well hands the lead on, and its vote still counts.
func TestAnotherLeads(t *testing.T) {
	t.Parallel()
	for name, spoil := range map[string]func(*Node){
		"after a failure": func(n *Node) { n.tried(tries{Failed: 3, At: time.Now()}) },
		"without the key": func(n *Node) { n.cfg.Lacks = func(string) error { return errors.New("no key") } },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFleet(t, "home", "b", "c")
			f.start("home", true)
			f.becomes("home b c", "")
			b, c := f.members["b"], f.members["c"]
			spoil(b.Node)
			must(t, f.members["home"].Raft.Shutdown().Error())
			start := time.Now()
			go b.Lead(t.Context())
			c.lead(t)
			if took := time.Since(start); took > 10*c.cfg.Silence {
				t.Errorf("after %s", took)
			}
			f.leader = "c"
			f.goesOn()
			must(t, b.Err())
		})
	}
}

// pair is b, which runs the queue, and its home, once the owner wanted none on
// the third.
func pair(t *testing.T) *fleet {
	f := newFleet(t, "b", "home", "c")
	f.start("b", true)
	f.becomes("b home c", "")
	f.machines[2].Fit = false
	f.becomes("b home", "")
	return f
}

// With two members left, the home keeps its vote or gets it back, so that the
// queue can go there and the copies can end.
func TestHomeKeepsItsVote(t *testing.T) {
	t.Parallel()
	for name, upset := range map[string]func(*fleet){
		"the other one leads anew": func(f *fleet) {
			f.group = &Group{Node: f.group.Node, Machines: f.group.Machines, Now: f.group.Now}
			f.group.Step()
			f.want("b home", "") // it wasn't heard yet
		},
		"home's disk stalls": func(f *fleet) {
			f.now = f.now.Add(2 * silentFor)
			f.group.Step()
			f.want("b", "home") // b goes on alone
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := pair(t)
			upset(f)
			f.becomes("b home", "")
			var to raft.ServerID
			for range 5 {
				if to = f.run(); to != "" {
					break
				}
			}
			home, b := f.members["home"], f.members["b"]
			if MachineOf(to) != "home" {
				t.Fatalf("the queue doesn't go home, but to %q", to)
			}
			must(t, b.db.Close())
			b.db = nil
			must(t, b.Move(to))
			// Its owner turned the copies off there.
			must(t, home.Leads(t.Context()))
			_, err := home.End()
			must(t, err)
		})
	}
}

// With two votes left, home's copy is bad: it differs, or a page of it doesn't
// match its checksum, or it's gone, or the file that says where it begins is. The
// other's stays, home gets a new one, and the queue goes on, also if both just
// started and home is the one that is elected.
func TestABadCopyIsReplaced(t *testing.T) {
	t.Parallel()
	differs := func(t *testing.T, home *queue) {
		home.file.mu.Lock() // as an old image of its disk could
		err := home.file.write(store.Pages{Size: uint32(len(home.file.sums)), PageSize: uint32(home.file.pageSize), No: []uint32{2}, Data: make([]byte, home.file.pageSize)})
		home.file.mu.Unlock()
		must(t, err)
		must(t, home.file.copyTo(io.Discard, nil)) // its own check finds nothing
		must(t, home.Raft.Snapshot().Error())
	}
	overwrite := func(t *testing.T, path string, at int64) {
		f, err := os.OpenFile(path, os.O_RDWR, 0)
		must(t, err)
		_, err = f.WriteAt([]byte("not what the queue wrote"), at)
		must(t, errors.Join(err, f.Close()))
	}
	damaged := func(t *testing.T, home *queue) {
		must(t, home.Raft.Snapshot().Error()) // or a restart would mend it from the log
		overwrite(t, home.File(), 4096+100)
	}
	for name, c := range map[string]struct {
		upset func(*testing.T, *queue)
		// off damages what a member that runs has in memory, while home is off.
		off func(t *testing.T, base, copy string)
	}{
		"differs":                               {upset: differs},
		"is damaged":                            {upset: damaged},
		"differs, and both restart":             {differs, func(*testing.T, string, string) {}},
		"is damaged, and both restart":          {damaged, func(*testing.T, string, string) {}},
		"is gone, and both restart":             {off: func(t *testing.T, _, copy string) { must(t, os.Remove(copy)) }},
		"has a damaged start, and both restart": {off: func(t *testing.T, base, _ string) { overwrite(t, base, 10) }},
		"has no start, and both restart":        {off: func(t *testing.T, base, _ string) { must(t, os.Remove(base)) }},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := pair(t)
			b, home := f.members["b"], f.members["home"]
			put(t, b.db, "a", "kept")
			must(t, errors.Join(b.Confirm(), b.Raft.Barrier(0).Error())) // b's own copy has it
			for start := time.Now(); home.file.at() != b.file.at() || !home.vouched(); f.run() {
				if time.Since(start) > time.Minute {
					t.Fatal("home doesn't follow, or nobody told it that its copy is the same")
				}
			}
			if c.upset != nil {
				c.upset(t, home)
			}
			was := home.ID()
			if c.off != nil {
				must(t, b.db.Close())
				b.db = nil
				for _, name := range []string{"home", "b"} {
					q := f.members[name]
					copy := q.File()
					must(t, q.Close())
					again := q.cfg
					again.Queue, again.Joins = take(t, filepath.Dir(again.Queue.File())), name == "home"
					if name == "b" {
						again.Silence *= 4 // home is elected
					} else {
						c.off(t, filepath.Join(again.Queue.Dir(), baseName), copy)
						again.Key = func() string { return "the key" }
					}
					n, err := Start(again)
					must(t, err)
					q.Node = n
				}
				go home.Lead(t.Context())
				if key := b.AskKey(); key != "the key" { // a restart forgets it
					t.Errorf("home gives the key %q", key)
				}
				f.lead("b")
			}
			if strings.HasPrefix(name, "is damaged") { // prove, which finds it, runs once a day
				home.spoil(home.file.copyTo(io.Discard, nil))
			}
			if got := get(t, b.db, "a"); got != "kept" {
				t.Fatalf("the queue has %q", got)
			}
			replaced := func() bool {
				home := f.members["home"]
				return home.ID() != was && !home.bad.Load() && home.file.at().digest == b.file.at().digest
			}
			for start := time.Now(); !replaced(); f.run() {
				if time.Since(start) > time.Minute {
					t.Fatal("home keeps its bad copy")
				}
				put(t, b.db, "b", start) // copies are compared as of a write
			}
			f.goesOn()
			f.becomes("b home", "")
		})
	}
}

// One that lost its copy and has nobody to get another from doesn't run.
func TestALoneMachineNeedsItsCopy(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home")
	f.start("home", true)
	home := f.members["home"]
	copy := home.File()
	must(t, home.db.Close())
	home.db = nil
	must(t, home.Close())
	must(t, os.Remove(copy))
	c := home.cfg
	c.Queue = take(t, filepath.Dir(c.Queue.File()))
	n, err := Start(c)
	must(t, err)
	home.Node = n
	if _, err := n.Lead(t.Context()); !errors.Is(err, store.ErrCorrupt) {
		t.Errorf("it leads without its copy: %v", err)
	}
}

// Asking a member without the key leaves nothing open there.
func TestAMemberWithoutTheKeySaysSo(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home", "b", "c")
	f.start("home", true)
	f.becomes("home b c", "")
	home, b := f.members["home"], f.members["b"]
	for range 20 {
		c, err := home.link.dial(keyProtocol, raft.ServerAddress(b.cfg.Listen), 5*time.Second)
		must(t, err)
		defer c.Close()
		must(t, c.SetDeadline(time.Now().Add(10*time.Second)))
		if said, err := io.ReadAll(c); len(said) != 0 || err != nil { // the other side closed it
			t.Fatalf("it says %q, %v", said, err)
		}
	}
	// Home can't prove its log, so it takes no part, and the others wait for the key.
	must(t, errors.Join(home.db.Close(), home.Close(), os.Remove(home.cfg.Queue.Proof())))
	delete(f.members, "home")
	known, _, err := Known(home.cfg)
	if !errors.Is(err, store.ErrCorrupt) || len(known) != 3 {
		t.Fatalf("home knows %v, %v", known, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	c := home.cfg
	c.Key = func() string { return "the key" }
	done := make(chan struct{})
	go func() { GiveKey(ctx, c, known); close(done) }()
	for start := time.Now(); b.AskKey() != "the key"; time.Sleep(10 * time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatal("home gives no key")
		}
	}
	if b.answers(raft.ServerAddress(c.Listen)) {
		t.Error("home looks as if it could take the lead")
	}
	cancel()
	<-done
	l, err := net.Listen("tcp", c.Listen)
	must(t, err)
	must(t, l.Close())
}

func TestCopiesAreCompared(t *testing.T) {
	t.Parallel()
	p := &pageFile{marks: []mark{{5, 50}, {7, 70}, {9, 90}}, from: 6}
	for _, c := range []struct {
		other       mark
		same, known bool
	}{
		{mark{7, 70}, true, true},
		{mark{7, 50}, false, true},   // it missed what came last
		{mark{8, 70}, true, true},    // entry 8 has no pages
		{mark{8, 90}, false, true},   // and nothing newer is there yet
		{mark{12, 90}, true, true},   // nor has entry 12, or it isn't here yet
		{mark{12, 99}, false, false}, // which would explain this
		{mark{5, 70}, false, false},  // a copy sent at entry 6 has pages of any before
		{mark{3, 30}, false, false},
	} {
		if same, known := p.same(c.other); same != c.same || known != c.known {
			t.Errorf("%v: %v %v", c.other, same, known)
		}
	}
}

// Whether a clock that is far past the queue's last decision can be believed.
func TestTheTimeIsRight(t *testing.T) {
	t.Parallel()
	const right, wrong = time.Second, -8 * 24 * time.Hour // as this machine sees them
	now := time.Unix(1_800_000_000, 0)
	for name, c := range map[string]struct {
		leads  bool // from home
		home   time.Duration
		others []time.Duration
		want   bool
	}{
		"home alone":                      {leads: true, want: true},
		"home, and most differ":           {leads: true, others: []time.Duration{right, wrong, wrong}},
		"away, as home has it":            {home: right, others: []time.Duration{wrong}, want: true},
		"away, home and most differ":      {home: wrong, others: []time.Duration{right, wrong}},
		"two that are wrong alike":        {home: wrong, others: []time.Duration{right}},
		"away without home":               {others: []time.Duration{right, right, wrong}, want: true},
		"away without home, one of three": {others: []time.Duration{right, wrong}},
		"away and alone":                  {},
	} {
		g := &Group{Node: &Node{cfg: Config{ID: "here/1"}}, Home: c.leads, Now: func() time.Time { return now }}
		g.begin()
		if g.TimeIsRight() {
			t.Errorf("%s: believed before anyone was heard", name)
		}
		g.began = now.Add(-time.Minute)
		if c.home != 0 {
			g.heard["home/1"] = heard{Report: Report{Home: true, Now: now.Add(c.home)}, at: now}
		}
		for i, off := range c.others {
			m := fmt.Sprint("m", i)
			g.asked[m], g.clocks[m] = now, off
		}
		if got := g.TimeIsRight(); got != c.want {
			t.Errorf("%s: %v", name, got)
		}
	}
}

// A machine that leads again at once tries its disk while the try of its last
// lead still runs.
func TestTheDiskIsTriedOnceAtATime(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home", "b", "c")
	f.start("home", true)
	f.becomes("home b c", "")
	n := f.members["home"]
	for range 30 {
		last, over := make(chan struct{}), make(chan struct{})
		go n.watchDisk(last)
		time.Sleep(200 * time.Microsecond)
		close(last)
		go n.watchDisk(over)
		time.Sleep(50 * time.Millisecond) // it hears of its own try
		close(over)
	}
	must(t, n.Err())

	// A slow disk is no hung one: each try has its own time, also behind one that
	// is left. This would end the process.
	// The previous watchers and the real leader can still be probing.
	// Give this pair its own probe without changing their configuration.
	slow := &Node{cfg: n.cfg, Raft: n.Raft, failed: make(chan struct{})}
	slow.moved.L = &slow.mu
	slow.cfg.Stall, slow.probe = 400*time.Millisecond, func(string) error { time.Sleep(300 * time.Millisecond); return nil }
	last, over := make(chan struct{}), make(chan struct{})
	go slow.watchDisk(last)
	time.Sleep(20 * time.Millisecond)
	close(last)
	go slow.watchDisk(over)
	time.Sleep(700 * time.Millisecond)
	close(over)
	must(t, slow.Err())
}

// The machine that just led lost its in-memory key when it restarted.
// A frozen home cannot hold up the other member's reply.
func TestAStandbyCanAnswerWhileHomeIsFrozen(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home", "b", "c")
	thaw := make(chan struct{})
	f.give = map[string]func() string{
		"home": func() string { <-thaw; return "stale" },
		"c":    func() string { return "in memory" },
	}
	f.start("home", true)
	f.becomes("home b c", "")
	b := f.members["b"]
	start := time.Now()
	key := b.AskMatchingKey(func(k string) bool { return k == "in memory" })
	close(thaw)
	if time.Since(start) >= 2*time.Second {
		t.Fatal("waited out the frozen member’s read deadline")
	}
	if key != "in memory" {
		t.Fatal("no key from the available voter")
	}
	if b.AskMatchingKey(func(k string) bool { return false }) != "" {
		t.Fatal("accepted an unrelated key")
	}
}

func TestTwoSharedVotingAddressesAreRefused(t *testing.T) {
	n := &Node{cfg: Config{ID: "home"}}
	g := Group{Node: n}
	votes := []raft.ServerID{"home", "a", "b"}
	reply := func(id, addr string) {
		n.noteAddress(raft.ServerID(id), raft.RPCHeader{ID: []byte(id), Addr: []byte(addr)})
	}
	if g.distinct(votes, true) || !g.distinct(votes, false) {
		t.Fatal("silence should prevent promotion, not demote voters")
	}
	reply("a", ":7333")
	reply("b", ":7333")
	if g.distinct(votes, true) || g.distinct(votes, false) {
		t.Fatal("two old voters could elect two leaders")
	}
	reply("b", "b")
	if !g.distinct(votes, true) {
		t.Fatal("one old voter is safe")
	}
	n.noteAddress("b", raft.RPCHeader{ID: []byte("new"), Addr: []byte("new")})
	if g.distinct(votes, true) {
		t.Fatal("used a replacement's reply for the previous voter")
	}
}
