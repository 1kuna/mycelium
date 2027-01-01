package standby

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/store"
)

// removes takes c out of the group of home, b and c. c hears nothing of it.
func removes(t *testing.T, key func() string) (home, b, c *queue, before []raft.Server, had roll) {
	t.Helper()
	f := newFleet(t, "home", "b", "c")
	f.give = map[string]func() string{"home": key}
	f.start("home", true)
	f.becomes("home b c", "")
	home, b, c = f.members["home"], f.members["b"], f.members["c"]
	before, had = home.Servers(), home.roll()
	must(t, home.Raft.RemoveServer(c.ID(), 0, changeWait).Error())
	for start := time.Now(); len(b.Servers()) != 2; time.Sleep(10 * time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatal("b never hears that c left")
		}
	}
	return home, b, c, before, had
}

// A machine that was removed still has the identity that all members share,
// and here the address of one too. Neither gets it the key.
func TestARemovedMemberGetsNoKey(t *testing.T) {
	t.Parallel()
	_, b, c, _, _ := removes(t, func() string { return "the key" })
	if key := c.AskKey(); key != "" {
		t.Errorf("the member that was removed gets %q", key)
	}
	if key := b.AskKey(); key != "the key" {
		t.Errorf("one that is still a member gets %q", key)
	}
}

// Home may have been away, or lost its log, and still list a machine that the
// others removed. They know better.
func TestAnOutdatedListGivesNoKey(t *testing.T) {
	t.Parallel()
	home, b, c, before, had := removes(t, nil)
	listen := func() *link {
		l, err := newLink("127.0.0.1:0", *home.cfg.Identity, keyProtocol, func() (string, error) { return Lineage(home.cfg.Queue) })
		must(t, err)
		t.Cleanup(func() { l.Close() })
		return l
	}
	at := func(l *link) raft.ServerAddress { return raft.ServerAddress(l.Addr().String()) }
	// The one that was removed doesn't know it either.
	still := listen()
	go still.answer(func() roll { return roll{c.ID(), had.Index, had.Voters} }, nil, nil)
	known := slices.DeleteFunc(slices.Clone(before), func(s raft.Server) bool { return s.ID == home.ID() })
	for i, s := range known {
		if s.ID == c.ID() {
			known[i].Address = at(still)
		}
	}
	for name, own := range map[string]func() roll{"home was away": func() roll { return had }, "home takes no part": nil} {
		t.Run(name, func(t *testing.T) {
			l := listen()
			go l.answer(own, func() []raft.Server { return known }, func() string { return "the key" })
			if key := c.link.ask(at(l), "key "+string(c.ID())); key != "" {
				t.Errorf("the member that was removed gets %q", key)
			}
		})
	}
	// Before anyone was removed, the same question gets the key.
	l := listen()
	others := listen()
	go others.answer(func() roll { return roll{b.ID(), had.Index, had.Voters} }, nil, nil)
	for i, s := range known {
		if s.ID == b.ID() {
			known[i].Address = at(others)
		}
	}
	go l.answer(nil, func() []raft.Server { return known }, func() string { return "the key" })
	if key := c.link.ask(at(l), "key "+string(c.ID())); key != "the key" {
		t.Errorf("a member that all agree on gets %q", key)
	}
}

// The only voter restarted, and home has no vote. Nobody else could give that
// voter the key, nor give home its vote back.
func TestTheOnlyVoterGetsTheKey(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "b", "home")
	key := func() string { return "the key" }
	f.give = map[string]func() string{"home": key}
	f.start("b", true)
	f.start("home", false)
	b, home := f.members["b"], f.members["home"]
	must(t, b.Raft.AddNonvoter(home.ID(), raft.ServerAddress(home.cfg.Listen), 0, changeWait).Error())
	for start := time.Now(); !home.roll().same(roll{Index: b.roll().Index, Voters: []raft.ServerID{b.ID()}}); time.Sleep(10 * time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatal("home doesn't follow")
		}
	}
	if got := b.AskKey(); got != "the key" {
		t.Errorf("home gives it %q", got)
	}
	// Nor can home take part any more.
	must(t, errors.Join(home.Close(), os.Remove(home.cfg.Queue.Proof())))
	delete(f.members, "home")
	known, _, err := Known(home.cfg)
	if !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("home knows %v, %v", known, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	c, done := home.cfg, make(chan struct{})
	c.Key = key
	go func() { GiveKey(ctx, c, known); close(done) }()
	defer func() { cancel(); <-done }()
	for start := time.Now(); b.AskKey() != "the key"; time.Sleep(10 * time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatal("a home that takes no part gives it no key")
		}
	}
}

// It was the only voter when home went away. Since then it gave another one a
// vote, which it knows, and was removed, which it may not.
func TestTheOnlyVoterThatWasRemovedGetsNoKey(t *testing.T) {
	t.Parallel()
	id := identity(t)
	lineage := func() (string, error) { return "line", nil }
	was := func(name raft.ServerID, index uint64, voters ...raft.ServerID) func() roll {
		return func() roll { return roll{name, index, voters} }
	}
	for name, own := range map[string]func() roll{"home was away": was("home/1", 5, "b/1"), "home takes no part": nil} {
		b, err := newLink("127.0.0.1:0", *id, keyProtocol, lineage)
		must(t, err)
		defer b.Close()
		go b.answer(was("b/1", 7, "b/1", "c/1"), nil, nil)
		home, err := newLink("127.0.0.1:0", *id, keyProtocol, lineage)
		must(t, err)
		defer home.Close()
		known := []raft.Server{{ID: "b/1", Address: raft.ServerAddress(b.Addr().String())}}
		go home.answer(own, func() []raft.Server { return known }, func() string { return "the key" })
		if key := b.ask(raft.ServerAddress(home.Addr().String()), "key b/1"); key != "" {
			t.Errorf("%s: the member that was removed gets %q", name, key)
		}
	}
}

// The ID and the address must be of the same member.
func TestTheKeyGoesToTheMembersOwnAddress(t *testing.T) {
	t.Parallel()
	l := &link{over: make(chan struct{})}
	all := []raft.Server{{ID: "home/1", Address: "192.0.2.1:1"}, {ID: "b/1", Address: "192.0.2.2:1"}}
	if l.belongs("b/1", &net.TCPAddr{IP: net.ParseIP("192.0.2.1")}, nil, all) {
		t.Error("another address will do")
	}
}

// A takeover trusts no page but those the log vouches for, whatever database
// was made on this machine before it. An outdated page is a valid one: it
// decrypts, and SQLite finds nothing wrong with it. Here one replaces the
// current page in every working database, as if the disk had lost the write.
func TestATakeoverServesNoOutdatedPage(t *testing.T) {
	t.Parallel()
	f := pair(t)
	b, home := f.members["b"], f.members["home"]
	follows := func() {
		t.Helper()
		must(t, b.Confirm())
		must(t, b.Raft.Barrier(0).Error())
		for start := time.Now(); home.file.at() != b.file.at(); time.Sleep(10 * time.Millisecond) {
			if time.Since(start) > 30*time.Second {
				t.Fatal("home doesn't follow")
			}
		}
	}
	put(t, b.db, "setting", "old")
	follows()
	old, err := os.ReadFile(home.File())
	must(t, err)
	put(t, b.db, "setting", "new")
	follows()
	current, err := os.ReadFile(home.File())
	must(t, err)
	// One may be on its way, or this leaves an earlier one to find.
	left, err := home.cfg.Queue.NewRun()
	must(t, err)
	must(t, os.WriteFile(left, current, 0o600))
	time.Sleep(2 * ReportEvery)
	runs, err := filepath.Glob(filepath.Join(home.cfg.Queue.Dir(), "run-*", "queue.db"))
	must(t, err)
	const size = 4096
	for _, path := range runs {
		info, err := os.Stat(path)
		must(t, err)
		must(t, os.Chmod(path, 0o600))
		file, err := os.OpenFile(path, os.O_WRONLY, 0)
		must(t, err)
		for at := 0; at+size <= min(len(old), len(current)); at += size {
			if string(old[at:at+size]) != string(current[at:at+size]) {
				_, err = file.WriteAt(old[at:at+size], int64(at))
				must(t, err)
			}
		}
		must(t, file.Sync())
		must(t, file.Close())
		must(t, os.Chtimes(path, time.Time{}, info.ModTime()))
		must(t, os.Chmod(path, info.Mode()))
	}
	must(t, b.db.Close())
	b.db = nil
	must(t, b.Move(home.ID()))
	f.lead("home")
	if got := get(t, home.db, "setting"); got != "new" {
		t.Fatalf("it serves %q, with %d working databases changed", got, len(runs))
	}
}

// Nor one in its own copy: it hands the queue on rather than serve that.
func TestAnOutdatedPageInTheCopyIsRefused(t *testing.T) {
	t.Parallel()
	c := Config{Queue: take(t, t.TempDir()), Silence: 200 * time.Millisecond}
	q := startSeededQueue(t, c)
	defer q.Close()
	q.lead(t)
	put(t, q.db, "setting", "old")
	must(t, q.Confirm())
	must(t, q.Raft.Barrier(0).Error())
	old, err := os.ReadFile(q.File())
	must(t, err)
	put(t, q.db, "setting", "new")
	must(t, q.Confirm())
	must(t, q.Raft.Barrier(0).Error())
	must(t, q.db.Close())
	must(t, q.file.copyTo(io.Discard, nil))
	file, err := os.OpenFile(q.File(), os.O_WRONLY, 0)
	must(t, err)
	_, err = file.WriteAt(old, 0)
	must(t, err)
	must(t, file.Close())
	if _, _, err := q.file.run(func() {}, func() {}); !errors.Is(err, store.ErrCorrupt) {
		t.Fatal("it makes its working database from an outdated page")
	}
}
