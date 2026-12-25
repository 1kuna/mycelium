package standby

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/store"
)

// A machine votes without its copy only when nothing here shows that its log
// lost some of what it promised. Otherwise its vote could make a queue that
// lacks a confirmed decision.
func TestAnOldLogHasNoVote(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home")
	f.start("home", true)
	home := f.members["home"]
	c := home.cfg
	dir := c.Queue.Dir()
	logs := func(dir string) map[string][]byte {
		all, err := filepath.Glob(filepath.Join(dir, "log.db*"))
		must(t, err)
		files := map[string][]byte{}
		for _, path := range all {
			raw, err := os.ReadFile(path)
			must(t, err)
			files[filepath.Base(path)] = raw
		}
		return files
	}
	stop := func() {
		t.Helper()
		must(t, home.db.Close())
		home.db = nil
		must(t, home.Close())
	}
	again := func() {
		t.Helper()
		c.Queue = take(t, filepath.Dir(dir))
		n, err := Start(c)
		must(t, err)
		home.Node = n
		home.lead(t)
	}
	snapshot := func() {
		t.Helper()
		put(t, home.db, "a", time.Now().String())
		must(t, errors.Join(home.Confirm(), home.Raft.Barrier(0).Error(), home.Raft.Snapshot().Error()))
	}
	snapshot()
	stop()
	old := logs(dir)
	again()
	older := home.Raft.CurrentTerm()
	put(t, home.db, "a", "kept")
	must(t, home.Confirm())
	stop()
	sameBase := logs(dir)
	again()
	snapshot()
	put(t, home.db, "a", "last")
	must(t, home.Confirm())
	if now := home.Raft.CurrentTerm(); now <= older {
		t.Fatalf("term %d after %d", now, older)
	}
	stop()

	rollback := func(files map[string][]byte) func(*testing.T, *store.Claim) {
		return func(t *testing.T, q *store.Claim) {
			for name := range logs(q.Dir()) {
				must(t, os.Remove(filepath.Join(q.Dir(), name)))
			}
			for name, raw := range files {
				must(t, os.WriteFile(filepath.Join(q.Dir(), name), raw, 0o600))
			}
		}
	}
	short := func(t *testing.T, q *store.Claim) {
		l, err := openLog(logPath(q))
		must(t, err)
		must(t, errors.Join(l.DeleteRange(4, 1<<40), l.Close()))
	}
	noCopy := func(t *testing.T, q *store.Claim) {
		all, err := q.Copies()
		must(t, err)
		for _, path := range all {
			must(t, os.Remove(path))
		}
	}
	noBase := func(t *testing.T, q *store.Claim) { must(t, os.Remove(filepath.Join(q.Dir(), baseName))) }
	badBase := func(t *testing.T, q *store.Claim) {
		path := filepath.Join(q.Dir(), baseName)
		raw, err := os.ReadFile(path)
		must(t, err)
		raw[len(raw)-1] ^= 1
		must(t, os.WriteFile(path, raw, 0o600))
	}
	for name, harm := range map[string][]func(*testing.T, *store.Claim){
		"an old log":                              {rollback(old)},
		"a log of the last term":                  {rollback(sameBase)},
		"an old log, no copy":                     {rollback(old), noCopy},
		"an old log, a damaged start":             {rollback(old), badBase},
		"an old log, no start":                    {rollback(old), noBase},
		"a short log":                             {short},
		"a short log, no copy":                    {short, noCopy},
		"a short log, a damaged start":            {short, badBase},
		"a short log, no start":                   {short, noBase},
		"no log, no copy":                         {rollback(nil), noCopy},
		"fine: no copy":                           {noCopy},
		"fine: a damaged start":                   {badBase},
		"fine: no start":                          {noBase},
		"fine: no copy, and the start is damaged": {noCopy, badBase},
	} {
		t.Run(name, func(t *testing.T) {
			c := c
			c.Queue = take(t, freeze(t, c.Queue))
			for _, harm := range harm {
				harm(t, c.Queue)
			}
			before := logs(c.Queue.Dir())
			n, err := Start(c)
			if strings.HasPrefix(name, "fine") {
				must(t, err)
				must(t, n.Close())
				return
			}
			if !errors.Is(err, store.ErrCorrupt) {
				if err == nil {
					n.Close()
				}
				t.Fatalf("it takes part: %v", err)
			}
			t.Log(err)
			l, err := openLog(logPath(c.Queue))
			must(t, err)
			defer func() { must(t, errors.Join(l.Close(), c.Queue.Close())) }()
			if last, err := l.LastIndex(); err != nil || last == 0 && len(before) != 0 {
				t.Errorf("the refused start emptied the log: %v", err)
			}
		})
	}
}

// A received copy comes in two steps, and the power can go between them.
func TestACopyCutShort(t *testing.T) {
	t.Parallel()
	for name, gone := range map[string]bool{"the copy is here": false, "the copy is gone": true} {
		t.Run(name, func(t *testing.T) {
			f := newFleet(t, "home")
			f.start("home", true)
			home := f.members["home"]
			for i := range 5 {
				put(t, home.db, "a", i)
				must(t, home.Confirm())
			}
			must(t, home.db.Close())
			home.db = nil
			must(t, home.Close())
			c := home.cfg
			c.Queue = take(t, filepath.Dir(c.Queue.Dir()))
			b := &baseStore{queue: c.Queue}
			at, err := b.load()
			must(t, err)
			l, err := openLog(logPath(c.Queue))
			must(t, err)
			last, err := l.LastIndex()
			must(t, err)
			at.Index = last + 10
			must(t, errors.Join(l.Set(takingKey, place(&at.SnapshotMeta)), b.save(*at)))
			if gone {
				must(t, os.Remove(c.Queue.Copy(at.Copy)))
			}
			must(t, l.Close())
			n, err := Start(c)
			must(t, err)
			home.Node = n
			want := at.Index
			if gone { // it goes on from what it had
				want = last
			}
			if got := n.Raft.LastIndex(); got != want {
				t.Errorf("its last entry is %d, want %d", got, want)
			}
			if taking, err := n.logs.Get(takingKey); err != nil || (taking != nil) != gone {
				t.Errorf("the mark of a copy under way: %q %v", taking, err)
			}
		})
	}
}

// What a vote from an old log would do: b wins with it, and lacks what home and
// c confirmed.
func TestAConfirmedDecisionOutlivesAnOldLog(t *testing.T) {
	t.Parallel()
	f := newFleet(t, "home", "b", "c")
	f.start("home", true)
	f.becomes("home b c", "")
	home, b, c := f.members["home"], f.members["b"], f.members["c"]
	put(t, home.db, "a", "first")
	must(t, home.Confirm())
	for start := time.Now(); b.file.at() != home.file.at() || c.file.at() != home.file.at(); time.Sleep(20 * time.Millisecond) {
		if time.Since(start) > 30*time.Second {
			t.Fatal("they don't follow")
		}
	}
	must(t, home.db.Close())
	home.db = nil
	must(t, home.Close())
	dir := home.cfg.Queue.Dir()
	logs := map[string][]byte{}
	all, err := filepath.Glob(filepath.Join(dir, "log.db*"))
	must(t, err)
	for _, path := range all {
		logs[path], err = os.ReadFile(path)
		must(t, err)
	}
	must(t, b.Close()) // b misses what follows
	again := home.cfg
	again.Queue = take(t, filepath.Dir(dir))
	n, err := Start(again)
	must(t, err)
	home.Node = n
	for start := time.Now(); home.Raft.State() != raft.Leader; time.Sleep(50 * time.Millisecond) {
		if c.Raft.State() == raft.Leader {
			c.Raft.LeadershipTransferToServer(home.ID(), raft.ServerAddress(home.cfg.Listen)).Error()
		}
		if time.Since(start) > 30*time.Second {
			t.Fatal("home doesn't lead")
		}
	}
	home.lead(t)
	put(t, home.db, "a", "second")
	must(t, errors.Join(home.Confirm(), home.Raft.Barrier(0).Error(), home.Raft.Snapshot().Error()))
	must(t, home.db.Close())
	home.db = nil
	must(t, home.Close())
	must(t, c.Close())
	now, err := filepath.Glob(filepath.Join(dir, "log.db*"))
	must(t, err)
	for _, path := range now {
		must(t, os.Remove(path))
	}
	for path, raw := range logs {
		must(t, os.WriteFile(path, raw, 0o600))
	}
	again.Queue = take(t, filepath.Dir(dir))
	if n, err := Start(again); !errors.Is(err, store.ErrCorrupt) {
		if err == nil {
			home.Node = n
		}
		t.Errorf("home takes part with its old log: %v", err)
	} else {
		must(t, again.Queue.Close())
	}
}
