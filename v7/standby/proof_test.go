package standby

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/internal/testhost"
	"mycelium/v7/localfs"
	"mycelium/v7/store"
)

// promised is what a machine must still know when it takes part again.
func promised(t *testing.T, l *raftLog) string {
	t.Helper()
	last, err := l.LastIndex()
	must(t, err)
	at, err := l.noted()
	must(t, err)
	var e raft.Log
	if last != 0 {
		must(t, l.GetLog(last, &e))
	}
	term, err := l.GetUint64([]byte("CurrentTerm"))
	must(t, err)
	voted, err := l.GetUint64([]byte("LastVoteTerm"))
	must(t, err)
	whom, err := l.Get([]byte("LastVoteCand"))
	must(t, err)
	return fmt.Sprintf("after %d comes %d of term %d, in term %d, and in term %d a vote for %q", at.Index, last, e.Term, term, voted, whom)
}

// lived is a machine's files at some moments of its life, the last of which is
// a crash with entries and a vote that are only in the log's WAL.
func lived(t *testing.T) (moments []map[string][]byte, knows string) {
	t.Helper()
	c := Config{ID: "home", Queue: take(t, t.TempDir()), Silence: 200 * time.Millisecond}
	seed(t, c)
	dir := filepath.Dir(c.Queue.Dir())
	keep := func() {
		t.Helper()
		files := map[string][]byte{}
		from := freeze(t, c.Queue)
		for _, pattern := range []string{"*.proof", "standby/*"} {
			all, err := filepath.Glob(filepath.Join(from, pattern))
			must(t, err)
			for _, path := range all {
				if info, err := os.Stat(path); err == nil && info.Mode().IsRegular() {
					raw, err := os.ReadFile(path)
					must(t, err)
					name, _ := filepath.Rel(from, path)
					files[name] = raw
				}
			}
		}
		moments = append(moments, files)
	}
	for i := range 3 {
		n, err := Start(c)
		must(t, err)
		q := &queue{Node: n}
		q.lead(t)
		put(t, q.db, "a", i)
		must(t, errors.Join(q.Confirm(), q.Raft.Barrier(0).Error()))
		if i != 1 {
			must(t, q.Raft.Snapshot().Error())
		}
		keep()
		for j := range 3 {
			put(t, q.db, "b", fmt.Sprint(i, j))
			must(t, q.Confirm())
		}
		must(t, q.Raft.Barrier(0).Error())
		keep()
		must(t, q.db.Close())
		must(t, q.Close())
		c.Queue = take(t, dir)
	}
	_, logs, _, err := c.files()
	must(t, err)
	last, err := logs.LastIndex()
	must(t, err)
	term, err := logs.GetUint64([]byte("CurrentTerm"))
	must(t, err)
	must(t, logs.StoreLogs([]*raft.Log{{Index: last + 1, Term: term, Type: raft.LogNoop}, {Index: last + 2, Term: term, Type: raft.LogNoop}}))
	keep()
	must(t, logs.SetUint64([]byte("CurrentTerm"), term+1))
	must(t, logs.SetUint64([]byte("LastVoteTerm"), term+1))
	must(t, logs.Set([]byte("LastVoteCand"), []byte("another")))
	keep()
	knows = promised(t, logs)
	must(t, errors.Join(logs.Close(), c.Queue.Close()))
	return moments, knows
}

// The rule: a machine takes part under its name only with all it ever confirmed
// and every vote it gave, whatever became of its files. And it does take part
// if its log and the proof are whole. The one thing that nobody can see is that
// the proof was put back to an earlier state together with the log.
func TestOnlyAWholeLogTakesPart(t *testing.T) {
	t.Parallel()
	moments, knows := lived(t)
	final := moments[len(moments)-1]
	t.Log(knows)
	copies := func(files map[string][]byte) (names []string) {
		for name := range files {
			if strings.HasPrefix(name, "standby/copy-") {
				names = append(names, name)
			}
		}
		return names
	}
	log, wal, shm, start := "standby/log.db", "standby/log.db-wal", "standby/log.db-shm", "standby/"+baseName
	if len(final[wal]) == 0 || len(copies(final)) != 1 {
		t.Fatalf("no crash: %v", final)
	}
	harms := []string{"whole", "gone", "flipped", "cut", "old"}
	files := []string{log, wal, store.ProofFile, start, copies(final)[0], "standby/id"}
	var accepted, refused atomic.Int64
	try := func(r *rand.Rand, seed uint64, how [6]string) {
		now, old := map[string][]byte{}, map[string]int{}
		for name, raw := range final {
			now[name] = raw
		}
		when := r.IntN(len(moments) - 1)
		for i, name := range files {
			raw := slices.Clone(final[name])
			switch how[i] {
			case "whole":
				continue
			case "gone":
				delete(now, name)
				continue
			case "flipped":
				raw[r.IntN(len(raw))] ^= 1 << r.IntN(8)
			case "cut":
				raw = raw[:r.IntN(len(raw))]
			case "old":
				if r.IntN(2) == 0 { // or all from one moment
					when = r.IntN(len(moments) - 1)
				}
				old[name] = when
				raw = moments[when][name]
			}
			now[name] = raw
		}
		if r.IntN(3) == 0 {
			delete(now, shm)
		}
		dir, err := os.MkdirTemp("", "whole")
		must(t, err)
		defer os.RemoveAll(dir)
		must(t, os.MkdirAll(filepath.Join(dir, store.StandbyDir), 0o700))
		for name, raw := range now {
			must(t, os.WriteFile(filepath.Join(dir, filepath.FromSlash(name)), raw, 0o600))
		}
		c := Config{Queue: take(t, dir)}
		defer c.Queue.Close()
		_, logs, _, err := c.files()
		if err != nil {
			refused.Add(1)
			if !errors.Is(err, store.ErrCorrupt) {
				t.Errorf("seed %d, %v: %v", seed, how, err)
			}
			if how[0] == "whole" && how[1] == "whole" && (how[2] == "whole" || how[2] == "old") {
				t.Errorf("seed %d, %v: a whole log is refused: %v", seed, how, err)
			}
			return
		}
		defer logs.Close()
		accepted.Add(1)
		if id, err := os.ReadFile(idPath(c.Queue)); c.ID != "home" || string(id) != "home" || err != nil {
			t.Errorf("seed %d, %v: its name is %q, and the file has %q, %v", seed, how, c.ID, id, err)
		}
		if has := promised(t, logs); has != knows {
			if how[2] == "old" && how[0] != "whole" || how[2] == "old" && how[1] != "whole" {
				return // both put back
			}
			t.Errorf("seed %d, %v from %v: it takes part, and knows only: %s", seed, how, old, has)
		}
	}
	var all [][6]string
	for i := range 5 * 5 * 5 * 5 * 5 * 5 {
		all = append(all, [6]string{harms[i%5], harms[i/5%5], harms[i/25%5], harms[i/125%5], harms[i/625%5], harms[i/3125]})
	}
	if os.Getenv("EVERY_HARM") == "" {
		rand.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
		all = all[:len(all)/40]
	}
	var tries sync.WaitGroup
	for part := range slices.Chunk(all, len(all)/8+1) { // each waits for the disk most of the time
		seed := rand.Uint64()
		tries.Go(func() {
			r := rand.New(rand.NewPCG(seed, 0))
			for _, how := range part {
				try(r, seed, how)
			}
		})
	}
	tries.Wait()
	t.Logf("%d take part, %d are refused", accepted.Load(), refused.Load())
}

// A crash can come at any point of a change, and never costs a machine its
// vote.
func TestACrashIsNoLoss(t *testing.T) {
	t.Parallel()
	_, l := starts(t)
	q := l.base.queue
	reopen := func(what string) {
		t.Helper()
		must(t, l.Close())
		var err error
		l, err = openLog(q)
		must(t, err)
		if first, err := l.proven(q.Proof()); err != nil || first {
			t.Fatalf("%s: %v %v", what, first, err)
		}
	}
	for i := range uint64(5) { // so that each slot has its turn
		before, err := os.ReadFile(q.Proof())
		must(t, err)
		must(t, l.SetUint64([]byte("LastVoteTerm"), i))
		after, err := os.ReadFile(q.Proof())
		must(t, err)
		slot := l.proof.next ^ 1
		for what, slotIs := range map[string][]byte{
			"nothing of the proof is written": before[slot*slotSize:][:recordSize],
			"half of it is":                   append(slices.Clone(after[slot*slotSize:][:recordSize/2]), before[slot*slotSize+recordSize/2:][:recordSize/2]...),
			"rubbish is":                      bytes.Repeat([]byte{7}, recordSize),
			"all of it is":                    after[slot*slotSize:][:recordSize],
		} {
			file := slices.Clone(before)
			copy(file[slot*slotSize:], slotIs)
			must(t, os.WriteFile(q.Proof(), file, 0o600))
			reopen(what)
		}
	}
	// The first change of all, and the first after an upgrade.
	for _, proof := range []bool{false, true} {
		_, err := l.db.Exec("DELETE FROM stable WHERE k=?", recordKey)
		must(t, err)
		must(t, l.SetUint64([]byte("CurrentTerm"), 3)) // any version kept this one
		_, err = l.db.Exec("DELETE FROM stable WHERE k=?", recordKey)
		must(t, err)
		if proof {
			is, err := recordOf(l.db)
			must(t, err)
			is.Count = 1
			p, err := newProof(q.Proof(), is)
			must(t, errors.Join(err, p.f.Close()))
			reopen("the log's own first record is missing")
			continue
		}
		must(t, os.Remove(q.Proof()))
		must(t, l.Close())
		l, err = openLog(q)
		must(t, err)
		if first, err := l.proven(q.Proof()); err != nil || !first {
			t.Fatalf("an earlier version's log: %v %v", first, err)
		}
		must(t, l.begin(q.Proof(), "home"))
		reopen("after an upgrade")
	}
}

// A write that fails ends the process, with all that was confirmed still here.
// Raft would go on: with a log that it believes ends elsewhere, or with a copy
// and no log. In a small TMPDIR of its own the volume gets full too, besides what
// any disk can show.
func TestAFailedWriteEndsTheProcess(t *testing.T) {
	const entries = 10
	if how := os.Getenv("FAILED_WRITE"); how != "" {
		dir, what, _ := strings.Cut(how, "\n")
		what, full := strings.CutPrefix(what, "full: ")
		c := Config{Queue: take(t, dir)}
		_, l, b, err := c.files()
		must(t, err)
		b.fail = func(error) {}
		switch what {
		case "proof":
			must(t, l.proof.f.Close()) // no write reaches it
			err = l.StoreLogs([]*raft.Log{{Index: entries + 1, Term: 9, Type: raft.LogNoop}})
		case "entry": // after a cut, as a new leader has it
			if full {
				fill(t, dir, 256<<10)
			} else {
				l.db.SetMaxOpenConns(1)
				var pages int
				must(t, l.db.QueryRow("PRAGMA page_count").Scan(&pages))
				must(t, l.db.QueryRow(fmt.Sprintf("PRAGMA max_page_count=%d", pages)).Scan(&pages))
			}
			must(t, l.DeleteRange(6, entries))
			err = l.StoreLogs([]*raft.Log{{Index: 6, Term: 9, Data: make([]byte, 4<<20)}})
		case "start": // of a copy that would replace the log
			s := b.sink(t, 5, 9)
			_, err = s.Write(blank(1 << 14))
			must(t, err)
			if full {
				fill(t, dir, 0)
			} else {
				must(t, os.Chmod(c.Queue.Dir(), 0o500))
			}
			err = s.Close()
		}
		t.Fatalf("it goes on: %v", err)
	}
	t.Parallel()
	ways := []string{"proof", "entry", "start"}
	var disk syscall.Statfs_t
	must(t, syscall.Statfs(t.TempDir(), &disk))
	if disk.Blocks*uint64(disk.Bsize) <= 64<<20 {
		ways = append(ways, "full: entry", "full: start")
	}
	for _, way := range ways {
		t.Run(way, func(t *testing.T) {
			if way == "start" && os.Geteuid() == 0 {
				t.Skip("root may write anywhere")
			}
			_, l := starts(t)
			q := l.base.queue
			for i := uint64(1); i <= entries; i++ {
				must(t, l.StoreLog(&raft.Log{Index: i, Term: 1}))
			}
			must(t, errors.Join(l.Close(), q.Close()))
			dir := filepath.Dir(q.Dir())
			cmd := exec.Command(os.Args[0], "-test.run=^TestAFailedWriteEndsTheProcess$")
			cmd.Env = append(os.Environ(), "FAILED_WRITE="+dir+"\n"+way)
			testhost.InheritSlot(cmd)
			said, err := cmd.CombinedOutput()
			t.Logf("%s", said)
			if err == nil || strings.Contains(string(said), "it goes on") || !strings.Contains(string(said), "standby: ") {
				t.Errorf("%v", err)
			}
			must(t, os.Chmod(q.Dir(), 0o700))
			must(t, os.RemoveAll(filepath.Join(dir, "ballast")))
			again := Config{Queue: take(t, dir)}
			defer again.Queue.Close()
			_, l, b, err := again.files()
			must(t, err)
			defer l.Close()
			want := map[string]uint64{"proof": entries + 1, "entry": 5, "start": entries}[strings.TrimPrefix(way, "full: ")]
			at, bad := b.load()
			if now, err := l.LastIndex(); now != want || at != nil || errors.Join(err, bad) != nil {
				t.Errorf("the log ends at %d and not %d, and begins with a new copy: %t, %v, %v", now, want, at != nil, err, bad)
			}
			must(t, l.StoreLog(&raft.Log{Index: want + 1, Term: 9}))
		})
	}
}

// fill takes all room on the volume of dir, and then gives some bytes back.
func fill(t *testing.T, dir string, free int) {
	t.Helper()
	dir = filepath.Join(dir, "ballast")
	must(t, errors.Join(os.Mkdir(dir, 0o700), os.WriteFile(filepath.Join(dir, "back"), make([]byte, free), 0o600)))
	for size, i := 1<<20, 0; size >= 512; i++ { // files of their own, as a volume may keep room for the metadata of one
		if err := localfs.WriteDurable(filepath.Join(dir, fmt.Sprint(i)), make([]byte, size)); errors.Is(err, syscall.ENOSPC) {
			size /= 2
		} else {
			must(t, err)
		}
	}
	must(t, os.Remove(filepath.Join(dir, "back")))
}

// A machine that lost its log begins anew at its old address, where the others
// still ask for the old member's vote. One that lacks a confirmed decision would
// win with it.
func TestANewMemberHasNoVote(t *testing.T) {
	t.Parallel()
	c := Config{ID: "new", Listen: address(t), Queue: take(t, t.TempDir()), Joins: true}
	n, err := Start(c)
	must(t, err)
	defer n.Close()
	other, err := raft.NewTCPTransport("127.0.0.1:0", nil, 1, 5*time.Second, io.Discard)
	must(t, err)
	defer other.Close()
	head := raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("b"), Addr: []byte(other.LocalAddr())}
	// A leader from before the loss may have lost to one that the old member voted
	// for. Its heartbeats go another way than its entries.
	follows := func(term uint64) {
		t.Helper()
		for _, last := range []uint64{0, 3} {
			var next raft.AppendEntriesResponse
			err := other.AppendEntries("old", raft.ServerAddress(c.Listen), &raft.AppendEntriesRequest{RPCHeader: head, Term: term, PrevLogEntry: last, PrevLogTerm: min(last, 1)}, &next)
			if (err == nil) != (term == 5) || next.Success && last != 0 {
				t.Errorf("a leader of term %d hears %+v, %v", term, next, err)
			}
		}
	}
	follows(4)
	n.Admit(5)
	follows(4)
	var vote raft.RequestVoteResponse
	if err := other.RequestVote("old", raft.ServerAddress(c.Listen), &raft.RequestVoteRequest{RPCHeader: head, Term: 5, LastLogIndex: 1, LastLogTerm: 1}, &vote); err == nil || vote.Granted {
		t.Errorf("it votes: %+v", vote)
	}
	var pre raft.RequestPreVoteResponse
	if err := other.RequestPreVote("old", raft.ServerAddress(c.Listen), &raft.RequestPreVoteRequest{RPCHeader: head, Term: 5, LastLogIndex: 1, LastLogTerm: 1}, &pre); err == nil || pre.Granted {
		t.Errorf("it would vote: %+v", pre)
	}
	follows(5) // and tells what it lacks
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
