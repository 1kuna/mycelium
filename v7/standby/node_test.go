package standby

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/contract"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/store"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// queue is a member and, while it leads, the database it writes.
type queue struct {
	*Node
	db *store.DB
}

func take(t *testing.T, dir string) *store.Claim {
	t.Helper()
	q, err := store.Take(filepath.Join(dir, "queue.db"))
	must(t, err)
	return q
}

// seed starts the log of a new queue, and returns its key.
func seed(t *testing.T, c Config) string {
	t.Helper()
	seal, err := store.NewSeal(store.NewSealKey())
	must(t, err)
	db, err := c.Queue.Open(contract.SystemClock{}, nil)
	must(t, err)
	must(t, db.Close())
	file, err := c.Queue.Rewrite(c.Queue.File(), seal)
	must(t, err)
	must(t, Seed(c, file))
	return seal.Key()
}

// end makes the queue a plain one again.
func end(t *testing.T, q *store.Claim) {
	t.Helper()
	file, err := End(t.Context(), Config{Queue: q})
	must(t, err)
	file, err = q.Rewrite(file, nil)
	must(t, err)
	must(t, q.Plain(file))
}

func (q *queue) lead(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	s, err := q.Lead(ctx)
	must(t, err)
	q.db, err = q.cfg.Queue.Open(contract.SystemClock{}, s)
	must(t, err)
	q.Serving()
}

func put(t *testing.T, db *store.DB, key string, v any) {
	t.Helper()
	_, err := db.Write(func(tx *store.Tx) error { return tx.Put(store.Settings, key, v) })
	must(t, err)
}

func get(t *testing.T, db *store.DB, key string) (v string) {
	t.Helper()
	must(t, db.Read(func(tx *store.Tx) error { _, err := tx.Get(store.Settings, key, &v); return err }))
	return v
}

// freeze copies a member's files as a power cut would leave them if every
// write had landed.
func freeze(t *testing.T, q *store.Claim) string {
	t.Helper()
	for {
		start, _ := os.ReadFile(filepath.Join(q.Dir(), baseName))
		to := freezeOnce(t, q)
		if now, _ := os.ReadFile(filepath.Join(q.Dir(), baseName)); bytes.Equal(start, now) {
			return to // or files of before and after a new starting point are mixed
		}
	}
}

func freezeOnce(t *testing.T, q *store.Claim) string {
	t.Helper()
	to := t.TempDir()
	if raw, err := os.ReadFile(q.Proof()); err == nil { // first, since the log is never behind it
		must(t, os.WriteFile(filepath.Join(to, store.ProofFile), raw, 0o600))
	}
	from := q.Dir()
	must(t, filepath.WalkDir(from, func(path string, e fs.DirEntry, err error) error {
		name, _ := filepath.Rel(from, path)
		at := filepath.Join(to, store.StandbyDir, name)
		switch {
		case errors.Is(err, fs.ErrNotExist): // some come and go
			return nil
		case err != nil:
			return err
		case e.IsDir():
			return os.Mkdir(at, 0o700)
		case e.Type()&fs.ModeSymlink != 0:
			link, err := os.Readlink(path)
			return errors.Join(err, os.Symlink(link, at))
		}
		raw, err := os.ReadFile(path)
		if err == nil {
			err = os.WriteFile(at, raw, 0o600)
		} else if errors.Is(err, fs.ErrNotExist) {
			err = nil
		}
		return err
	}))
	link, err := os.Readlink(filepath.Join(filepath.Dir(q.Dir()), "queue.db"))
	must(t, err)
	must(t, os.Symlink(link, filepath.Join(to, "queue.db")))
	return to
}

func TestAloneAndBack(t *testing.T) {
	t.Parallel()
	c := Config{Queue: take(t, t.TempDir()), Silence: 200 * time.Millisecond}
	seed(t, c)
	n, err := Start(c)
	must(t, err)
	q := &queue{Node: n}
	q.lead(t)
	raw := make([]byte, 35<<20)
	rand.Read(raw)
	big := fmt.Sprintf("%x", raw) // one commit of 70 MB
	put(t, q.db, "big", big)
	put(t, q.db, "last", "kept")
	must(t, q.Confirm())

	dir := freeze(t, c.Queue)
	must(t, q.db.Close())
	must(t, q.Close())
	c.Queue = take(t, dir)
	if _, err := c.Queue.Open(contract.SystemClock{}, nil); err == nil {
		t.Error("opened a copied queue as a plain one")
	}

	// The machine that lost power brings its database back from the log.
	n, err = Start(c)
	must(t, err)
	q = &queue{Node: n}
	q.lead(t)
	if get(t, q.db, "last") != "kept" || get(t, q.db, "big") != big {
		t.Fatal("a confirmed commit is gone")
	}
	put(t, q.db, "last", "later")
	must(t, q.db.Close())
	must(t, q.Close())

	db, err := store.Open(filepath.Join(dir, "queue.db"), contract.SystemClock{})
	if err == nil {
		t.Fatal("opened a copied queue as a plain one")
	}
	c.Queue = take(t, dir)
	end(t, c.Queue)
	must(t, c.Queue.Close())
	db, err = store.Open(filepath.Join(dir, "queue.db"), contract.SystemClock{})
	must(t, err)
	defer db.Close()
	if get(t, db, "last") != "later" || get(t, db, "big") != big {
		t.Fatal("a plain queue lacks what the log held")
	}
	must(t, db.Verify(t.Context()))
}

func address(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	defer l.Close()
	return l.Addr().String()
}

// What another machine holds, and what it is sent, must say nothing of what the
// queue does: not while it stands by, nor when it leads, nor of what was
// deleted. One that left gets nothing new. The link is plain here, so that the
// test sees what the members say inside TLS.
func TestAnotherMachineHoldsNothingReadable(t *testing.T) {
	t.Parallel()
	home := Config{ID: "home", Listen: address(t), Queue: take(t, t.TempDir())}
	other := Config{ID: "other", Listen: address(t), Queue: take(t, t.TempDir()), Joins: true}
	seed(t, home)
	n, err := Start(home)
	must(t, err)
	old := &queue{Node: n}
	old.lead(t)
	write := func(q *queue, from, to int) {
		for i := from; i < to; i++ {
			_, err := q.db.Write(func(tx *store.Tx) error {
				id := fmt.Sprintf("secret-id-%d", i)
				_, err := tx.Append(store.Logs, store.LogRow{Job: id, Text: strings.Repeat("secret-log ", 500)}, id, int64(i))
				return errors.Join(err, tx.Delete(store.Jobs, fmt.Sprintf("secret-id-%d", i-5)),
					tx.PutJob(&store.Job{ID: id, Spec: contract.Spec{Project: "secret-project", Name: "secret-name", SubmissionKey: "secret-key-" + id, Environment: contract.Environment{Files: map[string][]byte{"secret-lock": nil}}, Run: contract.RunSpec{Command: []string{"/secret/path"}}}}))
			})
			must(t, err)
		}
		must(t, q.Confirm())
	}
	write(old, 0, 100)

	// Everything between the two goes through here.
	var said safeBuffer
	through := func(to string) string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		must(t, err)
		t.Cleanup(func() { l.Close() })
		go func() {
			for {
				in, err := l.Accept()
				if err != nil {
					return
				}
				out, err := net.Dial("tcp", to)
				if err != nil {
					in.Close()
					continue
				}
				for _, c := range [][2]net.Conn{{in, out}, {out, in}} {
					go func() { io.Copy(io.MultiWriter(c[0], &said), c[1]); c[0].Close() }()
				}
			}
		}()
		return l.Addr().String()
	}
	n, err = Start(other)
	must(t, err)
	next := &queue{Node: n}
	must(t, old.Raft.AddVoter("home", raft.ServerAddress(through(home.Listen)), 0, 0).Error())
	next.Admit(1)
	must(t, old.Raft.AddVoter("other", raft.ServerAddress(through(other.Listen)), 0, 0).Error())
	write(old, 100, 200)

	// While one of the two was away the other had no majority, so either may lead.
	leads := func(back *queue, id raft.ServerID) {
		for by := raft.ServerID(""); by != id; time.Sleep(50 * time.Millisecond) {
			if _, by = back.Raft.LeaderWithID(); by == back.ID() {
				back.Move(id)
			}
		}
	}
	level := func() {
		for next.Raft.AppliedIndex() < old.Raft.CommitIndex() {
			time.Sleep(10 * time.Millisecond)
		}
	}
	silent := func(what string, data []byte) {
		t.Helper()
		for _, word := range []string{"secret", "CREATE", "queued", "SQLite format"} {
			if at := bytes.Index(data, []byte(word)); at >= 0 && !((word == "CREATE" || word == "SQLite format") && strings.HasPrefix(what, "log.db")) {
				t.Errorf("%s says %q", what, data[max(0, at-20):min(len(data), at+60)])
			}
		}
	}
	files := func() (bytes int) {
		t.Helper()
		must(t, filepath.WalkDir(filepath.Dir(other.Queue.Dir()), func(path string, e fs.DirEntry, err error) error {
			if err != nil || !e.Type().IsRegular() {
				return err
			}
			// A prepared run stays mode 000 until promotion. Inspect
			// those bytes too, then restore the protection.
			if e.Name() == "queue.db" && strings.HasPrefix(filepath.Base(filepath.Dir(path)), "run-") {
				info, err := e.Info()
				if err != nil {
					return err
				}
				if info.Mode().Perm() == 0 {
					if err := os.Chmod(path, 0400); err != nil {
						return err
					}
					defer func() { must(t, os.Chmod(path, 0)) }()
				}
			}
			data, err := os.ReadFile(path)
			silent(e.Name(), data)
			bytes += len(data)
			return err
		}))
		return bytes
	}
	level()
	if held, sent := files(), len(said.all()); held < 1<<20 || sent < 1<<20 {
		t.Fatalf("it holds %d bytes and was sent %d", held, sent)
	}
	must(t, old.db.Close())
	next.Compared(contract.CopySame)
	must(t, old.Move("other"))
	must(t, old.Close())
	home.Queue, home.Joins = take(t, filepath.Dir(home.Queue.File())), true
	n, err = Start(home)
	must(t, err)
	old = &queue{Node: n}
	leads(old, "other")
	next.lead(t)
	write(next, 200, 300)
	files()
	silent("the link", said.all())

	// It hands the queue back and leaves.
	must(t, next.db.Close())
	old.Compared(contract.CopySame)
	must(t, next.Move("home"))
	must(t, next.Close())
	other.Queue = take(t, filepath.Dir(other.Queue.File()))
	n, err = Start(other)
	must(t, err)
	next = &queue{Node: n}
	leads(next, "home")
	old.lead(t)
	must(t, old.Confirm())
	level()
	must(t, old.Raft.RemoveServer("other", 0, 0).Error())
	was, last := len(said.all()), next.Raft.LastIndex()
	write(old, 300, 400)
	if sent := len(said.all()) - was; sent > 64<<10 || next.Raft.LastIndex() > last+1 {
		t.Errorf("a machine that left was sent %d bytes, and has %d new entries", sent, next.Raft.LastIndex()-last)
	}
	must(t, old.db.Close())
	must(t, errors.Join(old.Close(), next.Close()))
}

type safeBuffer struct {
	mu sync.Mutex
	b  []byte
}

func (s *safeBuffer) Write(b []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.b = append(s.b, b...)
	return len(b), nil
}

func (s *safeBuffer) all() []byte { s.mu.Lock(); defer s.mu.Unlock(); return bytes.Clone(s.b) }

func TestTakeover(t *testing.T) {
	t.Parallel()
	var members []*queue
	for i := range 3 {
		c := Config{ID: fmt.Sprint(i), Listen: address(t), Queue: take(t, t.TempDir()), Joins: i != 0}
		if i == 0 {
			seed(t, c)
		}
		n, err := Start(c)
		must(t, err)
		members = append(members, &queue{Node: n})
	}
	old := members[0]
	old.lead(t)
	for _, m := range members[1:] {
		m.Admit(1)
		must(t, old.Raft.AddVoter(raft.ServerID(m.cfg.ID), raft.ServerAddress(m.cfg.Listen), 0, 0).Error())
		m.Compared(contract.CopySame) // as the leader's Group tells it
	}
	door := httptest.NewServer(old.Door(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/empty":
		case "/gone":
			w.WriteHeader(http.StatusGone)
		default:
			io.WriteString(w, "yes")
		}
	})))
	defer door.Close()
	for path, want := range map[string]int{"/empty": 200, "/gone": 410, "/": 200} {
		resp, err := http.Get(door.URL + path)
		must(t, err)
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s: %d, want %d", path, resp.StatusCode, want)
		}
	}
	for i := range 200 {
		put(t, old.db, fmt.Sprint(i), bytes.Repeat([]byte("x"), 9000))
	}
	put(t, old.db, "last", "kept")
	must(t, old.Confirm())

	must(t, old.Raft.Shutdown().Error()) // the machine dies: nothing of it is heard again
	var next *queue
	for deadline := time.Now().Add(40 * time.Second); next == nil; time.Sleep(10 * time.Millisecond) {
		for _, m := range members[1:] {
			if m.Raft.State() == raft.Leader {
				next = m
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("nobody took over")
		}
	}
	next.lead(t)
	if got := get(t, next.db, "last"); got != "kept" {
		t.Fatalf("a confirmed commit is gone: %q", got)
	}
	must(t, next.db.Verify(t.Context()))
	put(t, next.db, "last", "after")
	must(t, next.Confirm())

	// The old queue never saw that, and says nothing.
	for _, path := range []string{"/empty", "/gone", "/"} {
		if resp, err := http.Get(door.URL + path); err == nil {
			t.Errorf("the old queue still answered %s with %d", path, resp.StatusCode)
			resp.Body.Close()
		}
	}
	must(t, next.db.Close())
	for _, m := range members[1:] {
		must(t, m.Close())
	}
	old.db.Close()
}

// Of three machines one was away for long, another dies, and the queue's restarts
// before it can tell that all it had written is confirmed.
func TestTheOneThatIsAheadSendsACopy(t *testing.T) {
	t.Parallel()
	var members []*queue
	start := func(c Config) *queue {
		n, err := Start(c)
		must(t, err)
		return &queue{Node: n}
	}
	for i := range 3 {
		c := Config{ID: fmt.Sprint(i), Listen: address(t), Queue: take(t, t.TempDir()), Joins: i != 0, Trailing: 1}
		if i == 0 {
			seed(t, c)
		}
		members = append(members, start(c))
	}
	ahead, away := members[0], members[1]
	ahead.lead(t)
	for _, m := range members[1:] {
		m.Admit(1)
		must(t, ahead.Raft.AddVoter(raft.ServerID(m.cfg.ID), raft.ServerAddress(m.cfg.Listen), 0, 0).Error())
	}
	write := func(from, to int) {
		for i := from; i < to; i++ {
			put(t, ahead.db, fmt.Sprint(i%30), bytes.Repeat([]byte{byte('a' + i%26)}, 9000))
		}
		must(t, ahead.Confirm())
	}
	write(0, 10)
	must(t, away.Close())
	// Reading to EOF is not installation. The receiver may still be
	// checking and syncing the file when the next snapshot comes due.
	// Exercise both sides of the disk floor regardless of how much
	// space the developer or test runner happens to have.
	b := ahead.logs.base
	b.mu.Lock()
	b.room = func() bool { return true }
	b.mu.Unlock()
	at, stream, err := b.Open("")
	must(t, err)
	_, err = io.Copy(io.Discard, stream)
	must(t, err)
	write(10, 20)
	if err := ahead.Raft.Snapshot().Error(); err == nil {
		t.Fatal("advanced the starting point during installation")
	}
	must(t, ahead.logs.GetLog(at.Index+1, &raft.Log{}))
	b.mu.Lock()
	b.room = func() bool { return false }
	held := b.holding()
	b.room = func() bool { return true }
	b.mu.Unlock()
	if held {
		t.Fatal("an active transfer could consume the disk reserve")
	}
	must(t, stream.Close()) // the receiver disappeared
	must(t, stream.Close())
	must(t, ahead.Raft.Snapshot().Error()) // the log no longer reaches back to the one away
	write(20, 50)
	must(t, members[2].Close())
	must(t, errors.Join(ahead.db.Close(), ahead.Close()))

	for _, q := range members[:2] {
		c := q.cfg
		c.Queue, c.Joins = take(t, filepath.Dir(c.Queue.File())), true
		q.Node = start(c).Node
	}
	ahead.lead(t)
	write(50, 51)
	must(t, ahead.db.Verify(t.Context()))
	for start := time.Now(); away.file.at() != ahead.file.at(); time.Sleep(10 * time.Millisecond) {
		if time.Since(start) > 10*time.Second {
			t.Fatal("the copy that was sent isn't the queue's")
		}
	}
	must(t, away.file.copyTo(io.Discard, nil))
	must(t, ahead.db.Close())
	must(t, errors.Join(ahead.Close(), away.Close()))
}

// A leader that dies halfway through a large commit leaves nothing of it.
func TestHalfCommit(t *testing.T) {
	t.Parallel()
	q := take(t, t.TempDir())
	defer q.Close()
	must(t, q.MakeDir())
	path := q.Copy("1")
	must(t, os.WriteFile(path, nil, 0o600))
	f := &pageFile{queue: q}
	must(t, f.open(base{copyState: copyState{Copy: "1", PageSize: 4096}}))
	defer f.close()
	p := store.Pages{Size: 3000, PageSize: 4096}
	for i := range 3000 {
		p.No = append(p.No, uint32(i+1))
		p.Data = append(p.Data, bytes.Repeat([]byte{byte(i)}, 4096)...)
	}
	index := uint64(0)
	apply := func(term uint64, raw []byte) { index++; f.Apply(&raft.Log{Index: index, Term: term, Data: raw}) }
	size := func() int64 { i, err := os.Stat(path); must(t, err); return i.Size() }
	var parts [][]byte
	for raw := range encode(p) {
		parts = append(parts, raw)
	}
	if len(parts) != 3 {
		t.Fatalf("%d entries", len(parts))
	}
	apply(1, parts[0])
	apply(1, parts[1])
	if _, err := f.Snapshot(); err == nil || size() != 0 {
		t.Fatalf("half a commit reached the file: %d bytes, %v", size(), err)
	}
	for _, raw := range parts {
		apply(2, raw)
	}
	got, err := os.ReadFile(path)
	must(t, err)
	if !bytes.Equal(got, p.Data) {
		t.Fatal("the whole commit is not in the file")
	}
}

// Whoever sees a decision and asks whether it is kept waits for it, even in
// the moment between its commit and its way into the log.
func TestConfirmCoversWhatAReaderSees(t *testing.T) {
	t.Parallel()
	c := Config{Queue: take(t, t.TempDir()), Silence: 200 * time.Millisecond}
	seed(t, c)
	n, err := Start(c)
	must(t, err)
	q := &queue{Node: n}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	s, err := n.Lead(ctx)
	must(t, err)
	begin := s.Begin
	s.Begin = func() (func(store.Pages, error) error, error) {
		ship, err := begin()
		if q.db == nil {
			return ship, err
		}
		return func(p store.Pages, failed error) error {
			if get(t, q.db, "a") != "seen" {
				t.Error("the reader does not see the commit yet")
			}
			confirmed := make(chan error, 1)
			go func() { confirmed <- q.Confirm() }()
			select {
			case <-confirmed:
				t.Error("confirmed a decision that is not in the log")
			case <-time.After(300 * time.Millisecond):
			}
			return ship(p, failed)
		}, err
	}
	q.db, err = c.Queue.Open(contract.SystemClock{}, s)
	must(t, err)
	put(t, q.db, "a", "seen")
	must(t, q.Confirm())
	must(t, q.db.Close())
	must(t, q.Close())
}

// starts is a member's log and starting point, without the member.
func starts(t *testing.T) (*baseStore, *raftLog) {
	t.Helper()
	q := take(t, t.TempDir())
	must(t, q.MakeDir())
	b := &baseStore{queue: q, live: &pageFile{queue: q}, fail: func(error) {}}
	l, err := newLog(q, "home")
	must(t, err)
	t.Cleanup(func() { l.Close(); q.Close() })
	l.base, b.log = b, l
	return b, l
}

// blank is what a database of some pages of 512 bytes looks like from here.
func blank(pages int) []byte {
	b := make([]byte, 512*pages)
	b[16] = 2
	return b
}

func (b *baseStore) sink(t *testing.T, index, term uint64) raft.SnapshotSink {
	t.Helper()
	s, err := b.Create(raft.SnapshotVersionMax, index, term, raft.Configuration{}, 1, nil)
	must(t, err)
	return s
}

// A standby can ask for a new starting point while a whole copy arrives. The
// older point must not replace the copy's: the log no longer reaches back to it.
func TestAnOlderStartingPointNeverReplacesANewer(t *testing.T) {
	t.Parallel()
	b, _ := starts(t)
	whole, late := blank(2), blank(1)
	own, copied := b.sink(t, 10, 1), b.sink(t, 50, 1)
	_, err := copied.Write(whole)
	must(t, errors.Join(err, copied.Close()))
	if own.Close() == nil {
		t.Error("raft would drop the log up to an older point")
	}
	older := b.sink(t, 20, 1)
	if _, err := older.Write(late); err != nil || older.Close() == nil {
		t.Errorf("an older copy was taken: %v", err)
	}
	start, err := b.load()
	must(t, err)
	copies, err := b.queue.Copies()
	must(t, err)
	if start.Index != 50 || len(start.sums) != 2 || len(copies) != 1 || copies[0] != b.queue.Copy(start.Copy) {
		t.Errorf("a restart begins at %d with %d pages of %s, and here are %v", start.Index, len(start.sums), start.Copy, copies)
	}
	must(t, b.sink(t, 60, 1).Close())
}

// A leader that waited too long for an answer sends its copy again. The first
// one can still arrive after the entries that followed the second.
func TestALateCopyTakesNothingAway(t *testing.T) {
	t.Parallel()
	c := Config{ID: "0", Listen: address(t), Queue: take(t, t.TempDir())}
	seed(t, c)
	n, err := Start(c)
	must(t, err)
	leader := &queue{Node: n}
	leader.lead(t)
	other := Config{ID: "1", Listen: address(t), Queue: take(t, t.TempDir()), Joins: true}
	standby, err := Start(other)
	must(t, err)
	standby.Admit(1)
	must(t, leader.Raft.AddVoter("1", raft.ServerAddress(other.Listen), 0, 0).Error())
	for i := range 20 {
		put(t, leader.db, fmt.Sprint(i), "kept")
	}
	must(t, leader.Confirm())
	first, err := standby.logs.FirstIndex()
	must(t, err)

	at, whole, err := (&baseStore{queue: c.Queue, live: leader.file}).Open("")
	must(t, err)
	wire, err := raft.NewTCPTransport("127.0.0.1:0", nil, 1, 5*time.Second, io.Discard)
	must(t, err)
	defer wire.Close()
	var answer raft.InstallSnapshotResponse
	late := raft.InstallSnapshotRequest{RPCHeader: raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("0"), Addr: []byte(c.Listen)},
		SnapshotVersion: at.Version, Term: leader.Raft.CurrentTerm(), LastLogIndex: at.Index, LastLogTerm: at.Term, Size: at.Size,
		Configuration: raft.EncodeConfiguration(at.Configuration), ConfigurationIndex: at.ConfigurationIndex}
	if err := wire.InstallSnapshot("1", raft.ServerAddress(other.Listen), &late, &answer, whole); err == nil || answer.Success {
		t.Errorf("the late copy was taken: %+v", answer)
	}
	if now, err := standby.logs.FirstIndex(); err != nil || now != first {
		t.Errorf("the log began at %d and now begins at %d: %v", first, now, err)
	}
	put(t, leader.db, "last", "after")
	must(t, leader.Confirm()) // which takes both
	must(t, leader.db.Close())
	must(t, leader.Close())
	must(t, standby.Close())
	other.Queue = take(t, filepath.Dir(other.Queue.File()))
	again, err := Start(other)
	must(t, err)
	must(t, again.Close())
}

// A copy can end inside a log that went another way. Then nothing of that log
// may stay, also when the power goes before it is dropped.
func TestACopyReplacesALogThatWentAnotherWay(t *testing.T) {
	t.Parallel()
	b, l := starts(t)
	fill := func() {
		t.Helper()
		var all []*raft.Log
		for i := uint64(2); i <= 10; i++ {
			all = append(all, &raft.Log{Index: i, Term: 1})
		}
		must(t, l.StoreLogs(all))
	}
	last := func(want uint64) {
		t.Helper()
		if got, err := l.LastIndex(); err != nil || got != want {
			t.Errorf("the log ends at %d, want %d: %v", got, want, err)
		}
	}
	fill()
	must(t, b.save(base{SnapshotMeta: raft.SnapshotMeta{Index: 1, Term: 1}}))
	var ended error
	b.fail = func(err error) { ended = err }
	s := b.sink(t, 5, 2)
	_, err := s.Write(blank(2))
	must(t, err)
	if err := s.Close(); err == nil || ended == nil {
		t.Errorf("raft goes on with entries that are gone: %v", err)
	}
	last(0)

	fill()
	must(t, l.follow(&raft.SnapshotMeta{Index: 5, Term: 1}))
	must(t, l.follow(&raft.SnapshotMeta{Index: 1, Term: 1}))
	last(10)
	must(t, l.follow(&raft.SnapshotMeta{Index: 5, Term: 2}))
	last(0)

	// What follows a missing entry may be confirmed, so it isn't dropped.
	fill()
	must(t, l.DeleteRange(5, 5))
	must(t, l.follow(&raft.SnapshotMeta{Index: 5, Term: 1}))
	last(10)
	must(t, l.follow(&raft.SnapshotMeta{Index: 11, Term: 1}))
	last(0)
}

// visit starts another process that reads the database as myce does. It returns
// once that has it open, and the process stays until leave is called.
func visit(t *testing.T, path, key string) (leave func()) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestReader$")
	cmd.Env = append(os.Environ(), "READER_FILE="+path, "READER_KEY="+key)
	testhost.InheritSlot(cmd)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	must(t, err)
	out, err := cmd.StdoutPipe()
	must(t, err)
	must(t, cmd.Start())
	t.Cleanup(func() { cmd.Process.Kill() })
	if said, err := bufio.NewReader(out).ReadString('\n'); said != "open\n" {
		t.Fatalf("the reader opened nothing: %q %v", said, err)
	}
	return func() { t.Helper(); must(t, errors.Join(in.Close(), cmd.Wait())) }
}

// TestReader is visit's process, and no test by itself.
func TestReader(t *testing.T) {
	if os.Getenv("READER_FILE") == "" {
		return
	}
	_, err := store.NewSeal(os.Getenv("READER_KEY"))
	must(t, err)
	db, err := store.OpenReader(os.Getenv("READER_FILE"))
	must(t, err)
	var rows int
	must(t, db.QueryRow("SELECT count(*) FROM meta").Scan(&rows))
	fmt.Println("open")
	io.Copy(io.Discard, os.Stdin)
	must(t, db.Close())
}

// lastRun is the database of the current or last run.
func lastRun(t *testing.T, dir string) string {
	t.Helper()
	all, err := filepath.Glob(filepath.Join(dir, store.StandbyDir, "run-*", "queue.db"))
	must(t, err)
	if len(all) != 1 {
		t.Fatalf("runs: %v", all)
	}
	return all[0]
}

// Whoever is last to close a SQLite database can move its WAL into the file, with
// decisions the log may lack. A command that reads the queue's while the queue is
// down may be that, and may still have it open at the next start.
func TestReadersChangeNothing(t *testing.T) {
	t.Parallel()
	c := Config{Queue: take(t, t.TempDir()), Silence: 200 * time.Millisecond}
	key := seed(t, c)
	n, err := Start(c)
	must(t, err)
	q := &queue{Node: n}
	q.lead(t)
	var leave []func()
	for run := range 4 {
		name := fmt.Sprint(run)
		put(t, q.db, name, bytes.Repeat([]byte{byte(run)}, 100_000))
		visit(t, lastRun(t, filepath.Dir(c.Queue.File())), key)() // comes and goes while the queue runs
		put(t, q.db, "last", name)
		must(t, q.Confirm())
		leave = append(leave, visit(t, lastRun(t, filepath.Dir(c.Queue.File())), key)) // stays over the next two stops
		if len(leave) > 2 {
			leave[0]()
			leave = leave[1:]
		}
		old, dir := q, ""
		if run%2 == 0 { // the power goes
			dir = freeze(t, c.Queue)
		}
		must(t, old.db.Close())
		must(t, old.Close())
		if dir == "" {
			dir = filepath.Dir(c.Queue.File())
		}
		visit(t, lastRun(t, dir), key)() // comes and goes while the queue is down
		leave = append(leave, visit(t, lastRun(t, dir), key))
		c.Queue = take(t, dir)
		n, err = Start(c)
		must(t, err)
		q = &queue{Node: n}
		q.lead(t)
		if got := get(t, q.db, "last"); got != name {
			t.Fatalf("holds %q, want %q", got, name)
		}
		must(t, q.db.Verify(t.Context()))
	}
	for _, leave := range leave {
		leave()
	}
	put(t, q.db, "last", "end")
	must(t, q.db.Close())
	must(t, q.Close())
	c.Queue = take(t, filepath.Dir(c.Queue.File()))
	end(t, c.Queue)
	db, err := c.Queue.Open(contract.SystemClock{}, nil)
	must(t, err)
	if got := get(t, db, "last"); got != "end" {
		t.Errorf("the plain queue holds %q", got)
	}
	must(t, db.Verify(t.Context()))
	must(t, db.Close())
	must(t, c.Queue.Close())
}

// A start refuses files that are not what the queue left, and says so.
func TestDamagedFilesStopTheStart(t *testing.T) {
	t.Parallel()
	c := Config{Queue: take(t, t.TempDir()), Silence: 200 * time.Millisecond}
	seed(t, c)
	n, err := Start(c)
	must(t, err)
	q := &queue{Node: n}
	q.lead(t)
	put(t, q.db, "old", bytes.Repeat([]byte("x"), 100_000))
	must(t, q.Confirm())
	must(t, n.Raft.Snapshot().Error())
	put(t, q.db, "then", "kept")
	put(t, q.db, "last", "kept")
	must(t, q.db.Close())
	must(t, q.Close())

	start := func(q *store.Claim) error {
		c := c
		c.Queue = q
		n, err := Start(c)
		if err != nil {
			return errors.Join(err, q.Close())
		}
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()
		_, err = n.Lead(ctx)
		return errors.Join(err, n.Close())
	}
	flip := func(path string, at int64) error {
		raw, err := os.ReadFile(path)
		if err == nil {
			raw[(at+int64(len(raw)))%int64(len(raw))] ^= 1
			err = os.WriteFile(path, raw, 0o600)
		}
		return err
	}
	needed := func(q *store.Claim) uint64 { // the first entry that a start applies
		at, err := (&baseStore{queue: q}).load()
		must(t, err)
		return at.Index + 1
	}
	for what, harm := range map[string]func(*store.Claim) error{
		"":                      func(*store.Claim) error { return nil },
		"a page nobody rewrote": func(q *store.Claim) error { return flip(q.Copy("1"), 3*4096) },
		"no copy":               func(q *store.Claim) error { return os.Remove(q.Copy("1")) },
		"the starting point":    func(q *store.Claim) error { return flip(filepath.Join(q.Dir(), baseName), -20) },
		"no log": func(q *store.Claim) error {
			all, err := filepath.Glob(logPath(q) + "*")
			for _, path := range all {
				err = errors.Join(err, os.Remove(path))
			}
			return err
		},
		"an entry of the log": func(q *store.Claim) error {
			l, err := openLog(q)
			must(t, err)
			_, err = l.db.Exec("UPDATE log SET data=zeroblob(length(data)) WHERE i=?", needed(q))
			return errors.Join(err, l.Close())
		},
		"an entry gone": func(q *store.Claim) error {
			l, err := openLog(q)
			must(t, err)
			_, err = l.db.Exec("DELETE FROM log WHERE i=?", needed(q))
			return errors.Join(err, l.Close())
		},
		// What a crash can leave is no damage. A standby that received a copy
		// died before its old log was cleared, and took entries again since.
		"fine: a gap before the starting point": func(q *store.Claim) error {
			l, err := openLog(q)
			must(t, err)
			_, err = l.db.Exec("DELETE FROM log WHERE i BETWEEN 3 AND ?", needed(q)-1)
			return errors.Join(err, l.Close())
		},
		"fine: a starting point cut short": func(q *store.Claim) error {
			return os.WriteFile(filepath.Join(q.Dir(), baseName+".tmp-1"), []byte("half"), 0o600)
		},
	} {
		dir := freeze(t, c.Queue)
		q := take(t, dir)
		must(t, harm(q))
		fine := what == "" || strings.HasPrefix(what, "fine")
		if err := start(q); fine && err != nil || !fine && !errors.Is(err, store.ErrCorrupt) {
			t.Errorf("damage %q: %v", what, err)
		} else {
			t.Logf("%q: %v", what, err)
		}
		if left, _ := filepath.Glob(filepath.Join(dir, store.StandbyDir, "*.tmp-*")); len(left) != 0 {
			t.Errorf("%q leaves %v", what, left)
		}
	}

	// A copy that this user may not open is no damaged one, and a start that
	// refuses removes nothing.
	if os.Geteuid() == 0 {
		return
	}
	q2 := take(t, freeze(t, c.Queue))
	other := q2.Copy("other")
	must(t, errors.Join(os.WriteFile(other, nil, 0o600), os.Chmod(q2.Copy("1"), 0)))
	if err := start(q2); err == nil || errors.Is(err, store.ErrCorrupt) {
		t.Errorf("a copy without permission: %v", err)
	}
	if _, err := os.Stat(other); err != nil {
		t.Error(err)
	}
}

// A standby says that its copy is damaged before the queue needs it.
func TestAStandbyFindsItsOwnDamage(t *testing.T) {
	t.Parallel()
	first := Config{ID: "0", Listen: address(t), Queue: take(t, t.TempDir())}
	seed(t, first)
	n, err := Start(first)
	must(t, err)
	lead := &queue{Node: n}
	lead.lead(t)
	put(t, lead.db, "old", bytes.Repeat([]byte("x"), 100_000))
	dir := t.TempDir()
	c := Config{ID: "1", Listen: address(t), Queue: take(t, dir), Joins: true}
	n, err = Start(c)
	must(t, err)
	n.Admit(1)
	must(t, lead.Raft.AddNonvoter("1", raft.ServerAddress(c.Listen), 0, 0).Error())
	for deadline := time.Now().Add(30 * time.Second); !n.file.proven(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no copy arrived")
		}
	}
	must(t, lead.Raft.Barrier(0).Error())
	for deadline := time.Now().Add(30 * time.Second); n.Raft.AppliedIndex() < lead.Raft.AppliedIndex(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the copy stays behind")
		}
	}
	must(t, n.Raft.Snapshot().Error()) // then nothing has to be replayed
	must(t, n.Close())
	c.Queue = take(t, dir)
	copies, err := c.Queue.Copies()
	must(t, err)
	raw, err := os.ReadFile(copies[0])
	must(t, err)
	raw[3*4096] ^= 1
	must(t, os.WriteFile(copies[0], raw, 0o600))
	must(t, lead.db.Close())
	must(t, lead.Close()) // or it could send a new copy first
	n, err = Start(c)
	must(t, err)
	for deadline := time.Now().Add(30 * time.Second); !n.Report().Bad; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a damaged standby says nothing")
		}
	}
	must(t, n.Err()) // it stays, as the leader may need its vote
	must(t, n.Close())
}

// People and scripts look into the queue while it runs, after a power cut and
// on a machine that only holds a copy, and change nothing by it.
func TestLookingIntoTheQueue(t *testing.T) {
	t.Parallel()
	c := Config{Queue: take(t, t.TempDir()), Silence: 200 * time.Millisecond}
	db := c.Queue.File()
	see := func(db, want string, up bool) {
		t.Helper()
		must(t, Look(t.Context(), db, func(d *sql.DB, running bool) error {
			var got string
			err := d.QueryRow("SELECT data FROM settings WHERE id='last'").Scan(&got)
			if got != `"`+want+`"` || running != up {
				t.Errorf("shows %s, running %v: want %q", got, running, want)
			}
			if _, err := d.Exec("DELETE FROM settings"); err == nil {
				t.Error("a look can write")
			}
			to := filepath.Join(t.TempDir(), "copy.db")
			file, _ := store.Readable(to)
			if _, copied := d.Exec("VACUUM INTO ?", file); copied != nil {
				return errors.Join(err, copied)
			}
			copied, failed := os.ReadFile(to)
			if !bytes.HasPrefix(copied, []byte("SQLite format 3")) {
				t.Error("no other program can read the copy")
			}
			return errors.Join(err, failed)
		}))
	}
	plain, err := c.Queue.Open(contract.SystemClock{}, nil)
	must(t, err)
	put(t, plain, "last", "plain")
	see(db, "plain", true)
	must(t, plain.Close())
	must(t, c.Queue.Close())
	see(db, "plain", false)

	c.Queue = take(t, filepath.Dir(db))
	seed(t, c)
	n, err := Start(c)
	must(t, err)
	q := &queue{Node: n}
	q.lead(t)
	put(t, q.db, "last", "one")
	must(t, q.Confirm())
	must(t, n.Raft.Snapshot().Error())
	put(t, q.db, "big", bytes.Repeat([]byte("x"), 9<<20)) // several entries
	put(t, q.db, "last", "two")
	must(t, q.Confirm())
	see(db, "two", true)

	dir := freeze(t, c.Queue)
	must(t, os.RemoveAll(filepath.Dir(lastRun(t, dir)))) // no copy of the log needs it
	see(filepath.Join(dir, "queue.db"), "two", false)
	must(t, os.Remove(filepath.Join(dir, store.ProofFile)))
	see(filepath.Join(dir, "queue.db"), "two", false) // it may be all that is left
	held := take(t, dir)
	if err := Look(t.Context(), filepath.Join(dir, "queue.db"), nil); err == nil || !strings.Contains(err.Error(), "only holds a copy") {
		t.Errorf("a copy whose queue runs elsewhere: %v", err)
	}
	must(t, held.Close())
	must(t, q.db.Close())
	must(t, q.Close())
	if err := Look(t.Context(), filepath.Join(t.TempDir(), "queue.db"), nil); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("no queue: %v", err)
	}
}

// An installed member listens at every address of its machine, so all of them say
// the same of where they are. Raft tells the candidates of a term apart by that.
func TestAMemberVotesForOnlyOne(t *testing.T) {
	t.Parallel()
	id := identity(t)
	_, port, err := net.SplitHostPort(address(t))
	must(t, err)
	l, err := newLink("127.0.0.1:0", *id, "", func() (string, error) { return "one", nil })
	must(t, err)
	leader := raft.NewNetworkTransport(l, 1, 5*time.Second, io.Discard)
	defer leader.Close()
	here := raft.ServerAddress(l.Addr().String())
	head := raft.RPCHeader{ProtocolVersion: raft.ProtocolVersionMax, ID: []byte("old"), Addr: []byte("old")}
	begin := func(name, listen, at string, last uint64) *Node {
		c := Config{ID: name, Listen: listen, Identity: id, Queue: take(t, t.TempDir()), Joins: true, Silence: 500 * time.Millisecond}
		n, err := Start(c)
		must(t, err)
		must(t, SetLineage(c.Queue, "one"))
		n.Admit(1)
		group := raft.Configuration{Servers: []raft.Server{{ID: "a", Address: here}, {ID: "b", Address: here}, {ID: "voter", Address: here}}}
		has := []*raft.Log{{Index: 1, Term: 1, Type: raft.LogConfiguration, Data: raft.EncodeConfiguration(group)}}
		for i := uint64(2); i <= last; i++ {
			has = append(has, &raft.Log{Index: i, Term: 1, Type: raft.LogNoop})
		}
		leader.CloseStreams() // to the one that had this address before
		var said raft.AppendEntriesResponse
		must(t, leader.AppendEntries("", raft.ServerAddress(at), &raft.AppendEntriesRequest{RPCHeader: head, Term: 1, Entries: has}, &said))
		if !said.Success {
			t.Fatalf("%s doesn't follow: %+v", name, said)
		}
		return n
	}
	asked := make(chan *raft.RequestVoteRequest, 100)
	over := make(chan struct{})
	defer close(over)
	go func() {
		for {
			select {
			case <-over:
				return
			case ask := <-leader.Consumer():
				if vote, ok := ask.Command.(*raft.RequestVoteRequest); ok {
					asked <- vote
					ask.Respond(&raft.RequestVoteResponse{}, nil)
				} else {
					ask.Respond(&raft.RequestPreVoteResponse{Granted: true}, nil)
				}
			}
		}
	}()
	asks := func(name string, last uint64) *raft.RequestVoteRequest {
		defer begin(name, ":"+port, net.JoinHostPort("127.0.0.1", port), last).Close()
		for ask := range asked {
			if string(ask.ID) == name {
				ask.Term = 1000 // both in one
				return ask
			}
		}
		return nil
	}
	a, b := asks("a", 3), asks("b", 2)
	at := address(t)
	voter := begin("voter", at, at, 3)
	defer func() { voter.Close() }()
	votes := func(ask *raft.RequestVoteRequest) bool {
		var said raft.RequestVoteResponse
		must(t, leader.RequestVote("", raft.ServerAddress(at), ask, &said))
		return said.Granted
	}
	for start := time.Now(); !votes(a); time.Sleep(50 * time.Millisecond) { // not while it hears the old leader
		if time.Since(start) > 10*time.Second {
			t.Fatal("no vote for a")
		}
	}
	if votes(b) {
		t.Error("it votes for b too, in the same term, although b lacks an entry")
	}

	// It gets an entry that a lacks, and ends while it writes a vote for another. It
	// must not take that for one for a, as its last vote was, and skip a's log.
	var said raft.AppendEntriesResponse
	must(t, leader.AppendEntries("", raft.ServerAddress(at), &raft.AppendEntriesRequest{RPCHeader: head, Term: 1001,
		PrevLogEntry: 3, PrevLogTerm: 1, Entries: []*raft.Log{{Index: 4, Term: 1001, Type: raft.LogNoop}}}, &said))
	if !said.Success {
		t.Fatalf("no new entry: %+v", said)
	}
	c := voter.cfg
	dir := filepath.Dir(c.Queue.Dir())
	must(t, voter.Close())
	c.Queue = take(t, dir)
	_, logs, _, err := c.files()
	must(t, err)
	must(t, logs.SetUint64([]byte("CurrentTerm"), 1002))
	must(t, logs.SetUint64([]byte("LastVoteTerm"), 1002)) // and here raft writes for whom
	must(t, errors.Join(logs.Close(), c.Queue.Close()))
	c.Queue = take(t, dir)
	voter, err = Start(c)
	must(t, err)
	leader.CloseStreams()
	a.Term = 1002
	if votes(a) {
		t.Error("it votes for a, which lacks an entry, after a crash in another vote")
	}
	if b.Term, b.LastLogIndex, b.LastLogTerm = 1002, 4, 1001; !votes(b) {
		t.Error("it doesn't vote for b, which has everything")
	}
}

// Even after preparation, nothing is served from the second file until
// compared with the log's copy. It may be short, stale or damaged.
func TestPreparedRun(t *testing.T) {
	t.Parallel()
	q := take(t, t.TempDir())
	defer q.Close()
	must(t, q.MakeDir())
	const size = 4096
	pages := bytes.Repeat([]byte("0123456789abcdef"), chunk/16+size/16)
	must(t, os.WriteFile(q.Copy("1"), pages, 0600))
	at := base{copyState: copyState{Copy: "1", PageSize: size}}
	for i := 0; i < len(pages); i += size {
		at.sums = append(at.sums, pageSum(pages[i:i+size]))
	}
	p := &pageFile{queue: q}
	must(t, p.open(at))
	defer p.close()
	for _, length := range []int{0, 17, len(pages), len(pages) * 2} {
		path, err := q.NewRun()
		must(t, err)
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0)
		must(t, err)
		_, err = f.Write(pages)
		must(t, err)
		_, err = f.WriteAt([]byte("changed"), size+3)
		must(t, err)
		must(t, f.Truncate(int64(length)))
		w := &prepared{f: f, stop: func() {}, done: make(chan struct{})}
		if length >= len(pages) {
			must(t, w.check(t.Context(), size, nil))
			if length > len(pages) {
				// Even a page that matched at the last sync can have changed.
				_, err = f.WriteAt([]byte("later damage"), 0)
				must(t, err)
				must(t, os.Chtimes(path, time.Time{}, time.Unix(1, 0)))
			}
		}
		close(w.done)
		p.prep = w
		file, _, err := p.run(func() {})
		must(t, err)
		got, err := os.ReadFile(file)
		must(t, err)
		if file != path || !bytes.Equal(got, pages) {
			t.Fatalf("prepared file of length %d served wrong bytes", length)
		}
	}
	f, err := os.OpenFile(q.Copy("1"), os.O_WRONLY, 0)
	must(t, err)
	_, err = f.WriteAt([]byte("different"), 0)
	must(t, errors.Join(err, f.Close()))
	cache, err := os.CreateTemp(q.Dir(), "stale")
	must(t, err)
	defer cache.Close()
	if err := p.repair(&prepared{f: cache}, func() {}); !errors.Is(err, store.ErrCorrupt) {
		t.Fatalf("ignored damage to the authoritative copy: %v", err)
	}
}
