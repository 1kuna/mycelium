package standby

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"mycelium/v7/contract"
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

func seed(t *testing.T, c Config) {
	t.Helper()
	db, err := c.Queue.Open(contract.SystemClock{}, nil)
	must(t, err)
	must(t, db.Close())
	must(t, Seed(c))
}

func (q *queue) lead(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	s, err := q.Lead(ctx)
	must(t, err)
	q.db, err = q.cfg.Queue.Open(contract.SystemClock{}, s)
	must(t, err)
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
	to := t.TempDir()
	must(t, os.Mkdir(filepath.Join(to, store.StandbyDir), 0o700))
	files, err := os.ReadDir(q.Dir())
	must(t, err)
	for _, f := range files {
		if f.Name() == "probe" { // comes and goes every second
			continue
		}
		data, err := os.ReadFile(filepath.Join(q.Dir(), f.Name()))
		must(t, err)
		must(t, os.WriteFile(filepath.Join(to, store.StandbyDir, f.Name()), data, 0o600))
	}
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
	must(t, End(t.Context(), c.Queue))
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
		must(t, old.Raft.AddVoter(raft.ServerID(m.cfg.ID), raft.ServerAddress(m.cfg.Listen), 0, 0).Error())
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

	// Sending the copies closed no descriptor of the database, which would
	// have let another program that reads it take the WAL away.
	if python, err := exec.LookPath("python3"); err == nil {
		out, err := exec.Command(python, "-c", "import sqlite3,sys; c=sqlite3.connect(sys.argv[1]); c.execute('SELECT count(*) FROM meta').fetchall(); c.close()", old.cfg.Queue.Data()).CombinedOutput()
		if _, gone := os.Stat(old.cfg.Queue.Data() + "-wal"); err != nil || gone != nil {
			t.Errorf("another reader: %v %s, the WAL: %v", err, out, gone)
		}
	}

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

// A leader that dies halfway through a large commit leaves nothing of it.
func TestHalfCommit(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "queue.db")
	f := &pageFile{path: path}
	must(t, f.open(true))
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

// A standby can ask for a new starting point while a whole copy arrives. The
// older point must not replace the copy's: the log no longer reaches back to it.
func TestAnOlderStartingPointNeverReplacesANewer(t *testing.T) {
	t.Parallel()
	b := &baseStore{dir: t.TempDir()}
	at := func(index uint64) raft.SnapshotSink {
		s, err := b.Create(raft.SnapshotVersionMax, index, 1, raft.Configuration{}, 1, nil)
		must(t, err)
		return s
	}
	own, copied := at(10), at(50)
	_, err := copied.Write([]byte("whole"))
	must(t, errors.Join(err, copied.Close()))
	if own.Close() == nil {
		t.Error("raft would drop the log up to an older point")
	}
	late := at(20)
	if _, err := late.Write([]byte("older")); err != nil || late.Close() == nil {
		t.Errorf("an older copy was taken: %v", err)
	}
	all, err := b.List()
	must(t, err)
	if file, err := os.ReadFile(b.file()); all[0].Index != 50 || string(file) != "whole" || err != nil {
		t.Errorf("a restart begins at %d with %q: %v", all[0].Index, file, err)
	}
	must(t, at(60).Close())
}
