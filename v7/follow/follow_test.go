//go:build !windows

package follow

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"maps"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
)

func write(t *testing.T, p, s string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(s), 0o600); err != nil {
		t.Fatal(err)
	}
}

func serve(t *testing.T, l Lend) *Donor {
	t.Helper()
	told := make(chan contract.Body, 1)
	l.Report = func(_ context.Context, b contract.Body) error {
		select {
		case told <- b:
		default:
		}
		return nil
	}
	go func() { _ = Serve(t.Context(), l) }()
	b := <-told
	b.URL = "127.0.0.1:" + strconv.Itoa(b.Port)
	return Open(b)
}

// Before a job starts, all of its environment is here and so is what its kind
// opened elsewhere, however much of that has gone or changed since.
func TestEverythingIsHereFirst(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	large := strings.Repeat("large", body.Chunk/4) // more than one chunk
	for p, s := range map[string]string{"/envs/a/lib/big": large, "/envs/a/lib/empty": "", "/envs/py/bin/python": "python", "/envs/py/lib/std": "std", "/envs/b/other": "other", "/envs/tool": "tool", "/envs/gone": "gone"} {
		write(t, root+p, s)
	}
	if err := os.Mkdir(root+"/envs/a/bin", 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(root+"/envs/py/bin/python", root+"/envs/a/bin/python"); err != nil {
		t.Fatal(err)
	}
	d := serve(t, Lend{State: root + "/state", Open: []string{root + "/envs"}})
	p := Plan{Kind: "k", Roots: []string{root + "/envs/a"}, Cache: t.TempDir(), Known: t.TempDir() + "/known"}
	if err := d.call(t.Context(), routeUsed, usedAsk{p.Kind, used{Files: []string{root + "/envs/tool", root + "/envs/gone"}, Dirs: []string{root + "/envs/absent"}}}, nil); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(root + "/envs/gone"); err != nil {
		t.Fatal(err)
	}
	if err := foresee(t.Context(), d, p); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // the donor can't be asked any more
	s := newShelf(ctx, d, p)
	if s.uses, err = opens(p.Cache); err != nil {
		t.Fatal(err)
	}
	defer s.uses.Close()
	if err := s.remember(p.Known); err != nil {
		t.Fatal(err)
	}
	for f, want := range map[string]string{"/envs/a/lib/big": large, "/envs/a/lib/empty": "", "/envs/py/bin/python": "python", "/envs/py/lib/std": "std", "/envs/tool": "tool"} {
		l, err := s.list(filepath.Dir(root + f))
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		n, err := s.place(root+f, l.Ents[filepath.Base(f)].Sig())
		got, _ := os.ReadFile(filepath.Join(s.dir, n))
		if err != nil || string(got) != want {
			t.Errorf("%s: %d of %d bytes, %v", f, len(got), len(want), err)
		}
	}
	if n := len(inUse(p.Cache)); n != 5 {
		t.Errorf("cleaning leaves %d files alone, not the 5 a running job has opened", n)
	}
	if es, _ := os.ReadDir(p.Cache); len(es) != 5 {
		t.Errorf("%d files came, not just the 5 it needs", len(es))
	}
	// What was removed or replaced while the files were on their way holds up nothing else.
	write(t, root+"/envs/b/last", "last")
	s = newShelf(t.Context(), d, Plan{Cache: t.TempDir()})
	last := body.Lstat(root + "/envs/b/last").Sig()
	if err := s.stream([]wanted{{path: root + "/envs/b/none"}, {path: root + "/envs/b/other", sig: "older"}, {path: root + "/envs/b/last", sig: last}}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(s.dir, s.name(root+"/envs/b/last", last))); err != nil {
		t.Error(err)
	}
}

// A donor's files go only to who has its key, and only the ones it lends.
// A connection that goes silent in the middle of a file is given up, and the
// rest comes over another.
func TestASilentConnectionIsGivenUp(t *testing.T) {
	quiet = 300 * time.Millisecond
	defer func() { quiet = 20 * time.Second }()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	junk := make([]byte, 3*body.Chunk)
	_, _ = rand.Read(junk)
	write(t, root+"/envs/a/big", string(junk))
	d := serve(t, Lend{State: root + "/state", Open: []string{root + "/envs"}})
	way, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer way.Close()
	real := d.Body.URL
	var hung atomic.Int32
	go func() {
		for {
			c, err := way.Accept()
			if err != nil {
				return
			}
			on, err := net.Dial("tcp", real)
			if err != nil {
				return
			}
			go func() { _, _ = io.Copy(on, c); on.Close() }()
			go func() {
				if n, _ := io.CopyN(c, on, body.Chunk); n == body.Chunk && hung.Add(1) == 1 {
					return // and says nothing more
				}
				_, _ = io.Copy(c, on)
				c.Close()
			}()
		}
	}()
	d.Body.URL = way.Addr().String()
	p := Plan{Dir: t.TempDir(), Cache: t.TempDir(), Known: t.TempDir() + "/known", Roots: []string{root + "/envs/a"}}
	write(t, programPath(p.Dir, ""), "")
	write(t, filepath.Join(p.Dir, blank), "")
	if err := fetchAll(t.Context(), d, p); err != nil {
		t.Fatal(err)
	}
	if es, _ := os.ReadDir(p.Cache); hung.Load() < 2 || len(es) != 1 {
		t.Errorf("%d long answers, %d files", hung.Load(), len(es))
	}
}

func TestDonorLendsOnlyWhatIsOpen(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	write(t, root+"/open/tool", "tool")
	write(t, root+"/open/bin/docker", "talks to a service there")
	write(t, root+"/open/hidden/token", "secret")
	write(t, root+"/private/key", "secret")
	for from, to := range map[string]string{"/open/out": "/private", "/open/in": "/open/hidden"} {
		if err := os.Symlink(root+to, root+from); err != nil {
			t.Fatal(err)
		}
	}
	d := serve(t, Lend{Machine: "donor", State: root + "/state", Open: []string{root + "/open"}, Hidden: []string{root + "/open/hidden"}})
	ctx, b := t.Context(), d.Body
	fetch := func(p string) (r body.Blob) {
		if err := d.call(ctx, routeFetch, FetchAsk{root + p, 0}, &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	if r := fetch("/open/tool"); string(r.Data) != "tool" {
		t.Fatalf("an open file was not lent: %q", r.Err)
	}
	for _, p := range []string{"/open/hidden/token", "/private/key", "/open/out/key", "/open/in/token", "/open/../private/key", "/state/donor.json"} {
		if r := fetch(p); len(r.Data) != 0 || r.Err == "" {
			t.Errorf("%s was lent", p)
		}
	}
	var l body.Listing
	if err := d.call(ctx, routeList, root+"/open", &l); err != nil || l.Ents["tool"] == nil || l.Ents["hidden"] != nil {
		t.Errorf("listing: %v, %v", l.Ents, err)
	}
	if m := (&body.Meta{Mode: 0o100600}); (&donor{}).readable("/etc/closed", m) {
		t.Error("a system file its owner closed was lent")
	}
	if err := d.call(ctx, routeList, root, &l); err != nil || !slices.Contains(l.Closed, "private") {
		t.Errorf("nobody is told that something is kept back: %+v, %v", l, err)
	}
	if err := d.call(ctx, routeList, root+"/open/bin", &l); err != nil || !slices.Contains(l.Closed, "docker") {
		t.Errorf("docker looks usable: %+v, %v", l, err)
	}
	b.Key = strings.Repeat("0", len(b.Key))
	if err := Open(b).call(ctx, routeList, root+"/open", &l); err == nil {
		t.Error("answered someone without its key")
	}
}

// The donor's part of a job's environment replaces this machine's; what the
// job or its environment set stays.
func TestTranslate(t *testing.T) {
	t.Setenv("PATH", "/mac/bin")
	t.Setenv("HOME", "/Users/me")
	base := map[string]string{"PATH": "/usr/bin", "HOME": "/home/me", "LANG": "C.UTF-8"}
	d := contract.AttemptDirs{Tmp: "/a/tmp"}
	got := translate(map[string]string{"PATH": "/mac/bin", "HOME": "/Users/me", "MINE": "1"}, base, d)
	if got["PATH"] != "/usr/bin" || got["HOME"] != "/a/tmp" || got["MINE"] != "1" || got["LANG"] != "C.UTF-8" {
		t.Errorf("%v", got)
	}
	if got := translate(map[string]string{"PATH": "/env/bin:/usr/bin"}, base, d); got["PATH"] != "/env/bin:/usr/bin" {
		t.Errorf("the environment's own path was lost: %s", got["PATH"])
	}
}

// The job's folders appear among the donor's, owned by the job's user.
func TestOwnFoldersAreSeen(t *testing.T) {
	work := filepath.Clean(t.TempDir()) // the temporary folder may be given with a doubled slash
	write(t, work+"/sub/in.txt", "x")
	p := Plan{Folders: []folder{{Path: work, Own: true}}, About: about{UID: 1000, GID: 1000}}
	l := &body.Listing{Err: 2}
	p.lead(filepath.Dir(work), l)
	if m := l.Ents[filepath.Base(work)]; l.Err != 0 || m == nil || !m.Dir() || m.UID != 1000 {
		t.Fatalf("%+v", l)
	}
	root := &body.Listing{Ents: map[string]*body.Meta{"usr": {Mode: 0o40755}}}
	p.lead("/", root)
	if len(root.Ents) != 2 {
		t.Errorf("%v", root.Ents)
	}
	s := newShelf(t.Context(), nil, p)
	in, err := s.list(work + "/sub")
	if err != nil || in.Ents["in.txt"] == nil || in.Ents["in.txt"].UID != 1000 {
		t.Fatalf("%v, %v", in, err)
	}
	var name string
	if err := (&files{s: s}).Place([2]string{work + "/sub/in.txt", ""}, &name); err != nil || name != "0/sub/in.txt" {
		t.Errorf("%q, %v", name, err)
	}
}

// An input that is one file brings none of its neighbours.
func TestAJobSeesOnlyItsInputs(t *testing.T) {
	d := filepath.Clean(t.TempDir())
	for _, f := range []string{"/a", "/b", "/other", "/tree/deep/in", "/tree/aside"} {
		write(t, d+f, f)
	}
	var p Plan
	for _, in := range []string{"/a", "/b", "/tree/deep"} {
		p.show(d + in)
	}
	s := newShelf(t.Context(), nil, p)
	for dir, want := range map[string]string{"": "a b tree", "/tree": "deep", "/tree/deep": "in"} {
		l, err := s.list(d + dir)
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(slices.Sorted(maps.Keys(l.Ents)), " "); got != want {
			t.Errorf("%s has %q, want %q", dir, got, want)
		}
	}
}

type lent struct {
	contract.Environments
	mu   sync.Mutex
	held map[string]int
	gone bool // cleaned away
}

func (l *lent) uses() int { l.mu.Lock(); defer l.mu.Unlock(); return l.held["env"] }

func (l *lent) Prepare(context.Context, contract.EnvRequest) (contract.Activation, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.held["env"]++
	return contract.Activation{Key: "env"}, nil
}

func (l *lent) Hold(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if !l.gone {
		l.held[key]++
	}
	return !l.gone
}

func (l *lent) Release(keys ...string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, k := range keys {
		l.held[k]--
	}
}

// What was lent before the donor restarted, and what was given back already,
// ends nobody else's use of the same environment.
func TestALoanEndsOnce(t *testing.T) {
	was, is := &lent{held: map[string]int{}}, &lent{held: map[string]int{}}
	before, after := serve(t, Lend{State: t.TempDir(), Envs: was}), serve(t, Lend{State: t.TempDir(), Envs: is})
	var old, a, b prepared
	for _, c := range []struct {
		d *Donor
		p *prepared
	}{{before, &old}, {after, &a}, {after, &b}} {
		if err := c.d.call(t.Context(), routePrepare, prepareAsk{}, c.p); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{old.Loan, a.Loan, a.Loan} {
		if err := after.call(t.Context(), routeRelease, []string{name}, nil); err != nil {
			t.Fatal(err)
		}
	}
	if n := is.uses(); n != 1 {
		t.Errorf("%d jobs hold it, want 1", n)
	}
	// The other one's Mac says nothing any more, and then says it is still there.
	silent := &donor{Lend: Lend{Envs: is}, lends: map[string]lends{"gone": {"env", time.Now().Add(-2 * unsaid)}, "there": {"env", time.Now()}}}
	silent.returned(func(_ string, l lends) bool { return time.Since(l.at) > unsaid })
	if n := is.uses(); n != 0 || len(silent.lends) != 1 {
		t.Errorf("%d jobs hold it, %d loans", n, len(silent.lends))
	}
}

// A donor that restarted holds the environment again as soon as a job asks.
// Once it is cleaned away, no answer says that a file in it never was.
func TestARestartedDonorKeepsItsLoans(t *testing.T) {
	root := t.TempDir()
	write(t, root+"/a", "a")
	envs := &lent{held: map[string]int{}}
	loans := []Loan{{"one", "env"}}
	d := serve(t, Lend{State: t.TempDir(), Open: []string{root}, Envs: envs}).of(loans)
	var l body.Listing
	if err := d.call(t.Context(), routeList, root, &l); err != nil || l.Ents["a"] == nil || envs.uses() != 1 {
		t.Fatalf("%v, %v, %d uses", err, l.Ents, envs.uses())
	}
	giveBack(d.of(nil), loans)
	envs.gone = true
	s := newShelf(t.Context(), d, Plan{Cache: t.TempDir()})
	var lost error
	s.lost = func(err error) { lost = err }
	l2, err := s.list(root)
	if known := (*contract.CauseError)(nil); err == nil || !errors.As(lost, &known) || !strings.Contains(known.Cause.Reason, "cleaned it away") {
		t.Errorf("%+v, %v, %v", l2, err, lost)
	}
	if err := fetch(t.Context(), d, Plan{Kind: "k", Roots: []string{root}, Dir: t.TempDir(), Cache: t.TempDir(), Known: t.TempDir() + "/known"}); err == nil {
		t.Error("an environment that is gone was brought")
	}
}

// A donor that is gone for good ends the job as lost, never as an answer.
func TestLostDonorEndsTheJob(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	s := newShelf(ctx, Open(contract.Body{URL: "127.0.0.1:1"}), Plan{Cache: t.TempDir()})
	var lost error
	s.lost = func(err error) { lost = err }
	if _, err := s.list("/usr"); err == nil || lost == nil || !strings.Contains(lost.Error(), "donor_lost") {
		t.Errorf("%v, %v", err, lost)
	}
}
