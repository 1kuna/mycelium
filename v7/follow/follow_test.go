//go:build !windows

package follow

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	cachefiles "mycelium/v7/files"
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

// emptyDisk stands for the disk that guests start from.
func emptyDisk(t *testing.T, dir string) {
	t.Helper()
	write(t, filepath.Join(dir, blank), "")
	if err := os.Truncate(filepath.Join(dir, blank), diskSize); err != nil {
		t.Fatal(err)
	}
}

func serve(t *testing.T, l Lend) *Donor {
	t.Helper()
	return serveFor(t.Context(), l, unsaid)
}

func serveFor(ctx context.Context, l Lend, loanDuration time.Duration) *Donor {
	told := make(chan contract.Body, 1)
	l.Report = func(_ context.Context, b contract.Body) error {
		select {
		case told <- b:
		default:
		}
		return nil
	}
	startLending(ctx, l, loanDuration)
	b := <-told
	b.URL = "127.0.0.1:" + strconv.Itoa(b.Port)
	return Open(b)
}

func TestPrivateGuestSkipsPredictionAndLearning(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("private guest contacted lender at %s", r.URL.Path)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	d := &Donor{Body: contract.Body{URL: strings.TrimPrefix(server.URL, "https://")}, http: server.Client()}
	p := Plan{Dir: t.TempDir(), Cache: t.TempDir()}
	emptyDisk(t, p.Dir)
	p.prediction(contract.ProcessSpec{PrivateData: true, Command: []string{"sh", "-c", "echo secret"},
		Dirs: contract.AttemptDirs{Root: t.TempDir()}}, false)
	if err := fetch(t.Context(), d, p); err != nil {
		t.Error(err)
	}
	k := keeper{p: p, use: filepath.Join(p.Dir, "use")}
	k.ended(newShelf(t.Context(), d, p), d, said{End: &body.Ending{}, Opened: []string{"/usr/bin/sh"}})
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
	if used, err := inUse(p.Cache); err != nil || len(used) != 5 {
		t.Errorf("cleaning leaves %d files alone, not the 5 a running job has opened: %v", len(used), err)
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
	emptyDisk(t, p.Dir)
	if err := fetchAll(t.Context(), d, p); err != nil {
		t.Fatal(err)
	}
	if es, _ := os.ReadDir(p.Cache); hung.Load() < 2 || len(es) != 1 {
		t.Errorf("%d long answers, %d files", hung.Load(), len(es))
	}
}

// A guest that says nothing more is given up. One that speaks now and then isn't, nor is
// one that nobody listens to, as this machine is busy with what it said last.
func TestAGuestThatHangsIsNoticed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, w := io.Pipe()
		defer w.Close()
		over, lost := make(chan struct{}), make(chan struct{})
		defer close(over)
		l := &listener{Reader: r}
		go l.watch(over, func() { close(lost); r.Close() })
		go func() {
			for range 10 {
				time.Sleep(silence / 6)
				_, _ = w.Write([]byte("x"))
			}
		}()
		b := make([]byte, 1)
		for i := range 10 {
			if _, err := l.Read(b); err != nil {
				t.Fatalf("given up after %d words", i)
			}
		}
		time.Sleep(2 * silence)
		select {
		case <-lost:
			t.Fatal("given up while nobody listened")
		default:
		}
		if _, err := l.Read(b); err == nil {
			t.Fatal("it said nothing, and that was read")
		}
		<-lost
	})
}

// Project wheels are kept from jobs, but one that borrowed an environment made
// of them sees that one, on the same way as on the machine itself.
func TestABorrowedProjectEnvironmentIsSeen(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	all := env.ProjectWheelCache(root+"/tree") + "/envs-v2"
	write(t, all+"/mine/venv/bin/python", "python")
	write(t, all+"/theirs/venv/bin/python", "python")
	d := serve(t, Lend{State: root + "/state", Open: []string{root + "/tree"}, Tree: root + "/tree"})
	for _, roots := range [][]string{nil, {all + "/mine"}} {
		s := newShelf(t.Context(), d, Plan{Cache: t.TempDir(), Roots: roots})
		at := root + "/tree"
		for _, name := range strings.Split(strings.TrimPrefix(all+"/mine/venv/bin/python", at+"/"), "/") {
			l, err := s.list(at)
			if err != nil {
				t.Fatal(err)
			}
			if there := l.Ents[name] != nil; there != (roots != nil) || l.Ents["theirs"] != nil || slices.Contains(l.Closed, "theirs") {
				t.Fatalf("borrowed %v: %s has %v, closed %v, error %d", roots, at, l.Ents, l.Closed, l.Err)
			} else if !there {
				break
			}
			at += "/" + name
		}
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
	l = body.Listing{}
	if err := d.call(ctx, routeList, root+"/private", &l); err != nil || l.Ents["key"] == nil || !l.Ents["key"].Kept || l.Still {
		t.Errorf("nobody is told that something is kept back: %+v, %v", l, err)
	}
	l = body.Listing{}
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
	if got["PATH"] != "/usr/bin" || got["HOME"] != "/home/me" || got["MINE"] != "1" || got["LANG"] != "C.UTF-8" {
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
	p := Plan{Folders: []folder{{Path: work, Seen: work, Own: true}}, About: about{UID: 1000, GID: 1000}}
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
	mu       sync.Mutex
	held     map[string]int
	gone     bool // cleaned away
	released chan string
}

func (l *lent) uses() int { l.mu.Lock(); defer l.mu.Unlock(); return l.held["env"] }

func (l *lent) Prepare(context.Context, contract.EnvRequest) (contract.Activation, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.held["env"]++
	return contract.Activation{Key: "env", HeldKeys: []string{"env"}}, nil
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
		if l.released != nil {
			l.released <- k
		}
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
	root := filepath.Clean(t.TempDir())
	write(t, root+"/a", "a")
	envs := &lent{held: map[string]int{}}
	loans := []Loan{{"one", "env"}}
	d := serve(t, Lend{State: t.TempDir(), Open: []string{root}, Envs: envs}).of(loans)
	var l body.Listing
	if err := d.call(t.Context(), routeList, root, &l); err != nil || l.Ents["a"] == nil || envs.uses() != 1 {
		t.Fatalf("%v, %v, %d uses", err, l.Ents, envs.uses())
	}
	giveBack(d.of(nil), loans)
	envs.mu.Lock()
	envs.gone = true
	envs.mu.Unlock()
	lostLoan := make(chan error, 1)
	go d.keep(t.Context(), func(err error) { lostLoan <- err })
	select {
	case err := <-lostLoan:
		var known *contract.CauseError
		if !errors.As(err, &known) || known.Cause.Code != "donor_lost" {
			t.Fatalf("failed renewal should end the running borrower: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("running borrower did not learn that its loan was gone")
	}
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

// The borrower stays alive while the donor restarts and cannot discover its
// new route until the donor's report reaches the queue.
func TestLiveBorrowerRenewsAfterSlowDonorStartup(t *testing.T) {
	const lifetime = time.Second
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tree, state := filepath.Join(root, "environments"), filepath.Join(root, "donor")
	recipe := func(name string) contract.EnvironmentRecipe {
		return contract.EnvironmentRecipe{Binary: name, Files: map[string][]byte{"extension/" + name: []byte(name)}}
	}
	prepare := func(d *Donor, name string) prepared {
		t.Helper()
		var p prepared
		err := d.call(ctx, routePrepare, prepareAsk{Recipe: recipe(name)}, &p)
		if err != nil || p.Err != "" || p.Loan == "" {
			t.Fatalf("prepare %s: %v, %q", name, err, p.Err)
		}
		return p
	}
	open := []string{tree}
	before := env.New(tree, nil, nil).(*env.Cache)
	oldCtx, stop := context.WithCancel(ctx)
	defer stop()
	oldBody := make(chan contract.Body, 1)
	old := startLending(oldCtx, Lend{State: state, Open: open, Envs: before,
		Report: func(_ context.Context, b contract.Body) error {
			select {
			case oldBody <- b:
			default:
			}
			return nil
		}}, unsaid)
	donorAt := func(b contract.Body) *Donor {
		b.URL = "127.0.0.1:" + strconv.Itoa(b.Port)
		return Open(b)
	}
	var first *Donor
	select {
	case b := <-oldBody:
		first = donorAt(b)
	case err := <-old:
		t.Fatalf("first donor failed: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	only, shared := prepare(first, "borrowed"), prepare(first, "shared")
	loans := []Loan{{only.Loan, only.Key}, {shared.Loan, shared.Key}}
	stop()
	if err := <-old; err != nil {
		t.Fatal(err)
	}

	sweep := cachefiles.NewSweeper(0)
	after := env.New(tree, sweep, nil).(*env.Cache)
	local, err := after.Prepare(ctx, contract.EnvRequest{Recipe: recipe("shared")})
	if err != nil || local.Key != shared.Key {
		t.Fatalf("prepare local reader: %q, %v", local.Key, err)
	}
	idle, err := after.Prepare(ctx, contract.EnvRequest{Recipe: recipe("idle")})
	if err != nil {
		t.Fatal(err)
	}
	after.Release(idle.HeldKeys...)

	reporting, announced := make(chan struct{}), make(chan contract.Body, 1)
	allowReport := make(chan struct{})
	var once sync.Once
	done := startLending(ctx, Lend{State: state, Open: open, Envs: after,
		Report: func(ctx context.Context, b contract.Body) error {
			once.Do(func() { close(reporting) })
			select {
			case <-allowReport:
				select {
				case announced <- b:
				default:
				}
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}}, lifetime)
	defer func() { cancel(); <-done }()
	select {
	case <-reporting:
	case <-ctx.Done():
		t.Fatal("server startup waited on its blocked announcement")
	}
	time.Sleep(2 * lifetime)
	trim := func() {
		t.Helper()
		if err := sweep.Trim(ctx, tree, true); err != nil {
			t.Fatal(err)
		}
	}
	read := func(dir, name string) {
		t.Helper()
		if b, err := os.ReadFile(filepath.Join(dir, "bin", name)); err != nil || string(b) != name {
			t.Fatalf("lost %s: %q, %v", name, b, err)
		}
	}
	trim()
	read(only.Dir, "borrowed")
	close(allowReport)
	borrower := donorAt(<-announced).of(loans)
	if err := borrower.renew(ctx, loans); err != nil {
		t.Fatal(err)
	}
	for {
		trim()
		if _, err := os.Stat(idle.Dir); errors.Is(err, os.ErrNotExist) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("startup protection did not clear")
		case <-time.After(25 * time.Millisecond):
		}
	}
	for _, p := range []prepared{only, shared} {
		var listing body.Listing
		if err := borrower.call(ctx, routeList, filepath.Join(p.Dir, "bin"), &listing); err != nil || len(listing.Ents) != 1 {
			t.Fatalf("borrower cannot read renewed environment: %+v, %v", listing.Ents, err)
		}
	}
	giveBack(borrower.of(nil), loans)
	trim()
	read(shared.Dir, "shared")
	if _, err := os.Stat(only.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("returned environment was not reclaimable: %v", err)
	}
	after.Release(local.HeldKeys...)
	trim()
	if _, err := os.Stat(shared.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("environment survived its last reader: %v", err)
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

// Runner.Start renews a job's loans once and then fetches its environment. A
// fetch that takes longer than a loan lasts must still arrive.
func TestALongFetchKeepsItsLoan(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	junk := make([]byte, body.Chunk)
	_, _ = rand.Read(junk)
	write(t, root+"/envs/a/big", string(junk))
	envs := &lent{held: map[string]int{}}
	d := serveFor(t.Context(), Lend{State: root + "/state", Open: []string{root + "/envs"}, Envs: envs}, 5*time.Second)
	way, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer way.Close()
	real := d.Body.URL
	go func() { // a slow network: it takes about 10 s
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
				defer c.Close()
				for {
					if _, err := io.CopyN(c, on, 40<<10); err != nil {
						return
					}
					time.Sleep(100 * time.Millisecond)
				}
			}()
		}
	}()
	d.Body.URL = way.Addr().String()
	p := Plan{Dir: t.TempDir(), Cache: t.TempDir(), Known: t.TempDir() + "/known", Roots: []string{root + "/envs/a"}, Loans: []Loan{{"job", "env"}}}
	write(t, programPath(p.Dir, ""), "")
	emptyDisk(t, p.Dir)
	began := time.Now()
	if err := d.renew(t.Context(), p.Loans); err != nil {
		t.Fatal(err)
	}
	if err := fetchAll(t.Context(), d.of(p.Loans), p); err != nil {
		es, _ := os.ReadDir(p.Cache)
		t.Fatalf("after %v: %v; %d files arrived", time.Since(began).Round(time.Second), err, len(es))
	}
	t.Logf("took %v", time.Since(began))
}

// A Mac that loses power can keep a file's name without all of its contents.
func TestAShortFileOnTheShelfIsNotUsed(t *testing.T) {
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	write(t, root+"/a", "all of it")
	d := serve(t, Lend{State: t.TempDir(), Open: []string{root}})
	sig, cache := body.Lstat(root+"/a").Sig(), t.TempDir()
	n, err := newShelf(t.Context(), d, Plan{Cache: cache}).place(root+"/a", sig)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(filepath.Join(cache, n), 3); err != nil {
		_ = os.Chmod(filepath.Join(cache, n), 0o600)
		if err := os.Truncate(filepath.Join(cache, n), 3); err != nil {
			t.Fatal(err)
		}
	}
	n, err = newShelf(t.Context(), d, Plan{Cache: cache}).place(root+"/a", sig) // the next job
	if err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(cache, n)); err != nil || string(b) != "all of it" {
		t.Errorf("a job is given %q for %q: %v", b, "all of it", err)
	}
}

// What the donor or this machine can't look at is not told as absent.
func TestAFailedLookIsNoAnswer(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root may look at everything")
	}
	root := filepath.Clean(t.TempDir())
	dir := filepath.Join(root, "in")
	write(t, filepath.Join(dir, "data"), "x")
	if err := os.Chmod(dir, 0o444); err != nil { // names can be read, the files not looked at
		t.Fatal(err)
	}
	defer os.Chmod(dir, 0o755)
	d := serve(t, Lend{State: t.TempDir(), Open: []string{root}})
	for _, tc := range []struct {
		name  string
		donor *Donor
		plan  Plan
	}{
		{name: "donor", donor: d, plan: Plan{Cache: t.TempDir()}},
		{name: "local", plan: Plan{Folders: []folder{{Path: dir, Seen: dir}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l, err := newShelf(t.Context(), tc.donor, tc.plan).list(dir)
			if err != nil || l.Err != 0 || l.Fault != "" || l.Ents["data"] != nil || !slices.Contains(l.Closed, "data") {
				t.Fatalf("expected the listing to report data as closed: %+v, %v", l, err)
			}
		})
	}
}

// A donor out of file handles has no answer; the job is told an error instead.
func TestADonorOutOfHandlesIsNoAnswer(t *testing.T) {
	root := filepath.Clean(t.TempDir())
	write(t, root+"/data", "x")
	d := &donor{Lend: Lend{Open: []string{root}}}
	var was syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &was); err != nil {
		t.Fatal(err)
	}
	low := was
	low.Cur = 3
	if err := syscall.Setrlimit(syscall.RLIMIT_NOFILE, &low); err != nil {
		t.Fatal(err)
	}
	l := d.listing(root)
	_ = syscall.Setrlimit(syscall.RLIMIT_NOFILE, &was)
	if l.Err != 0 || l.Broken() == "" {
		t.Errorf("the job's program is told %+v as if it were the folder's own", l)
	}
}

// Cleaning that can't read what a job has open must not take it away.
func TestCleaningWithoutTheListRemovesNothing(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads everything")
	}
	cache := filepath.Join(t.TempDir(), "follow")
	write(t, cache+"/used", "x")
	uses, err := opens(cache)
	if err != nil {
		t.Fatal(err)
	}
	defer uses.Close()
	_, _ = uses.WriteString("used\n")
	if es := Shelf(cache).Entries(); len(es) != 0 {
		t.Fatalf("%+v", es)
	}
	if err := os.Chmod(uses.Name(), 0); err != nil {
		t.Fatal(err)
	}
	if es := Shelf(cache).Entries(); len(es) != 0 {
		t.Errorf("a file that a running job has open may be removed: %+v", es)
	}
}

// A program that was put away has its donor's files open, so another donor's
// guests can't wake it, and the queue has to know that before it sends it there.
func TestAPutAwayJobStaysWithItsDonor(t *testing.T) {
	at := func(donor string) contract.ExecutionLane {
		l := &Lane{donor: &Donor{Body: contract.Body{Machine: donor}}, can: []string{"aes"}}
		return contract.ExecutionLane{Sandbox: []string{contract.SandboxMoves}, Features: l.features()}
	}
	needs := at("a").Features
	if why := at("a").CantWake(needs); why != "" {
		t.Error("with the same donor:", why)
	}
	if at("b").CantWake(needs) == "" {
		t.Error("another donor's guest was offered it")
	}
}

// An installed Mac worker names a job's temp folder by a link below /tmp, which
// the job's guest doesn't have.
func TestAGuestJobHasItsTempFolder(t *testing.T) {
	d := contract.AttemptDirs{Tmp: filepath.Join(t.TempDir(), "tmp")}
	if err := os.Mkdir(d.Tmp, 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(t.TempDir(), "short")
	if err := os.Symlink(filepath.Dir(d.Tmp), link); err != nil {
		t.Fatal(err)
	}
	for tmp, want := range map[string]string{link + "/tmp": d.Tmp, d.Tmp: d.Tmp, "/var/tmp": "/var/tmp"} {
		got := translate(map[string]string{"TMPDIR": tmp, "TMP": tmp, "TEMP": tmp}, nil, d)
		for _, k := range []string{"TMPDIR", "TMP", "TEMP"} {
			if got[k] != want {
				t.Errorf("%s %s is %s in the guest, not %s", k, tmp, got[k], want)
			}
		}
	}
}

func TestLaneRenewsEachLoanWithItsDonor(t *testing.T) {
	first := &lent{held: map[string]int{}, released: make(chan string, 2)}
	second := &lent{held: map[string]int{}, released: make(chan string, 2)}
	a := serve(t, Lend{Machine: "first", State: t.TempDir(), Envs: first})
	b := serve(t, Lend{Machine: "second", State: t.TempDir(), Envs: second})
	l := &Lane{Arch: "arm64", donor: a}
	e := Environments{Lanes: Lanes{l}}
	req := contract.EnvRequest{Lent: true, Target: contract.ExecutionTarget{OS: "linux", Arch: l.Arch, Platform: "cpu"}}
	old, err := e.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	l.donor = b
	next, err := e.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	l.renew(t.Context())
	if a, b := first.uses(), second.uses(); a != 1 || b != 1 {
		t.Fatalf("renewed holds are %d and %d, want one on each donor", a, b)
	}
	if slices.Equal(old.HeldKeys, next.HeldKeys) {
		t.Fatal("both prepares returned the same release key")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	// Finish the newer attempt first. Each release still goes to its donor.
	for _, tc := range []struct {
		act   contract.Activation
		donor *lent
	}{{next, second}, {old, first}} {
		e.Release(tc.act.HeldKeys...)
		select {
		case key := <-tc.donor.released:
			if key != tc.act.Key {
				t.Errorf("released recipe %q, want %q", key, tc.act.Key)
			}
		case <-ctx.Done():
			t.Fatal("the preparing donor did not receive the release")
		}
	}
}

func TestLaneUsesNewAddressForExistingLoan(t *testing.T) {
	envs := &lent{held: map[string]int{}, released: make(chan string, 1)}
	current := serve(t, Lend{Machine: "donor", State: t.TempDir(), Envs: envs})
	old := current.Body
	old.URL, old.Port = "127.0.0.1:0", 0
	target := contract.ExecutionTarget{OS: "linux", Arch: "arm64", Platform: "cpu"}
	l := &Lane{Arch: target.Arch, donor: current, held: map[string]held{
		"loan": {Donor: old, Loan: Loan{Name: "loan", Key: "env"}},
	}}
	// Stop at input staging. An address-only change must get past the loan
	// check without requiring a guest or kernel for this test.
	r := Runner{Lanes: Lanes{l}}
	missing := filepath.Join(t.TempDir(), "missing")
	_, err := r.Start(t.Context(), contract.ProcessSpec{
		Target: target, Save: t.TempDir(), EnvironmentLoan: "loan", InputPaths: []string{missing}, Env: map[string]string{},
	})
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("start after the donor moved: %v, want missing input", err)
	}
	l.renew(t.Context())
	if got := envs.uses(); got != 1 {
		t.Errorf("renewed holds at the current address = %d, want 1", got)
	}
	e := Environments{Lanes: Lanes{l}}
	e.Release("loan")
	select {
	case key := <-envs.released:
		if key != "env" {
			t.Errorf("released recipe %q, want env", key)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the donor did not receive the release at its current address")
	}
}

type endedGuestProcess struct {
	contract.Process
	done <-chan contract.Exit
}

func (p endedGuestProcess) Done() <-chan contract.Exit { return p.done }

func TestInvalidGuestReceiptDoesNotConfirmExit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "use")
	write(t, path, `{"Over":true,"Away":true,"RAM":"invalid"}`)
	done := make(chan contract.Exit, 1)
	done <- contract.Exit{}
	close(done)

	got := <-follow(endedGuestProcess{done: done}, path).Done()
	if got.Cause == nil || got.Cause.Code != "guest_failed" || got.PutAway {
		t.Fatalf("invalid guest receipt confirmed exit: %+v", got)
	}
}
