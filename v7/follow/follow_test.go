//go:build !windows

package follow

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/body"
	"mycelium/v7/contract"
	"mycelium/v7/env"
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
	if err := s.remember(p.Known); err != nil {
		t.Fatal(err)
	}
	for f, want := range map[string]string{"/envs/a/lib/big": large, "/envs/a/lib/empty": "", "/envs/py/bin/python": "python", "/envs/py/lib/std": "std", "/envs/tool": "tool"} {
		l, err := s.list(filepath.Dir(root + f))
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		n, err := s.place(root+f, l.Ents[filepath.Base(f)].Sig())
		got, _ := os.ReadFile(filepath.Join(p.Cache, n))
		if err != nil || string(got) != want {
			t.Errorf("%s: %d of %d bytes, %v", f, len(got), len(want), err)
		}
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
	if runtime.GOOS == "linux" {
		t.Skip("guests here ask for each file when they open it")
	}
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
	if err := fetchAll(t.Context(), d, d, about{}, p); err != nil {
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
	p := Plan{Folders: []folder{{work, work, true}}, About: about{UID: 1000, GID: 1000}}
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

// What a worker borrowed is given back as often as it was, by the next one if
// it stopped before.
func TestWhatIsBorrowedIsGivenBackAfterARestart(t *testing.T) {
	var got atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got.Add(1)
		answer(w, true)
	}))
	defer srv.Close()
	l := &Lane{State: t.TempDir(), Arch: "arm64"}
	l.holds(func(held map[string]loan) bool {
		held["key"] = loan{contract.Body{Machine: "donor", URL: srv.Listener.Addr().String(), Pin: contract.Fingerprint(srv.Certificate().Raw)}, "/env", 3}
		return true
	})
	(&Environments{Cache: &env.Cache{}, Lanes: Lanes{l}}).Release("key")
	for i := 0; got.Load() < 1 && i < 500; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	next := &Lane{State: l.State, Arch: "arm64", Call: func(context.Context, string, string, any, any) error { return errors.New("no donor") }}
	ctx, stop := context.WithCancel(t.Context())
	next.Start(ctx)
	stop()
	if got.Load() != 3 {
		t.Errorf("given back %d times, want 3", got.Load())
	}
	next.holds(func(held map[string]loan) bool {
		if len(held) != 0 {
			t.Errorf("still held: %v", held)
		}
		return false
	})
}
