//go:build !windows

package follow

import (
	"context"
	"os"
	"path/filepath"
	"strconv"
	"strings"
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

// A donor's files go only to who has its key, and only the ones it lends.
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
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	told := make(chan contract.Body, 1)
	go func() {
		_ = Serve(ctx, Lend{Machine: "donor", State: root + "/state", Open: []string{root + "/open"}, Hidden: []string{root + "/open/hidden"},
			Report: func(_ context.Context, b contract.Body) error {
				select {
				case told <- b:
				default:
				}
				return nil
			}})
	}()
	b := <-told
	b.URL = "127.0.0.1:" + strconv.Itoa(b.Port)
	d := Open(b)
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
	work := t.TempDir()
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
