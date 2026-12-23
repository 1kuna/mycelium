package body

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// here is a home on this machine, for the tests.
type here struct {
	root    string
	fetched map[string]bool
}

func (h *here) List(d string) (*Listing, error) {
	l := &Listing{Seq: 1, Ents: map[string]*Meta{}}
	es, err := os.ReadDir(h.root + d)
	if err != nil {
		l.Err = int(syscall.ENOENT)
	}
	for _, e := range es {
		l.Ents[e.Name()] = Lstat(filepath.Join(h.root+d, e.Name()))
	}
	return l, nil
}

func (h *here) Fetch(p string, off int64) (Blob, error) {
	h.fetched[p] = true
	b, err := os.ReadFile(h.root + p)
	if err != nil {
		return Blob{}, err
	}
	return Blob{Sig: Lstat(h.root + p).Sig(), Data: b[off:]}, nil
}

func TestALazyViewSendsHomeOnlyWhatChanged(t *testing.T) {
	if os.Getuid() != 0 {
		if os.Getenv("CI") != "true" {
			t.Skip("mounting takes root")
		}
		out, err := exec.Command("sudo", "-n", os.Args[0], "-test.v", "-test.run=^"+t.Name()+"$").CombinedOutput()
		if t.Logf("%s", out); err != nil || !strings.Contains(string(out), "--- PASS: "+t.Name()) {
			t.Fatal("as root: ", err)
		}
		return
	}
	dir := t.TempDir()
	if err := syscall.Mount("t", dir, "tmpfs", 0, ""); err != nil {
		t.Skip(err)
	}
	defer syscall.Unmount(dir, syscall.MNT_DETACH)
	home := &here{root: dir + "/home", fetched: map[string]bool{}}
	put := func(p, s string) {
		p = home.root + p
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, p := range []string{"/cache/a", "/cache/b", "/cache/c", "/cache/d", "/cache/e", "/w/old/x", "/w/old/y", "/w/moved", "/w/mode"} {
		put(p, "contents of "+p)
	}
	for _, p := range []string{"d", "e"} { // linked before
		if err := os.Link(home.root+"/cache/"+p, home.root+"/w/"+p); err != nil {
			t.Fatal(err)
		}
	}
	store, err := NewStore(dir + "/store")
	if err != nil {
		t.Fatal(err)
	}
	v, err := Mount(dir+"/job", dir+"/job/u", dir+"/job/w", NewCache(home, "t", store), true)
	if err != nil {
		t.Skip(err)
	}
	defer v.Close(dir + "/job")
	m := dir + "/job/m"
	must := func(errs ...error) {
		t.Helper()
		for _, err := range errs {
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	add := func(p, s string) error {
		f, err := os.OpenFile(m+p, os.O_WRONLY|os.O_APPEND, 0)
		if err != nil {
			return err
		}
		_, err = f.WriteString(s)
		f.Close()
		return err
	}
	must(os.Link(m+"/cache/a", m+"/w/a"), os.Link(m+"/cache/a", m+"/w/a2"), os.Link(m+"/cache/b", m+"/w/b"), os.Link(m+"/cache/c", m+"/a-c"),
		add("/w/b", "+"), // through one name, seen under both
		os.Rename(m+"/w/old", m+"/w/new"), add("/w/new/x", "+"),
		os.Rename(m+"/w/moved", m+"/w/there"), os.Chmod(m+"/w/mode", 0o600),
		add("/w/d", "+"), // written into: its other name must show it too
		os.WriteFile(m+"/w/tmp", []byte("instead"), 0o644), os.Rename(m+"/w/tmp", m+"/w/e")) // replaced: its other name must not
	if home.fetched["/cache/a"] || home.fetched["/cache/c"] {
		t.Error("a link moved the contents of its file")
	}
	var ws []Write
	must(v.HarvestWhole(dir+"/job", 0, 1<<62, func(w Write, at string) error {
		if w.Kind == 'f' {
			b, err := os.ReadFile(at)
			if err != nil {
				return err
			}
			w.Data = b
		}
		if w.Kind == 'h' {
			w.Link = home.root + w.Link
		}
		w.Path, w.Age = home.root+w.Path, -1
		ws = append(ws, w)
		return nil
	}))
	if home.fetched["/cache/a"] || home.fetched["/cache/c"] {
		t.Error("the contents of a file that is only linked were sent")
	}
	saw, _, _, _ := v.Seen()
	for i := range saw {
		saw[i].Path = home.root + saw[i].Path
	}
	if _, err := Apply(ws, saw); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]string{
		"/cache/a": "contents of /cache/a", "/w/a": "contents of /cache/a", "/w/a2": "contents of /cache/a", "/a-c": "contents of /cache/c",
		"/cache/b": "contents of /cache/b+", "/w/b": "contents of /cache/b+", "/w/new/x": "contents of /w/old/x+", "/w/new/y": "contents of /w/old/y",
		"/w/there": "contents of /w/moved", "/w/mode": "contents of /w/mode",
		"/cache/d": "contents of /cache/d+", "/w/d": "contents of /cache/d+", "/cache/e": "contents of /cache/e", "/w/e": "instead",
	} {
		if b, err := os.ReadFile(home.root + p); string(b) != want {
			t.Errorf("%s holds %q, not %q (%v)", p, b, want, err)
		}
	}
	for _, p := range []string{"/w/old", "/w/moved", "/w/tmp"} {
		if Lstat(home.root+p) != nil {
			t.Errorf("%s is still there", p)
		}
	}
	if a := Lstat(home.root + "/cache/a"); a.Nlink != 3 || Lstat(home.root+"/w/a").Ino != a.Ino {
		t.Errorf("its names are not links to one file: %+v", a)
	}
	if m := Lstat(home.root + "/w/mode"); m.Mode&0o777 != 0o600 {
		t.Errorf("mode %o", m.Mode)
	}
}

// On a virtual machine's disk (major 254) every file once looked like one that
// only the guest has, so jobs ran without their environment.
func TestNoDeviceLooksLikeAGuestsOwnFile(t *testing.T) {
	for _, dev := range []uint64{0xfe01, 0x10302, 0x801, 0xfffff} {
		if n := onDevice(188973, dev); n>>62 != 0 || n == onDevice(188973, dev+1) {
			t.Errorf("device %x: %x", dev, n)
		}
	}
}
