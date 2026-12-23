//go:build !windows

package follow

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/body"
)

// saw is what a command knows after looking at ps.
func saw(ps ...string) (rs []body.Read) {
	for _, p := range ps {
		rs = append(rs, body.Read{Path: p, Sig: body.Lstat(p).Sig()})
	}
	return
}

// began is a moment after everything done so far and before what comes next.
func began() int64 {
	time.Sleep(20 * time.Millisecond) // files are dated by ticks
	defer time.Sleep(20 * time.Millisecond)
	return time.Now().UnixNano()
}

func newFile(p, s string) body.Write {
	return body.Write{Path: p, Kind: 'f', Mode: 0o644, Data: []byte(s)}
}

func holds(t *testing.T, want map[string]string) {
	t.Helper()
	for p, w := range want {
		if b, _ := os.ReadFile(p); string(b) != w {
			t.Errorf("%s has %q, want %q", filepath.Base(p), b, w)
		}
	}
}

// Whatever the command here, or anyone else, did after it began may be in what
// its copy saw, or missing from it.
func TestNoResultCountsWhenWhatItSawHasChanged(t *testing.T) {
	for name, do := range map[string]func(d string) error{
		"nothing":          func(string) error { return nil },
		"a neighbour":      func(d string) error { return os.WriteFile(d+"/other/new", nil, 0o644) },
		"removed":          func(d string) error { return os.Remove(d + "/flag") },
		"renamed":          func(d string) error { return os.Rename(d+"/flag", d+"/moved") },
		"a new folder":     func(d string) error { return os.Mkdir(d+"/made", 0o755) },
		"a new empty file": func(d string) error { return os.WriteFile(d+"/made", nil, 0o644) },
		"emptied":          func(d string) error { return os.Truncate(d+"/flag", 0) },
		"another mode":     func(d string) error { return os.Chmod(d+"/flag", 0o600) },
		"a folder's mode":  func(d string) error { return os.Chmod(d+"/other", 0o700) },
		"came and went":    func(d string) error { return errors.Join(os.Mkdir(d+"/made", 0o755), os.Remove(d+"/made")) },
		"written and undone": func(d string) error {
			return errors.Join(os.WriteFile(d+"/flag", []byte("y"), 0o644), os.WriteFile(d+"/flag", []byte("x"), 0o644))
		},
	} {
		t.Run(name, func(t *testing.T) {
			d := t.TempDir()
			write(t, d+"/flag", "x")
			if err := os.Mkdir(d+"/other", 0o755); err != nil {
				t.Fatal(err)
			}
			write(t, d+"/other/read", "x")
			at := began()
			if err := do(d); err != nil {
				t.Fatal(err)
			}
			err := settle(at, saw(d+"/flag", d+"/made", d+"/moved", d+"/other", d+"/other/read"), []body.Write{newFile(d+"/other/out", "answer")})
			if fine := name == "nothing" || name == "a neighbour"; (err == nil) != fine {
				t.Fatalf("settled: %v", err)
			}
		})
	}
}

// A folder the copy replaced keeps what it never saw, by not being replaced.
func TestAReplacedFolderTakesNobodysFilesWithIt(t *testing.T) {
	d := t.TempDir()
	dist := d + "/dist"
	if err := os.MkdirAll(dist+"/sub", 0o755); err != nil {
		t.Fatal(err)
	}
	write(t, dist+"/old", "old")
	write(t, dist+"/sub/old", "old")
	knew := saw(dist, dist+"/old", dist+"/sub", dist+"/sub/old")
	change := func() []body.Write {
		return []body.Write{newFile(d+"/before", "new"), {Path: dist, Kind: 'o', Mode: 0o755}, newFile(dist+"/a", "new")}
	}
	write(t, dist+"/sub/notes", "mine")
	if _, err := body.Apply(change(), knew); err == nil {
		t.Error("it replaced a folder with a file in it that nobody told of")
	}
	holds(t, map[string]string{d + "/before": "", dist + "/a": "", dist + "/old": "old", dist + "/sub/old": "old", dist + "/sub/notes": "mine"})
	if err := os.Remove(dist + "/sub/notes"); err != nil {
		t.Fatal(err)
	}
	if _, err := body.Apply(change(), knew); err != nil {
		t.Fatal(err)
	}
	holds(t, map[string]string{d + "/before": "new", dist + "/a": "new", dist + "/old": "", dist + "/sub/old": ""})
	if es, _ := os.ReadDir(d); len(es) != 2 {
		t.Errorf("it left something behind: %v", es)
	}
}

// When one change can't be made, none is.
func TestChangesAreMadeAllOrNone(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("nothing is refused to root")
	}
	d := t.TempDir()
	for _, p := range []string{"/gone", "/file", "/named", "/turns"} {
		write(t, d+p, "before")
	}
	if err := errors.Join(os.Link(d+"/named", d+"/name"), os.Symlink("file", d+"/link"), os.Mkdir(d+"/dir", 0o755), os.Mkdir(d+"/zshut", 0o555)); err != nil {
		t.Fatal(err)
	}
	write(t, d+"/dir/in", "before")
	look := func() (all []string) {
		_ = filepath.WalkDir(d, func(p string, _ os.DirEntry, _ error) error {
			m := body.Lstat(p)
			line := fmt.Sprintf("%s %o %d %s", p, m.Mode, m.Nlink, m.Link)
			if m.Regular() {
				b, _ := os.ReadFile(p)
				line += fmt.Sprint(m.Ino, m.Mtime, string(b))
			}
			all = append(all, line)
			return nil
		})
		return
	}
	was := look()
	ws := []body.Write{newFile(d+"/file", "after"), newFile(d+"/name", "after"), newFile(d+"/new", "after"), {Path: d + "/gone", Kind: 'x'}, {Path: d + "/dir", Kind: 'x'},
		{Path: d + "/link", Kind: 'l', Link: "new"}, {Path: d + "/turns", Kind: 'd', Mode: 0o755}, newFile(d+"/turns/in", "after"), {Path: d + "/fresh", Kind: 'o', Mode: 0o555}, newFile(d+"/fresh/in", "after"),
		{Path: d + "/again", Kind: 'h', Link: d + "/new"}}
	if _, err := body.Apply(append(slices.Clone(ws), newFile(d+"/zshut/x", "")), saw(d+"/dir", d+"/dir/in")); err == nil {
		t.Fatal("it wrote where it may not")
	}
	if now := look(); !slices.Equal(now, was) {
		t.Fatalf("left\n%s\nwas\n%s", strings.Join(now, "\n"), strings.Join(was, "\n"))
	}
	if _, err := body.Apply(ws, saw(d+"/dir", d+"/dir/in")); err != nil {
		t.Fatal(err)
	}
	holds(t, map[string]string{d + "/file": "after", d + "/name": "after", d + "/named": "after", d + "/new": "after", d + "/again": "after", d + "/gone": "", d + "/dir/in": "", d + "/link": "after", d + "/turns/in": "after", d + "/fresh/in": "after"})
	for _, l := range look() {
		if strings.Contains(l, ".myce-") {
			t.Errorf("it left %s", l)
		}
	}
	_ = os.Chmod(d+"/fresh", 0o755)
}
