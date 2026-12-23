//go:build !windows

package follow

import (
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/body"
)

func TestChangesComeHomeUnlessSomeoneElseMadeOthers(t *testing.T) {
	d := t.TempDir()
	mine, theirs, read := filepath.Join(d, "mine"), filepath.Join(d, "theirs"), filepath.Join(d, "read")
	for _, p := range []string{mine, theirs, read} {
		write(t, p, "old")
	}
	was := []body.Read{{Path: mine, Sig: body.Lstat(mine).Sig()}, {Path: theirs, Sig: body.Lstat(theirs).Sig()}}
	change := func(p, s string) body.Write {
		return body.Write{Path: p, Kind: 'f', Mode: 0o100600, Data: []byte(s)}
	}
	write(t, read, "someone else's")
	if err := settle(was, []body.Write{change(mine, "new")}); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(mine); string(b) != "new" {
		t.Fatalf("home has %q", b)
	}
	was[0].Sig = body.Lstat(mine).Sig()
	write(t, theirs, "someone else's")
	if err := settle(was, []body.Write{change(mine, "newer"), change(theirs, "new")}); err == nil {
		t.Fatal("it wrote over another's change")
	}
	for p, want := range map[string]string{mine: "new", theirs: "someone else's"} {
		if b, _ := os.ReadFile(p); string(b) != want {
			t.Fatalf("%s has %q after a refused result", p, b)
		}
	}
}

// A link the command made to a cache file must not lead to what another
// program has put in that file's place since.
func TestALinkNeverComesHomeToOtherContents(t *testing.T) {
	d := t.TempDir()
	was := caches
	caches = func() []string { return []string{filepath.Join(d, "cache")} }
	defer func() { caches = was }()
	if err := os.Mkdir(filepath.Join(d, "cache"), 0o700); err != nil {
		t.Fatal(err)
	}
	one, two, out := filepath.Join(d, "cache", "one"), filepath.Join(d, "cache", "two"), filepath.Join(d, "out")
	write(t, one, "old")
	seen := []body.Read{{Path: one, Sig: body.Lstat(one).Sig()}}
	write(t, one, "someone else's")
	first := body.Write{Path: one, Kind: 'f', Mode: 0o100600, Data: []byte("mine")}
	if err := settle(seen, []body.Write{first, {Path: two, Kind: 'h', Link: one}}); err != nil {
		t.Fatal(err)
	}
	if body.Lstat(two) != nil {
		t.Fatal("the link came home without its file")
	}
	if err := settle(seen, []body.Write{first, {Path: out, Kind: 'h', Link: one}}); err == nil || body.Lstat(out) != nil {
		t.Fatalf("a result was accepted with a link to other contents: %v", err)
	}
	if b, _ := os.ReadFile(one); string(b) != "someone else's" {
		t.Fatalf("home has %q", b)
	}
}
