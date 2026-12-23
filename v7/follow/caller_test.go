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
