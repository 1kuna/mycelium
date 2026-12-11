//go:build darwin || linux

package runtime

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestIsolatedBuildCannotReadAnotherAttempt(t *testing.T) {
	state := t.TempDir()
	data := filepath.Join(state, "attempts", "other", "input")
	if err := os.MkdirAll(filepath.Dir(data), 0700); err != nil {
		t.Fatal(err)
	}
	cache := filepath.Join(t.TempDir(), "cached-tool")
	for _, file := range []string{data, cache} {
		if err := os.WriteFile(file, []byte("planted\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	r := New(Config{StateRoot: state}).(*Runner)
	if !r.IsolatesBuilds() {
		t.Skip("worker cannot isolate environment builds")
	}
	s := spec(t, `
		set -eu
		test "$(cat "$2")" = planted
		if cat "$1"; then exit 31; fi
		if (printf tampered > "$2"); then exit 32; fi
		if (printf tampered > "$3"); then exit 33; fi
		printf built > result
	`)
	s.IsolatedBuild, s.Network = true, true
	s.ReadRoots = []string{cache}
	s.Command = append(s.Command, "fixture", data, cache, planPath(s.Dirs.Root))
	var logs logBuf
	s.Logs = &logs
	p := start(t, r, s)
	if exit := waitExitOf(t, p, 10*time.Second); exit.Code != 0 || exit.Signaled {
		t.Fatalf("isolated command exit %+v, cause %+v\n%s", exit, exit.Cause, logs.String())
	}
	if b, err := os.ReadFile(filepath.Join(s.Dirs.Work, "result")); err != nil || string(b) != "built" {
		t.Fatalf("build could not write in its work directory: %q, %v", b, err)
	}
	if _, err := os.Stat(logPath(s.Dirs.Root)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("isolated build should not spool output outside its staging volume: %v", err)
	}
}
