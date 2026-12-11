//go:build darwin || linux

package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

func TestOldSupervisorCanStartIsolatedLauncher(t *testing.T) {
	root := t.TempDir()
	p := plan{Policy: policy{IsolatedBuild: true}, Members: []member{{Argv: []string{"/bin/sh", "-c", "exit 0"}, Dir: root}}}
	data, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	path := planPath(root)
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	input, keepOpen, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	defer keepOpen.Close()
	status, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer status.Close()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, childArg, "launch", path)
	cmd.Stdin, cmd.ExtraFiles = input, []*os.File{status}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("an old supervisor sends no go-ahead: %v (%s)", err, out)
	}
}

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
