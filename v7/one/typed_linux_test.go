package one

import (
	"mycelium/v7/body"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

// A command that has done something here can't be replaced by its copy from
// another machine: stopping it would leave half of what it did.
func TestOnlyAnUntouchedCommandGivesWay(t *testing.T) {
	d := t.TempDir()
	for _, c := range []struct {
		name, script string
		gives        bool
	}{
		{"computes", `while :; do :; done`, true},
		{"reads", `read x </etc/passwd; while :; do :; done`, true},
		{"wrote a file", `echo x >` + filepath.Join(d, "f") + `; while :; do :; done`, false},
		{"started one that is over", `/bin/true; while :; do :; done`, false},
		{"left one that is over", `(/bin/true &) ; while :; do :; done`, false},
	} {
		cmd := exec.Command("/bin/sh", "-c", c.script)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond)
		x := &typed{pid: cmd.Process.Pid}
		decide, ok := x.hold()
		if ok != c.gives {
			t.Errorf("%s: it gives way: %v", c.name, ok)
		}
		if ok {
			if s := family(x.pid)[x.pid].State; s != 'T' {
				t.Errorf("%s: it is still running (%c)", c.name, s)
			}
			decide(false)
			time.Sleep(20 * time.Millisecond)
			if s := family(x.pid)[x.pid].State; s == 'T' {
				t.Errorf("%s: it does not go on", c.name)
			}
		}
		_ = syscall.Kill(x.pid, syscall.SIGKILL)
		_ = cmd.Wait()
	}
	_ = os.Remove(filepath.Join(d, "f"))
}

// What a command does to files is dated after its start, what was done before
// it is not. Only that tells a renamed file.
func TestACommandsChangesAreDatedAfterItsStart(t *testing.T) {
	d := t.TempDir()
	if err := os.WriteFile(d+"/before", nil, 0o644); err != nil {
		t.Fatal(err)
	}
	was := body.Lstat(d + "/before").Ctime
	time.Sleep(30 * time.Millisecond)
	cmd := exec.Command("sh", "-c", "mv before after; sleep 60")
	cmd.Dir = d
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
	at := startOf(cmd.Process.Pid)
	for i := 0; body.Lstat(d+"/after") == nil && i < 500; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	if now := body.Lstat(d).Ctime; at <= was || at > now {
		t.Errorf("a file from %d, a start at %d, a rename at %d", was, at, now)
	}
	if born := body.Born(d); born == 0 || born > was {
		t.Errorf("the folder was made at %d, before a file in it from %d", born, was)
	}
}
