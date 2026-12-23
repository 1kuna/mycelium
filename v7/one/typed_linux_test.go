package one

import (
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
	for name, c := range map[string]struct {
		script string
		gives  bool
	}{
		"computes":                 {`while :; do :; done`, true},
		"reads":                    {`read x </etc/passwd; while :; do :; done`, true},
		"wrote a file":             {`echo x >` + filepath.Join(d, "f") + `; while :; do :; done`, false},
		"started one that is over": {`/bin/true; while :; do :; done`, false},
		"left one that is over":    {`(/bin/true &) ; while :; do :; done`, false},
	} {
		cmd := exec.Command("/bin/sh", "-c", c.script)
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond)
		x := typed{pid: cmd.Process.Pid}
		decide, ok := x.hold()
		if ok != c.gives {
			t.Errorf("%s: it gives way: %v", name, ok)
		}
		if ok {
			if s := family(x.pid)[x.pid].State; s != 'T' {
				t.Errorf("%s: it is still running (%c)", name, s)
			}
			decide(false)
			time.Sleep(20 * time.Millisecond)
			if s := family(x.pid)[x.pid].State; s == 'T' {
				t.Errorf("%s: it does not go on", name)
			}
		}
		_ = syscall.Kill(x.pid, syscall.SIGKILL)
		_ = cmd.Wait()
	}
	_ = os.Remove(filepath.Join(d, "f"))
}
