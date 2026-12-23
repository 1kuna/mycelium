package one

import (
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/body"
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
		x := &typed{pid: cmd.Process.Pid, part: cmd.Process.Pid}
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

// uv makes things ready and then waits for the program it starts. That program
// can give way to a copy, and uv must see it end as if it had ended well here.
func TestTheProgramALauncherWaitsFor(t *testing.T) {
	d := t.TempDir()
	t.Setenv(inside, "1")
	quietly := `exec /bin/sh -c 'while :; do :; done' "two words"`
	for _, c := range []struct {
		name, script string
		found        bool
	}{
		{"waits for it", `echo ready >made; /bin/true; (` + quietly + `); echo $? >end`, true},
		{"reads what it prints", `echo ready >made; x=$(` + quietly + `); echo $? >end`, false},
		{"keeps what it prints", `echo ready >made; (` + quietly + `) >out; echo $? >end`, false},
		{"does more meanwhile", `echo ready >made; /bin/sleep 9 & (` + quietly + `); echo $? >end`, false},
		{"it wrote itself", `echo ready >made; /bin/sh -c 'echo x >x; while :; do :; done'; echo $? >end`, false},
	} {
		cmd := exec.Command("/bin/sh", "-c", c.script)
		cmd.Dir, cmd.Stdin, cmd.Stdout, cmd.Stderr = d, os.Stdin, os.Stdout, os.Stderr
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(300 * time.Millisecond)
		x := &typed{pid: cmd.Process.Pid}
		x.part = quiet(x.pid)
		if (x.part != 0) != c.found {
			t.Errorf("%s: found %d in %d", c.name, x.part, x.pid)
		}
		if x.part != 0 && c.found {
			is, ok := started(x.part, body.Child{})
			if !ok || is.Path != "/bin/sh" || len(is.Argv) != 4 || is.Argv[3] != "two words" || is.Cwd != d {
				t.Errorf("%s: it was started as %q %q in %s", c.name, is.Path, is.Argv, is.Cwd)
			}
			for _, end := range []bool{false, true} {
				decide, ok := x.hold()
				if !ok {
					t.Fatalf("%s: it does not give way", c.name)
				}
				decide(end)
				time.Sleep(100 * time.Millisecond)
				if s := family(x.part)[x.part].State; !end && s != 'R' {
					t.Errorf("%s: it does not go on (%c)", c.name, s)
				}
			}
			_ = cmd.Wait()
			if b, _ := os.ReadFile(filepath.Join(d, "end")); string(b) != "0\n" {
				t.Errorf("%s: whoever waited saw it end with %q", c.name, b)
			}
			continue
		}
		for p := range family(x.pid) {
			_ = syscall.Kill(p, syscall.SIGKILL)
		}
		_ = cmd.Wait()
	}
}
