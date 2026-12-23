package follow

import (
	"bufio"
	"io"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"mycelium/v7/env"
)

// Only what is collected comes back, looking as the job left it.
func TestBring(t *testing.T) {
	work, back := t.TempDir(), t.TempDir()
	write(t, back+"/in.txt", "input")
	write(t, back+"/gone.txt", "stale")
	write(t, back+"/dir/old", "stale")
	write(t, work+"/out.txt", "result")
	write(t, work+"/big.o", "scrap")
	write(t, work+"/in.txt", "changed")
	write(t, work+"/dir/a", "a")
	write(t, work+"/dir/deep/b", "b")
	if err := os.Symlink("/etc/passwd", work+"/link"); err != nil {
		t.Fatal(err)
	}
	if err := bring(work, work, back, []string{"out.txt", "in.txt", "gone.txt", "dir/", "link", "*.none"}); err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string]string{"/out.txt": "result", "/in.txt": "changed", "/dir/a": "a", "/dir/deep/b": "b"} {
		if b, err := os.ReadFile(back + p); err != nil || string(b) != want {
			t.Errorf("%s: %q, %v", p, b, err)
		}
	}
	for _, p := range []string{"/gone.txt", "/dir/old", "/big.o"} {
		if _, err := os.Lstat(back + p); err == nil {
			t.Errorf("%s is there", p)
		}
	}
	if l, err := os.Readlink(back + "/link"); err != nil || l != "/etc/passwd" {
		t.Errorf("a link must stay one, so the worker refuses it: %q, %v", l, err)
	}
	write(t, work+"/Out.txt", "other")
	if err := bring(work, work, back, []string{"*.txt"}); err == nil {
		t.Error("two names this disk may not tell apart were brought back as one")
	}
}

// A job in a guest here has its files, its user and its outputs, holds
// nothing of the view it runs in, and hears when it is to stop.
func TestSandboxedGuest(t *testing.T) {
	exe := t.TempDir() + "/myce"
	build := exec.Command("go", "build", "-o", exe, "../cmd")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	d := serve(t, Lend{Machine: "donor", State: t.TempDir()})
	a, err := d.about(t.Context(), env.ToolCheck{})
	if err != nil {
		t.Fatal(err)
	}
	start := func(script string) (*exec.Cmd, *bufio.Reader, string) {
		here, _ := os.Getwd()
		root, err := os.MkdirTemp(here, ".guest-") // a job has a /tmp of its own
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { clear(root) })
		p := Plan{Donor: d.Body, About: a, Dir: root + "/state", Cache: root + "/cache", Command: []string{"sh", "-c", script}, Env: a.Base,
			Known: root + "/known", Own: []string{root + "/work", root + "/tmp"}, Collect: []string{"o"}, Notes: root + "/tmp/notes", Disk: root + "/disk", Workdir: root + "/work"}
		for _, dir := range []string{p.Dir, p.Cache, p.Own[0], p.Own[1]} {
			if err := os.Mkdir(dir, 0o700); err != nil {
				t.Fatal(err)
			}
		}
		write(t, root+"/work/in", "input")
		if err := foresee(t.Context(), d, p); err != nil {
			t.Fatal(err)
		}
		b, err := p.encode()
		if err != nil {
			t.Fatal(err)
		}
		write(t, root+"/plan", string(b))
		c := exec.Command(exe, Command, root+"/plan", root+"/use")
		c.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		out, err := c.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		c.Stderr = c.Stdout
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		return c, bufio.NewReader(out), root
	}

	c, out, root := start(`cat in; id -u; stat -c %u /usr; mkdir -m 500 shut; ls -l /proc/self/fd | grep -c fuse; echo made > o; exit 7`)
	said, _ := io.ReadAll(out)
	_ = c.Wait()
	uid := strconv.Itoa(a.UID)
	if got := string(said); got != "input"+uid+"\n"+uid+"\n0\n" || c.ProcessState.ExitCode() != 7 {
		t.Fatalf("%v: %s", c.ProcessState, got)
	}
	if b, _ := os.ReadFile(root + "/work/o"); string(b) != "made\n" {
		t.Errorf("output: %q", b)
	}
	if _, err := os.Stat(root + "/disk"); !os.IsNotExist(err) {
		t.Errorf("its disk is still there: %v", err)
	}

	c, out, _ = start(`trap "echo stopping; exit 3" TERM; echo ready; while :; do sleep .1; done`)
	line, _ := out.ReadString('\n')
	_ = syscall.Kill(-c.Process.Pid, syscall.SIGTERM) // as a worker does it
	said, _ = io.ReadAll(out)
	_ = c.Wait()
	if line != "ready\n" || !strings.Contains(string(said), "stopping") || c.ProcessState.ExitCode() != 3 {
		t.Errorf("%v: %q %s", c.ProcessState, line, said)
	}
}
