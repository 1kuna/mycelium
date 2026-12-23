package carry

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestMain(m *testing.M) {
	Guest()
	if len(os.Args) == 2 && os.Args[1] == "carry" {
		os.Exit(Host(os.Stderr))
	}
	os.Exit(m.Run())
}

// ride runs argv from dir in guests, moving it once per entry of moves, and returns what
// home got. Each stretch starts from the save alone, as on another computer.
func ride(t *testing.T, dir string, moves []time.Duration, argv ...string) (End, string, string, string) {
	t.Helper()
	if why := Ready(); why != "" {
		t.Skip(why)
	}
	t.Chdir(dir)
	h, at, err := Open(argv, "127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	h.cmd.Same = false
	out, errs := filepath.Join(t.TempDir(), "out"), filepath.Join(t.TempDir(), "err")
	h.outs[1], _ = os.Create(out)
	h.outs[2], _ = os.Create(errs)
	saves := t.TempDir()
	var said bytes.Buffer
	for i := 0; ; i++ {
		c := exec.Command("/proc/self/exe", "carry")
		c.Env = append(os.Environ(), Env+"="+at.JobEnv(), contract.EnvCheckpointDir+"="+saves, "MYCE_GUEST_MB=2048")
		c.Stderr = &said
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		if i < len(moves) {
			time.AfterFunc(moves[i], func() { c.Process.Signal(syscall.SIGTERM) })
		}
		c.Wait()
		if code := c.ProcessState.ExitCode(); i < len(moves) && code == 75 {
			continue
		}
		break
	}
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	e, err := h.Wait(ctx)
	if err != nil {
		t.Fatalf("home has no result: %v\n%s", err, said.String())
	}
	a, _ := os.ReadFile(out)
	b, _ := os.ReadFile(errs)
	return e, string(a), string(b), said.String()
}

const counts = `
exec 7>>"$2/outside.log"
i=0
while [ $i -lt 40 ]; do
  i=$((i+1)); echo "step $i"; echo "outside $i" >&7; echo "$i" >"count"; sleep 0.1
done
echo "warn" >&2
cat "$2/given" >copied; rm gone; mkdir -p made/deep; ln -s ../copied made/link
sha256sum "$2/outside.log" | cut -d' ' -f1
ls -U /usr/bin # what tar and find follow
exit 7`

// A command that knows nothing of moving is moved twice while it holds a file outside its
// folder open, and home ends up with what an undisturbed run gives.
func TestMovesTwiceAndEndsTheSame(t *testing.T) {
	lay := func() (string, string) {
		work, other := t.TempDir(), t.TempDir()
		os.WriteFile(filepath.Join(work, "gone"), []byte("x"), 0o644)
		os.WriteFile(filepath.Join(other, "given"), []byte("given\n"), 0o640)
		return work, other
	}
	work, other := lay()
	c := exec.Command("sh", "-c", counts, "sh", work, other)
	c.Dir = work
	var wantErr bytes.Buffer
	c.Stderr = &wantErr
	want, _ := c.Output()

	work2, other2 := lay()
	e, out, errs, said := ride(t, work2, []time.Duration{2500 * time.Millisecond, 2500 * time.Millisecond}, "sh", "-c", counts, "sh", work2, other2)
	t.Log(said)
	if e.Why != "" || e.Code != 7 || out != string(want) || errs != wantErr.String() {
		t.Fatalf("ended %+v\nout %q\nerr %q", e, out, errs)
	}
	if n := strings.Count(said, "frozen in"); n != 2 {
		t.Fatalf("moved %d times, want 2", n)
	}
	for _, p := range [][2]string{{work, work2}, {other, other2}} {
		if d, err := exec.Command("diff", "-r", "--no-dereference", p[0], p[1]).CombinedOutput(); err != nil {
			t.Fatalf("files differ: %s", d)
		}
	}
}

// What can't be frozen keeps running where it is.
func TestStaysWhenItLeavesABackgroundProcess(t *testing.T) {
	e, out, _, said := ride(t, t.TempDir(), []time.Duration{3 * time.Second}, "sh", "-c", "(setsid sleep 60 & ); sleep 8; echo here")
	if e.Why != "" || e.Code != 0 || out != "here\n" || !strings.Contains(said, "can't move this command: it left a background process running (sleep)") {
		t.Fatalf("ended %+v out %q\n%s", e, out, said)
	}
}

func TestTheNetworkMeansHome(t *testing.T) {
	e, _, _, _ := ride(t, t.TempDir(), nil, "bash", "-c", "echo hi >/dev/udp/192.0.2.1/9; echo hi >/dev/tcp/127.0.0.1/9; sleep 30")
	if e.Why == "" {
		t.Fatalf("ended %+v", e)
	}
}
