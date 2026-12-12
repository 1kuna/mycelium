package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
)

type reexecFixture struct {
	Custody contract.Custody
	Zombie  int
}

// Exercise the cooperative path with a generated process and no device use.
func TestDetachedXPUChildGetsTimeToExit(t *testing.T) {
	s := spec(t, `
perl -e 'use POSIX;
	if (fork()==0) {
		POSIX::setsid();
		$SIG{TERM}=sub { open F, ">saved"; print F "saved"; close F; exit };
		open F, ">ready"; close F;
		sleep 12;
	}'
while [ ! -f ready ]; do sleep 0.01; done
exit 7`)
	s.Devices = []contract.Device{{Platform: "xpu", Selector: "0"}}
	p := start(t, New(Config{}), s)
	if exit := waitExitOf(t, p, 10*time.Second); exit.Code != 7 {
		t.Fatalf("exit %+v", exit)
	}
	if data, err := os.ReadFile(filepath.Join(s.Dirs.Work, "saved")); err != nil || string(data) != "saved" {
		t.Fatalf("cooperative exit incomplete: %q, %v", data, err)
	}
}

func TestReapSupervisorAfterWorkerReexec(t *testing.T) {
	if os.Getenv("MYCE_TEST_REEXEC") == "" {
		dir := t.TempDir()
		self, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, self, "-test.run=^TestReapSupervisorAfterWorkerReexec$")
		cmd.Env = append(os.Environ(), "MYCE_TEST_REEXEC=start", "MYCE_TEST_REEXEC_DIR="+dir, "TMPDIR="+dir)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("worker: %v\n%s", err, out)
		}
		return
	}

	dir := os.Getenv("MYCE_TEST_REEXEC_DIR")
	path := filepath.Join(dir, "custody")
	runner := New(Config{Slice: testSlice()})
	if os.Getenv("MYCE_TEST_REEXEC") == "start" {
		s := spec(t, `touch ready; while [ ! -e go ]; do sleep 0.05; done; exit 7`)
		proc := start(t, runner, s)
		custody := proc.Custody()
		waitFor(t, "command started", func() bool {
			_, err := os.Stat(filepath.Join(custody.Dirs.Work, "ready"))
			return err == nil
		})
		// Model a child that exited before this upgrade and whose custody
		// was already discarded. Leave its exit status for the new worker.
		finished := exec.Command("/bin/true")
		if err := finished.Start(); err != nil {
			t.Fatal(err)
		}
		if err := waitExit(finished.Process.Pid, ""); err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(reexecFixture{Custody: custody, Zombie: finished.Process.Pid})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		self, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Setenv("MYCE_TEST_REEXEC", "adopt"); err != nil {
			t.Fatal(err)
		}
		t.Fatal(syscall.Exec(self, os.Args, os.Environ()))
	}

	if err := ReapInheritedChildren(); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var fixture reexecFixture
	if err := json.Unmarshal(data, &fixture); err != nil {
		t.Fatal(err)
	}
	custody := fixture.Custody
	proc, err := runner.Adopt(context.Background(), custody, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { proc.Kill() })
	if alive, err := sameProcess(custody.Leader, custody.Birth); !alive || err != nil {
		t.Fatalf("live supervisor did not survive re-exec: alive=%t err=%v", alive, err)
	}
	if err := os.WriteFile(filepath.Join(custody.Dirs.Work, "go"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if e := waitExitOf(t, proc, 10*time.Second); e.Code != 7 || e.Signaled {
		t.Fatalf("adopted exit: %+v", e)
	}
	for _, pid := range []int{custody.Leader, fixture.Zombie} {
		if _, err := statFields(pid); !errors.Is(err, syscall.ESRCH) {
			t.Errorf("released child still present: pid=%d err=%v", pid, err)
		}
	}
}
