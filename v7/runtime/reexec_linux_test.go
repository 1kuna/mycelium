package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

type reexecFixture struct {
	Custody contract.Custody
	Zombie  int
}

// The detached parent saves only after its child has also received TERM.
// Waiting for just the first generation before signalling the next deadlocks.
func TestDetachedXPUChildGetsTimeToExit(t *testing.T) {
	s := spec(t, `
perl -e 'use POSIX;
	if (fork()==0) {
		POSIX::setsid();
		my $child = fork();
		if ($child == 0) {
			$SIG{TERM}=sub { open F, ">child-saved"; close F; exit };
			open F, ">child-ready"; close F;
			sleep 12;
			exit;
		}
		$SIG{TERM}=sub {
			waitpid($child, 0);
			exit unless -e "child-saved";
			open F, ">saved"; print F "saved"; close F; exit
		};
		open F, ">ready"; close F;
		sleep 12;
	}'
while [ ! -f ready ] || [ ! -f child-ready ]; do sleep 0.01; done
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

// The launcher forwards TERM to its detached rank. A second TERM after
// the rank restores its default handler would interrupt the save.
func TestXPUStopLetsLauncherForwardTERM(t *testing.T) {
	s := spec(t, `
exec perl -e 'use POSIX;
    alarm 8;
    my $stopping = 0;
    $SIG{TERM} = sub { $stopping = 1 };
    my $child = fork();
    die "fork: $!" unless defined $child;
    if ($child == 0) {
        POSIX::setsid() >= 0 or die "setsid: $!";
        open F, ">rank-ready"; close F;
        select(undef, undef, undef, 0.01) until $stopping;
        $SIG{TERM} = "DEFAULT";
        select(undef, undef, undef, 1.5);
        open F, ">rank-saved"; close F;
        exit 0;
    }
    select(undef, undef, undef, 0.01) until $stopping;
    # Tear down coordination before signalling the rank.
    select(undef, undef, undef, 0.25);
    kill "TERM", -$child;
    waitpid($child, 0);
    exit(128 + ($? & 127)) if $? & 127;
    exit 7;'
`)
	s.Devices = []contract.Device{{Platform: "xpu", Selector: "0"}}
	p := start(t, New(Config{}), s)
	waitFor(t, "detached rank ready", func() bool {
		_, err := os.Stat(filepath.Join(s.Dirs.Work, "rank-ready"))
		return err == nil
	})
	if err := p.Terminate(); err != nil {
		t.Fatal(err)
	}
	exit := waitExitOf(t, p, 10*time.Second)
	_, err := os.Stat(filepath.Join(s.Dirs.Work, "rank-saved"))
	if exit.Code == 143 && os.IsNotExist(err) {
		t.Fatal("worker checkpoint interrupted by a second TERM")
	}
	if exit.Code != 7 || err != nil {
		t.Fatalf("cooperative stop exit=%+v, saved=%v", exit, err)
	}
}

// Use the real cgroup controller with a file fixture so this runs without
// systemd delegation. The detached process observes the worker's kill write.
type fixtureCgroupHost struct{ host }

func (fixtureCgroupHost) newGroup(p *plan) (group, *syscall.SysProcAttr, error) {
	return &cgroupGroup{path: p.Dirs.Work}, &syscall.SysProcAttr{Setsid: true}, nil
}

func TestCgroupCleanupReachesNonDumpableChild(t *testing.T) {
	r := &Runner{}
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	r.host = fixtureCgroupHost{r.host}
	s := spec(t, fmt.Sprintf(`
perl -e 'use POSIX;
	if (fork()==0) {
		POSIX::setsid();
		syscall(%d, %d, 0, 0, 0, 0) == 0 or die "prctl: $!";
		close STDOUT; close STDERR;
		open F, ">ready"; close F;
		for (1..500) {
			if (-s "cgroup.kill") { open F, ">observed"; close F; exit }
			select(undef, undef, undef, 0.01);
		}
	}'
while [ ! -f ready ]; do sleep 0.01; done
exit 4`, unix.SYS_PRCTL, unix.PR_SET_DUMPABLE))
	if exit := waitExitOf(t, start(t, r, s), 10*time.Second); exit.Code != 4 {
		t.Fatalf("exit %+v", exit)
	}
	waitFor(t, "non-dumpable child sees cgroup.kill", func() bool {
		_, err := os.Stat(filepath.Join(s.Dirs.Work, "observed"))
		return err == nil
	})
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
