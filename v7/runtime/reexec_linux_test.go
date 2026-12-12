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

// A checkpoint writer started in response to TERM uses the default handler.
// It must be able to finish, even if the save outlives the main process.
func TestXPUStopAllowsCheckpointWriter(t *testing.T) {
	for _, mode := range []string{"wait", "orphan"} {
		t.Run(mode, func(t *testing.T) {
			s := spec(t, `
exec perl -e '
	my $stopping = 0;
	$SIG{TERM}=sub { $stopping = 1 };
	open F, ">ready"; close F;
	select(undef, undef, undef, 0.01) until $stopping;
	$SIG{TERM}="DEFAULT";
	my $writer=fork();
	if ($writer==0) {
		sleep 1;
		open F, ">saved"; close F;
		exit
	}
	waitpid($writer, 0) if $ENV{MODE} eq "wait";
	exit 7;'`)
			s.Env["MODE"] = mode
			s.Devices = []contract.Device{{Platform: "xpu", Selector: "0"}}
			p := start(t, New(Config{}), s)
			waitFor(t, "checkpoint handler installed", func() bool {
				_, err := os.Stat(filepath.Join(s.Dirs.Work, "ready"))
				return err == nil
			})
			if err := p.Terminate(); err != nil {
				t.Fatal(err)
			}
			if exit := waitExitOf(t, p, 10*time.Second); exit.Code != 7 || exit.Cause != nil {
				t.Fatalf("cooperative stop: %+v", exit)
			}
			if _, err := os.Stat(filepath.Join(s.Dirs.Work, "saved")); err != nil {
				t.Fatalf("checkpoint writer did not finish: %v", err)
			}
		})
	}
}

// Main exits as soon as its detached child begins saving. The child
// restores the default handler so a duplicate TERM interrupts the save.
func TestXPUStopDoesNotInterruptSave(t *testing.T) {
	s := spec(t, fmt.Sprintf(`
exec perl -e 'use POSIX;
	$SIG{TERM}=sub {
		select(undef, undef, undef, 0.01) until -e "saving";
		exit 7
	};
	if (fork()==0) {
		POSIX::setsid() >= 0 or die "setsid: $!";
		syscall(%d, %d, 0, 0, 0, 0) == 0 or die "prctl: $!";
		my $stopping = 0;
		$SIG{TERM}=sub { $stopping = 1 };
		open F, ">child-ready"; print F "$$"; close F;
		select(undef, undef, undef, 0.01) until $stopping;
		$SIG{TERM}="DEFAULT";
		open F, ">saving"; close F;
		sleep 2;
		open F, ">saved"; close F;
		exit
	}
	sleep while 1;'`, unix.SYS_PRCTL, unix.PR_SET_DUMPABLE))
	s.Devices = []contract.Device{{Platform: "xpu", Selector: "0"}}
	p := start(t, New(Config{}), s)
	waitDetached(t, s.Dirs.Work, "child")
	if err := p.Terminate(); err != nil {
		t.Fatal(err)
	}
	if exit := waitExitOf(t, p, 10*time.Second); exit.Code != 7 || exit.Cause != nil {
		t.Fatalf("cooperative stop: %+v", exit)
	}
	if _, err := os.Stat(filepath.Join(s.Dirs.Work, "saved")); err != nil {
		t.Fatalf("detached child's save was interrupted: %v", err)
	}
}

func waitDetached(t *testing.T, dir, name string) {
	t.Helper()
	var child []int
	waitFor(t, name+" detached child ready", func() bool {
		child = readPids(t, filepath.Join(dir, name+"-ready"))
		return len(child) == 1
	})
	fd, err := unix.PidfdOpen(child[0], 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// Unblock only this child on a failed assertion.
		unix.PidfdSendSignal(fd, unix.SIGTERM, nil, 0)
		unix.Close(fd)
	})
}

// Both main and a sidecar wait for their detached children to save.
// No process can time out and make a missed signal look successful.
func TestXPUExplicitStopReachesDetachedChild(t *testing.T) {
	s := spec(t, `
exec perl -e 'use POSIX;
	my $name = $ENV{ROLE};
	my $child;
	$SIG{TERM}=sub {
		waitpid($child, 0);
		exit 1 unless -e "$name-saved";
		open F, ">$name-finished"; close F;
		exit 7
	};
	$child=fork();
	if ($child==0) {
		POSIX::setsid() >= 0 or die "setsid: $!";
		$SIG{TERM}=sub { open F, ">$name-saved"; close F; exit };
		open F, ">$name-ready"; print F "$$"; close F;
	}
	sleep while 1;'`)
	s.Env["ROLE"] = "main"
	s.Sidecars = []contract.Sidecar{{Name: "helper", Command: s.Command, Env: map[string]string{"ROLE": "helper"}}}
	s.Devices = []contract.Device{{Platform: "xpu", Selector: "0"}}
	p := start(t, New(Config{}), s)
	names := []string{"main", "helper"}
	for _, name := range names {
		waitDetached(t, s.Dirs.Work, name)
	}
	if err := p.Terminate(); err != nil {
		t.Fatal(err)
	}
	if exit := waitExitOf(t, p, 5*time.Second); exit.Code != 7 || exit.Cause != nil {
		t.Fatalf("cooperative stop: %+v", exit)
	}
	for _, name := range names {
		if _, err := os.Stat(filepath.Join(s.Dirs.Work, name+"-finished")); err != nil {
			t.Errorf("%s did not observe its child saving: %v", name, err)
		}
	}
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
