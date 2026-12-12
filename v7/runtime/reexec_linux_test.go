package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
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
	g := &cgroupGroup{path: p.Dirs.Work}
	if err := os.WriteFile(filepath.Join(g.path, "cgroup.events"), []byte("populated 0\n"), 0600); err != nil {
		return nil, nil, err
	}
	return g, &syscall.SysProcAttr{Setsid: true}, g.pin()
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

// Model a stale custody record after a replacement session leader has
// itself exited. Only its child still carries the numeric SID.
func TestSessionMissingLeaderRetainsCustody(t *testing.T) {
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	cmd := exec.Command("sh", "-c", "cat <&3 >/dev/null 2>&1 & echo $!")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.ExtraFiles = []*os.File{reader}
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	var child int
	if _, err := fmt.Sscan(string(out), &child); err != nil {
		t.Fatal(err)
	}
	s := spec(t, "true")
	p, err := buildPlan(s, Config{}, "/bin/true", func(bool) bool { return false })
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(p)
	if err := os.WriteFile(planPath(s.Dirs.Root), data, 0600); err != nil {
		t.Fatal(err)
	}
	sid := cmd.Process.Pid
	c := contract.Custody{Ref: s.Ref, Leader: sid, Birth: "old", Group: fmt.Sprintf("session:%d", sid), Dirs: s.Dirs}
	r := New(Config{}).(*Runner)
	if r.Exited(c) {
		t.Fatal("released an ambiguous session")
	}
	stamp := filepath.Join(s.Dirs.Root, ".myce-legacy-boot")
	if _, err := os.Stat(stamp); !os.IsNotExist(err) {
		t.Fatalf("read-only maintenance wrote the boot fence: %v", err)
	}
	if r.RecoveredPreparationExited(c) {
		t.Fatal("replay released an ambiguous preparation")
	}
	if _, err := os.Stat(stamp); err != nil {
		t.Fatalf("preparation replay did not record its boot: %v", err)
	}
	proc, err := r.Adopt(t.Context(), c, nil, 0)
	var failure *contract.CauseError
	if proc != nil || !errors.As(err, &failure) || failure.Cause.Code != "custody_unresolved" {
		t.Fatalf("adopted a leaderless session: %v", err)
	}
	if !alive(child) {
		t.Fatal("signalled another session's child")
	}
	data, err = os.ReadFile(stamp)
	if err != nil || r.Exited(c) {
		t.Fatalf("legacy adoption lost its boot fence: %v", err)
	}
	boot, err := bootID()
	if err != nil {
		t.Fatal(err)
	}
	prior := strings.Replace(string(data), boot, "00000000-0000-0000-0000-000000000000", 1)
	if err := os.WriteFile(stamp, []byte(prior), 0600); err != nil || !r.Exited(c) {
		t.Fatalf("previous boot retained a legacy session: %v", err)
	}
}

func TestSidecarPGIDReservedUntilLastSignal(t *testing.T) {
	s := spec(t, `trap "touch term" TERM; touch ready; while [ ! -f finish ]; do sleep .02; done`)
	s.Isolation = "unsandboxed"
	s.Sidecars = []contract.Sidecar{{Name: "early", Command: []string{"sh", "-c",
		`echo $$ > sidecar; while [ ! -f ready ]; do sleep .02; done; exit 1`}}}
	p := start(t, New(Config{}), s)
	waitFor(t, "main received sidecar failure", func() bool {
		_, err := os.Stat(filepath.Join(s.Dirs.Work, "term"))
		return err == nil
	})
	pids := readPids(t, filepath.Join(s.Dirs.Work, "sidecar"))
	if len(pids) != 1 {
		t.Fatal("missing sidecar PID")
	}
	if f, err := statFields(pids[0]); err != nil || f[0] != "Z" {
		t.Errorf("launcher released the PGID before main exited: %v %v", f, err)
	}
	if err := os.WriteFile(filepath.Join(s.Dirs.Work, "finish"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if exit := waitExitOf(t, p, 10*time.Second); exit.Cause == nil || exit.Cause.Code != faultSidecar {
		t.Fatalf("sidecar failure lost: %+v", exit)
	}
}

type changedMembership struct {
	cgroupGroup
	pid int
}

func (g *changedMembership) members() ([]int, error) {
	pid := g.pid
	g.pid = 0
	if pid == 0 {
		return nil, nil
	}
	return []int{pid}, nil
}

func TestXPUCleanupRechecksCgroupAfterPin(t *testing.T) {
	g := &changedMembership{pid: unrelatedSession(t)}
	sent := deviceStops{}
	defer sent.close()
	if err := waitForDeviceExit(g, sent); err != nil {
		t.Fatal(err)
	}
}

func TestUnavailablePidfdRefusesLaunchAndAdoption(t *testing.T) {
	h := linuxHost{enforcer: "landlock", probePidfd: func() error { return syscall.ENOSYS }}
	r := &Runner{}
	r.once.Do(func() { r.host = h })
	s := spec(t, "true")
	s.Record = func(contract.Custody) error {
		t.Fatal("took custody without pidfd support")
		return nil
	}
	_, err := r.Start(t.Context(), s)
	var failure *contract.CauseError
	if !errors.Is(err, syscall.ENOSYS) || !errors.As(err, &failure) || failure.Cause.Code != launchUnavailable {
		t.Fatalf("launch refusal: %v", err)
	}
	_, err = h.openGroup(contract.Custody{}, &plan{}, false)
	if !errors.Is(err, syscall.ENOSYS) || !errors.As(err, &failure) || failure.Cause.Code != "custody_unresolved" {
		t.Fatalf("adoption refusal: %v", err)
	}
}

type failedControls struct{ group }

func (failedControls) freeze() error   { return syscall.EPERM }
func (failedControls) thaw(bool) error { return syscall.EPERM }
func (failedControls) kill() error     { return syscall.EPERM }

func TestSessionControlFailureRetainsCustody(t *testing.T) {
	g := failedControls{&reaperGroup{rebooted: true}}
	p := newProcess(linuxHost{}, &plan{Dirs: spec(t, "true").Dirs}, g, 1, "birth")
	defer close(p.gone)
	for _, err := range []error{p.Freeze(), p.Thaw(false), p.Kill()} {
		var failure *contract.CauseError
		if !errors.Is(err, syscall.EPERM) || !errors.As(err, &failure) || failure.Cause.Code != "custody_unresolved" || p.CustodyIssue() != contract.CustodyControlFailed {
			t.Fatalf("process control failure lost: %v", err)
		}
	}
	if _, err := p.Reading(); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("lost control failure: %v", err)
	}
	select {
	case <-p.finished:
		t.Fatal("released custody on control failure")
	default:
	}
}

// A stale listing claims that another session's process is a child of
// this parent. Only an edge verified after pinning can authorize delivery.
func TestParentReuseCannotAuthorizeChild(t *testing.T) {
	parent, foreign := unrelatedSession(t), unrelatedSession(t)
	fd, err := unix.PidfdOpen(parent, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	err = visitChildren(parent, fd, map[int]bool{foreign: true}, func(pid, fd int) error {
		t.Fatal("stale parent number authorized an unrelated child")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

type transientCleanup struct {
	cgroupGroup
	failed chan struct{}
	retry  chan struct{}
}

func (g *transientCleanup) kill() error {
	select {
	case <-g.failed:
		<-g.retry
		return nil
	default:
		close(g.failed)
		return syscall.EAGAIN
	}
}

func TestWatcherResumesAfterTransientCleanup(t *testing.T) {
	g := &transientCleanup{cgroupGroup: cgroupGroup{path: t.TempDir()}, failed: make(chan struct{}), retry: make(chan struct{})}
	p := newProcess(linuxHost{}, &plan{Dirs: spec(t, "true").Dirs}, g, 1, "birth")
	if err := g.pin(); err != nil {
		t.Fatal(err)
	}
	go p.watch(func() error { return nil })
	<-g.failed
	waitFor(t, "cleanup failure retained", func() bool {
		_, err := p.Reading()
		return errors.Is(err, syscall.EAGAIN)
	})
	select {
	case <-p.finished:
		t.Fatal("released before proving exit")
	default:
	}
	if p.CustodyIssue() != contract.CustodyCleanupFailed {
		t.Error("missing typed cleanup failure")
	}
	close(g.retry)
	waitExitOf(t, p, 3*time.Second)
}

func TestAdoptCannotForgetDetachedOrphan(t *testing.T) {
	s := spec(t, `perl -e 'use POSIX; if (fork()==0) {
		POSIX::setsid() >= 0 or die $!;
		close STDOUT; close STDERR;
		open F, ">orphan"; print F "$$\n"; close F;
		for (1..1500) { exit if -f "release"; select(undef, undef, undef, .01) }
	}'
	exec sleep 15`)
	s.Isolation = "unsandboxed"
	r := New(Config{}).(*Runner)
	proc := start(t, r, s)
	c := proc.Custody()
	path := filepath.Join(s.Dirs.Work, "orphan")
	waitFor(t, "detached child", func() bool { return len(readPids(t, path)) == 1 })
	child := readPids(t, path)[0]
	defer func() {
		if err := os.WriteFile(filepath.Join(s.Dirs.Work, "release"), nil, 0600); err != nil {
			t.Error(err)
			return
		}
		waitFor(t, "fixture child exits", func() bool { return !alive(child) })
	}()
	if err := syscall.Kill(c.Leader, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "launcher exited after supervisor", func() bool {
		return syscall.Kill(-c.Leader, 0) == syscall.ESRCH
	})
	if !alive(child) {
		t.Fatal("fixture lost its detached child")
	}
	if r.Exited(c) {
		t.Error("empty session released a live detached child")
	}
	adopted, err := r.Adopt(t.Context(), c, nil, 0)
	var failure *contract.CauseError
	if adopted != nil || !errors.As(err, &failure) || failure.Cause.Code != "custody_unresolved" {
		t.Fatalf("fresh adoption forgot its detached child: %v", err)
	}
}

func TestCgroupControlStaysOnPinnedLeaf(t *testing.T) {
	slice := t.TempDir()
	p := &plan{Ref: contract.AttemptRef{Job: "job", Attempt: 1}, KernelGroup: true, Dirs: spec(t, "true").Dirs}
	g, err := newCgroup(slice, p)
	if err != nil {
		t.Fatal(err)
	}
	defer g.close()
	c := contract.Custody{Ref: p.Ref, Group: g.id(), Dirs: p.Dirs}
	first := g.path + "-retired"
	if err := os.WriteFile(filepath.Join(g.path, "cgroup.events"), []byte("populated 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(g.path, first); err != nil {
		t.Fatal(err)
	}
	h := linuxHost{slice: slice}
	if _, err := h.openGroup(c, p, false); !errors.Is(err, errMissingLeaf) {
		t.Fatalf("missing path released without drain: %v", err)
	}
	if err := os.Mkdir(g.path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(g.path, "cgroup.events"), []byte("populated 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := g.kill(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(first, "cgroup.kill")); err != nil {
		t.Fatal("original leaf did not receive the stop")
	}
	if _, err := h.openGroup(c, p, false); !errors.Is(err, errMissingLeaf) {
		t.Fatal("adopted the replacement leaf")
	}
	p.Cgroup = ""
	c.Group = "cgroup:" + g.path
	legacy, err := h.openGroup(c, p, false)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.close()
	for _, err := range []error{legacy.freeze(), legacy.thaw(false), legacy.kill()} {
		if !errors.Is(err, errLegacyOwnership) {
			t.Fatalf("legacy control of a populated replacement: %v", err)
		}
	}
	if pids, err := legacy.members(); len(pids) != 0 || !errors.Is(err, errLegacyOwnership) {
		t.Fatalf("unverified leaf supplied signal targets: %v, %v", pids, err)
	}
	if _, err := os.Stat(filepath.Join(g.path, "cgroup.kill")); !os.IsNotExist(err) {
		t.Fatal("replacement received a stop")
	}
}

func TestReaperRetriesUnverifiedStop(t *testing.T) {
	s := spec(t, "trap 'exit 7' TERM; touch ready; while true; do sleep .05; done")
	p := start(t, New(Config{}), s).(*process)
	waitFor(t, "trap installed", func() bool { _, err := os.Stat(filepath.Join(s.Dirs.Work, "ready")); return err == nil })
	lock := reaperLock(s.Dirs.Root, p.plan.Reaper)
	if err := os.Rename(lock, lock+".held"); err != nil {
		t.Fatal(err)
	}
	if err := p.Terminate(); err == nil || p.LiveTree() || p.CustodyIssue() != contract.CustodyControlFailed {
		t.Fatalf("unverified stop: %v, %s", err, p.CustodyIssue())
	}
	if err := os.Rename(lock+".held", lock); err != nil {
		t.Fatal(err)
	}
	if exit := waitExitOf(t, p, 5*time.Second); exit.Code != 7 || p.CustodyIssue() != "" {
		t.Fatalf("recovered stop exit=%+v issue=%s", exit, p.CustodyIssue())
	}
}

func TestReaperNeedsMatchingDrainOrNewBoot(t *testing.T) {
	s := spec(t, "true")
	p := &plan{Dirs: s.Dirs}
	g, err := newReaper(p)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(exitRecord{Drained: "an earlier step", At: time.Now()})
	if err := os.WriteFile(exitPath(g.root), data, 0600); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(g.receipt(), errMissingDrain) {
		t.Fatal("accepted a stale receipt")
	}
	p.Reaper = "00000000-0000-0000-0000-000000000000.previous"
	adopted, err := openReaper(contract.Custody{Dirs: s.Dirs, Group: "reaper:" + p.Reaper}, p)
	if err != nil || adopted.receipt() != nil {
		t.Fatalf("previous boot retained: %v", err)
	}
}

func TestCgroupReceiptSurvivesRemoval(t *testing.T) {
	s := spec(t, "true")
	p := &plan{Ref: s.Ref, Dirs: s.Dirs, KernelGroup: true}
	h := linuxHost{slice: t.TempDir()}
	g, err := newCgroup(h.slice, p)
	if err != nil {
		t.Fatal(err)
	}
	c := contract.Custody{Ref: s.Ref, Group: g.id(), Dirs: s.Dirs}
	if err := os.WriteFile(filepath.Join(g.path, "cgroup.events"), []byte("populated 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	g.close()
	// The file fixture has ordinary files in place of kernel attributes.
	if err := os.Rename(g.path, g.path+".gone"); err != nil {
		t.Fatal(err)
	}
	opened, err := h.openGroup(c, p, false)
	if err != nil {
		t.Fatal(err)
	}
	defer opened.close()
	if members, err := opened.members(); err != nil || len(members) != 0 {
		t.Fatalf("lost exact empty receipt: %v, %v", members, err)
	}
	p.Reaper = "different containment"
	if _, err := h.openGroup(c, p, false); err == nil {
		t.Fatal("mixed containment records allowed adoption")
	}
}

func TestLegacyObservationCannotSignalAnotherChild(t *testing.T) {
	s := spec(t, "true")
	p, err := buildPlan(s, Config{}, "/bin/true", func(bool) bool { return false })
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(p)
	if err := os.WriteFile(planPath(s.Dirs.Root), data, 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("sh", "-c", "read line")
	input, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	birth, err := birthOf(cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	c := contract.Custody{Ref: s.Ref, Leader: cmd.Process.Pid, Birth: birth, Group: fmt.Sprintf("session:%d", cmd.Process.Pid), Dirs: s.Dirs}
	proc, err := New(Config{}).Adopt(t.Context(), c, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := proc.Terminate(); !errors.Is(err, errLegacyOwnership) || proc.(*process).CustodyIssue() != contract.CustodyLegacyUnverified {
		t.Errorf("unverified legacy control: %v", err)
	}
	data, _ = json.Marshal(exitRecord{Code: 7, At: time.Now()})
	if err := writeFileAtomic(exitPath(s.Dirs.Root), data); err != nil {
		t.Fatal(err)
	}
	if _, err := fmt.Fprintln(input, "finished"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("unrelated child was signalled: %v", err)
	}
	if exit := waitExitOf(t, proc, 3*time.Second); exit.Code != 7 || exit.Cause != nil {
		t.Fatalf("lost the recorded legacy result: %+v", exit)
	}
}

func TestDrainReceiptReplacesPendingInode(t *testing.T) {
	path := exitPath(t.TempDir())
	f, err := reserveRecord(path)
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := json.Marshal(exitRecord{At: time.Now(), Drained: "generation"})
	if err := publishRecord(f, path, writeReserved(f, data)); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(path)
	if err != nil || os.SameFile(before, after) {
		t.Fatalf("overwrote pending record: %v", err)
	}
}
