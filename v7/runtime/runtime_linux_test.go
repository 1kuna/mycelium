package runtime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

func TestCgroupResourceLimits(t *testing.T) {
	root := t.TempDir()
	parent := filepath.Join(root, "parent")
	worker := filepath.Join(parent, "worker")
	if err := os.MkdirAll(worker, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(group, file, value string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(group, file), []byte(value), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(wantRAM uint64, wantCPU float64) {
		t.Helper()
		if ram, cpu := cgroupResourceLimits(root, worker, 32<<30, 16); ram != wantRAM || cpu != wantCPU {
			t.Fatalf("limits = %d bytes, %g cores, want %d bytes, %g cores", ram, cpu, wantRAM, wantCPU)
		}
	}
	write(worker, "memory.max", "max\n")
	write(worker, "cpu.max", "max 100000\n")
	check(32<<30, 16)
	write(parent, "memory.max", "8589934592\n")
	write(parent, "cpu.max", "200000 100000\n")
	check(8<<30, 2)
	write(worker, "cpu.max", "150000 100000\n")
	check(8<<30, 1.5)
}

func TestLaunchCheckCancelsWaitingForSystemctl(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "systemctl"), []byte("#!/bin/sh\nexec /bin/sleep 4\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	r := &Runner{cfg: Config{Slice: "myce-worker.service"}}
	start := time.Now()
	if err := r.CheckLaunch(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CheckLaunch: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("cancel waited %s for systemctl", elapsed)
	}
}

func coreCookie(pid int) (uint64, error) {
	var cookie uint64
	err := unix.Prctl(unix.PR_SCHED_CORE, unix.PR_SCHED_CORE_GET, uintptr(pid), unix.PR_SCHED_CORE_SCOPE_THREAD, uintptr(unsafe.Pointer(&cookie)))
	return cookie, err
}

func TestProductionCoreSchedulingCookie(t *testing.T) {
	base, err := coreCookie(0)
	if err != nil {
		t.Skipf("core scheduling unavailable: %v", err)
	}
	seen := map[uint64]bool{0: true, base: true}
	for _, production := range []bool{true, true, false} {
		s := spec(t, "echo $$ > main.pid; exec sleep 30")
		s.Production = production
		s.Sidecars = []contract.Sidecar{{Name: "helper", Command: []string{"/bin/sh", "-c", "echo $$ > side.pid; exec sleep 30"}}}
		data, err := json.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
		exe, _ := os.Executable()
		cmd := exec.Command(exe)
		// The worker's Linux runner marks itself nondumpable before
		// starting the supervisor.
		cmd.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=worker", "RUNTIME_TEST_SPEC="+string(data), "RUNTIME_TEST_SLICE="+testSlice())
		out, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		var c contract.Custody
		if err := json.Unmarshal(out, &c); err != nil {
			t.Fatal(err)
		}
		proc, err := New(Config{Slice: testSlice()}).Adopt(t.Context(), c, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { proc.Kill(); waitExitOf(t, proc) })
		// Without environment attachment, the worker can report custody
		// before the supervisor has initialized its core cookie.
		names := [...]string{"main.pid", "side.pid"}
		var pids [len(names)]int
		for i, name := range names {
			waitFor(t, name, func() bool {
				b, _ := os.ReadFile(filepath.Join(s.Dirs.Work, name))
				pids[i], _ = strconv.Atoi(strings.TrimSpace(string(b)))
				return pids[i] > 0
			})
		}
		before, err := coreCookie(c.Leader)
		if err != nil {
			t.Fatal(err)
		}
		if production && seen[before] || !production && before != base {
			t.Fatalf("production=%t cookie=%d, used=%v", production, before, seen)
		}
		seen[before] = true
		threads, err := os.ReadDir(fmt.Sprintf("/proc/%d/task", c.Leader))
		if err != nil {
			t.Fatal(err)
		}
		for _, thread := range threads {
			tid, err := strconv.Atoi(thread.Name())
			if err != nil {
				t.Fatal(err)
			}
			if got, err := coreCookie(tid); err != unix.ESRCH && (err != nil || got != before) {
				t.Fatalf("supervisor thread %d: cookie %d, %v, want %d", tid, got, err, before)
			}
		}
		for i, pid := range pids {
			if got, err := coreCookie(pid); err != nil || got != before {
				t.Fatalf("%s after adoption: %d, %v, want %d", names[i], got, err, before)
			}
		}
	}
}

func TestSupervisorExecutableRecoversAfterWriterCloses(t *testing.T) {
	body, err := os.ReadFile("/bin/true")
	if err != nil {
		t.Fatal(err)
	}
	exe := filepath.Join(t.TempDir(), "supervisor")
	if err := os.WriteFile(exe, body, 0700); err != nil {
		t.Fatal(err)
	}
	writer, err := os.OpenFile(exe, os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	cmd := exec.CommandContext(t.Context(), exe)
	_, _, _, _, err = startSupervisorCommand(cmd, nil, nil, os.Pipe)
	var failure *contract.CauseError
	if cmd.Process != nil || !errors.Is(err, syscall.ETXTBSY) || !errors.As(err, &failure) ||
		failure.Cause.Code != contract.CauseSupervisorExecutableBusy {
		t.Fatalf("expected a pre-custody sharing conflict: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := exec.CommandContext(t.Context(), exe).Run(); err != nil {
		t.Fatalf("execute after the writer released the file: %v", err)
	}
}

func TestCgroupKillConfirmsConcurrentRemoval(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.ENODEV, syscall.EACCES} {
		t.Run(errno.Error(), func(t *testing.T) {
			scans := 0
			err := waitCgroupEmpty(func(file string) (map[string]uint64, error) {
				if scans == 0 {
					return map[string]uint64{"populated": 1}, nil
				}
				return nil, &os.PathError{Op: "read", Path: file, Err: errno}
			}, func() error {
				scans++
				return nil
			})
			if scans != 1 {
				t.Fatalf("checked for a stalled drain %d times, want 1", scans)
			}
			if errno == syscall.ENODEV && err != nil {
				t.Fatalf("removed cgroup should prove exit: %v", err)
			}
			if errno == syscall.EACCES && !errors.Is(err, errno) {
				t.Fatalf("unreadable cgroup should retain custody: %v", err)
			}
		})
	}
}

func TestCgroupKillReportsBlockedDrain(t *testing.T) {
	for _, state := range []string{"D", "R"} {
		t.Run(state, func(t *testing.T) {
			g := &cgroupGroup{path: t.TempDir()}
			events := filepath.Join(g.path, "cgroup.events")
			write := func(path, content string) {
				t.Helper()
				if err := os.WriteFile(path, []byte(content), 0600); err != nil {
					t.Fatal(err)
				}
			}
			write(events, "populated 1\n")
			write(filepath.Join(g.path, "cgroup.threads"), "42\n")
			var scans int
			began := time.Now()
			err := g.waitKilled(func(tid int) ([]string, error) {
				if tid != 42 {
					t.Fatalf("unexpected cgroup thread %d", tid)
				}
				scans++
				if scans == 3 && state == "R" {
					write(events, "populated 0\n")
				}
				fields := make([]string, 20)
				fields[0], fields[19] = state, "123"
				return fields, nil
			})
			if state == "D" && (!errors.Is(err, errDrainBlocked) || time.Since(began) < drainPatience) {
				t.Fatalf("unchanged blocked threads: %d scans, error %v", scans, err)
			}
			if state == "R" && (err != nil || scans != 3) {
				t.Fatalf("runnable thread should reach actual exit: %d scans, error %v", scans, err)
			}
		})
	}
}

// A stop reads every process of a tree while they exit. One that exits
// between the open and the read must count as gone, or the stop gives up with
// the rest of the tree suspended.
func TestStatOfProcessThatExitsBeforeTheRead(t *testing.T) {
	cmd := exec.Command("sleep", "300")
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	stat, err := os.Open(fmt.Sprintf("/proc/%d/stat", cmd.Process.Pid))
	if err != nil {
		t.Fatal(err)
	}
	defer stat.Close()
	// This path opens the same file even after the process is gone.
	path := fmt.Sprintf("/proc/self/fd/%d", stat.Fd())
	if _, err := readStat(path); err != nil {
		t.Fatal(err)
	}
	cmd.Process.Kill()
	cmd.Wait()
	if _, err := readStat(path); err != syscall.ESRCH {
		t.Fatalf("a process that exited before the read: %v", err)
	}
}

func TestDRMMemoryCountsClientsPerCard(t *testing.T) {
	proc := t.TempDir()
	for _, dir := range []string{"fd", "fdinfo"} {
		if err := os.Mkdir(filepath.Join(proc, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for fd, target := range []string{"/dev/dri/card0", "/alias", "", "pipe:[123]", "socket:[123]", "anon_inode:[eventpoll]"} {
		name := strconv.Itoa(fd)
		if target != "" {
			if err := os.Symlink(target, filepath.Join(proc, "fd", name)); err != nil {
				t.Fatal(err)
			}
		}
		path := filepath.Join(proc, "fdinfo", name)
		if fd >= 3 {
			// Opening any of these as fdinfo would fail the scan.
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
			continue
		}
		pci := "a"
		if fd == 2 {
			pci = "b"
		}
		data := "drm-pdev: " + pci + "\ndrm-client-id: 1\ndrm-resident-vram0: 2 KiB\ndrm-cycles-ccs:\t5\ndrm-total-cycles-ccs:\t900\ndrm-engine-capacity-ccs:\t2\n"
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	out := map[string]uint64{}
	work, err := drmUse(proc, map[string]string{"a": "first", "b": "second"}, out)
	if err != nil || out["first"] != 2048 || out["second"] != 2048 || work != 10 {
		t.Fatal(out, work, err)
	}
}

func TestLaunchRequiresKernelIsolation(t *testing.T) {
	r := &Runner{}
	r.once.Do(func() { r.host = linuxHost{} })
	for _, isolation := range []string{"", "unsandboxed", "sandboxed", "ci"} {
		s := spec(t, "touch ran")
		s.Isolation = isolation
		s.Record = func(contract.Custody) error {
			t.Fatal("took custody without a kernel boundary")
			return nil
		}
		_, err := r.Start(t.Context(), s)
		var failure *contract.CauseError
		if !errors.As(err, &failure) || failure.Cause.Class != "host" || failure.Cause.Code != "launch_unavailable" {
			t.Fatalf("isolation %q: %v", isolation, err)
		}
	}
}

// Linux refuses exec while a writer holds the executable open (ETXTBSY).
func TestBusyExecutableIsAHostFailure(t *testing.T) {
	for _, role := range []string{"command", "sidecar"} {
		t.Run(role, func(t *testing.T) {
			s := spec(t, "touch ran")
			if err := os.Mkdir(s.Dirs.Work, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(s.Dirs.Work, "tool")
			if err := os.WriteFile(path, []byte("#!/bin/sh\ntouch ran\n"), 0700); err != nil {
				t.Fatal(err)
			}
			writer, err := os.OpenFile(path, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer writer.Close()
			if role == "command" {
				s.Command = []string{path}
			} else {
				s.Sidecars = []contract.Sidecar{{Name: "helper", Command: []string{path}}}
			}
			r := New(Config{})
			var logs, replay logBuf
			s.Logs = &logs
			p := start(t, r, s)
			check := func(p contract.Process, output *logBuf) {
				t.Helper()
				exit := waitExitOf(t, p)
				c := exit.Cause
				if c == nil || c.Class != "host" || c.Code != "launch_busy" ||
					!strings.Contains(c.Reason, syscall.ETXTBSY.Error()) || strings.Contains(c.Reason, path) {
					t.Fatalf("busy %s: %+v", role, c)
				}
				if got := output.String(); got != "mycelium: "+c.Code+": "+c.Reason+"\n" {
					t.Fatalf("busy %s log %q", role, got)
				}
			}
			check(p, &logs)
			adopted, err := r.Adopt(t.Context(), p.Custody(), &replay, 0)
			if err != nil {
				t.Fatal(err)
			}
			check(adopted, &replay)
			record, err := os.ReadFile(exitPath(s.Dirs.Root))
			if err != nil || !bytes.Contains(record, []byte(path)) {
				t.Fatalf("private exit record lost the executable diagnostic: %v", err)
			}
			if _, err := os.Stat(filepath.Join(s.Dirs.Work, "ran")); !os.IsNotExist(err) {
				t.Fatalf("command ran despite a busy %s: %v", role, err)
			}
		})
	}
}

func TestIsolatedBuildSetupDiagnosticsStayLocal(t *testing.T) {
	for _, setupFails := range []bool{true, false} {
		t.Run(strconv.FormatBool(setupFails), func(t *testing.T) {
			root := t.TempDir()
			exe, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			tool := filepath.Join(root, "fixture-confiner")
			script := "#!/bin/sh\nwhile [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n"
			if setupFails {
				script = "#!/bin/sh\nprintf 'fixture bind denied\\n%02000dignored-tail\\n' 0 >&2\nexit 125\n"
			}
			if err := os.WriteFile(tool, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			p := plan{Exe: exe, Dirs: contract.AttemptDirs{Root: root},
				Members: []member{{Dir: root, Argv: []string{"/bin/sh", "-c", "printf 'fixture installer stderr' >&2; exit 1"}}},
				Policy:  policy{IsolatedBuild: true, Enforcer: "bwrap", Tool: tool}}
			data, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			path := planPath(root)
			if err := os.WriteFile(path, data, 0600); err != nil {
				t.Fatal(err)
			}
			exit, err := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
			if err != nil {
				t.Fatal(err)
			}
			defer exit.Close()
			var stdout, stderr bytes.Buffer
			cmd := exec.CommandContext(t.Context(), exe, childArg, "supervise", path)
			cmd.ExtraFiles, cmd.Stdin = []*os.File{exit}, strings.NewReader(goAhead)
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			if err := cmd.Run(); err == nil {
				t.Fatal("fixture must fail")
			}
			if setupFails {
				if !strings.Contains(stderr.String(), "fixture bind denied") || stderr.Len() > 1200 || stdout.Len() != 0 {
					t.Fatalf("wanted bounded setup stderr in the local log only, got stderr length %d and stdout %q", stderr.Len(), &stdout)
				}
			} else if stderr.Len() != 0 || stdout.String() != "fixture installer stderr" {
				t.Fatalf("installer output must stay in its own stream: stdout %q, stderr %q", &stdout, &stderr)
			}
		})
	}
}

func TestPriorBootBuildRequiresEmptyKernelGroup(t *testing.T) {
	owner := unix.Stat_t{Gid: uint32(os.Getegid()), Mode: unix.S_IFREG | 0640, Nlink: 1}
	if !operatorProof(owner) {
		t.Fatal("rejected a private operator attestation")
	}
	owner.Uid = 1000
	if operatorProof(owner) {
		t.Fatal("accepted an installer-owned attestation")
	}
	owner.Uid, owner.Mode = 0, unix.S_IFREG|0660
	if operatorProof(owner) {
		t.Fatal("accepted an installer-writable attestation")
	}
	groups, root := t.TempDir(), t.TempDir()
	grant := time.Now().Add(-time.Minute)
	step := filepath.Join(root, ".myce-build-step.json")
	if err := os.WriteFile(step, nil, 0600); err != nil {
		t.Fatal(err)
	}
	p := plan{Ref: contract.AttemptRef{Job: "env-ABCD1234"}, Dirs: contract.AttemptDirs{Root: root, Work: root}, KernelGroup: true}
	writePlan := func() {
		t.Helper()
		b, err := json.Marshal(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(planPath(root), b, 0600); err != nil {
			t.Fatal(err)
		}
	}
	writePlan()
	r := &Runner{}
	var proof []byte
	boot := time.Now().Add(time.Minute)
	check := func(want bool) {
		t.Helper()
		if got := r.priorBuildExited(t.Context(), groups, step, grant, boot, proof); got != want {
			t.Fatalf("exit proof = %v, want %v", got, want)
		}
	}
	check(false)
	id, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if err != nil {
		t.Fatal(err)
	}
	attest := func(bootID string) {
		t.Helper()
		data, err := os.ReadFile(planPath(root))
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(map[string]any{
			"boot_id": bootID, "granted": grant, "step": step, "plan_sha256": fmt.Sprintf("%x", sha256.Sum256(data)),
		})
		if err != nil {
			t.Fatal(err)
		}
		proof = raw
	}
	attest("different-boot")
	check(false)
	attest(strings.TrimSpace(string(id)))
	check(true)
	if r.priorBuildExited(t.Context(), groups, step, grant, grant.Add(time.Second), proof) {
		t.Fatal("accepted a same-boot journal")
	}
	group := filepath.Join(groups, "old-slice", attemptCgroup(p.Ref))
	if err := os.MkdirAll(group, 0700); err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"1", "unknown", "0"} {
		if err := os.WriteFile(filepath.Join(group, "cgroup.events"), []byte("populated "+state+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		check(state == "0")
	}
	other := filepath.Join(groups, "attempt-env-unattributed-0")
	if err := os.Mkdir(other, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(other, "cgroup.events"), []byte("populated 1\n"), 0600); err != nil {
		t.Fatal(err)
	}
	check(false)
	if err := os.RemoveAll(other); err != nil {
		t.Fatal(err)
	}
	p.KernelGroup = false
	writePlan()
	check(false)
	attest(strings.TrimSpace(string(id)))
	check(false)
	p.KernelGroup = true
	p.Dirs.Root = t.TempDir()
	writePlan()
	attest(strings.TrimSpace(string(id)))
	check(false)
	p.Dirs.Root = root
	checkLayout := func(isolated bool, work string, want bool) {
		t.Helper()
		p.Policy.IsolatedBuild, p.Dirs.Work = isolated, work
		writePlan()
		attest(strings.TrimSpace(string(id)))
		check(want)
	}
	wheel := filepath.Join(root, "work", "build")
	checkLayout(false, wheel, false)
	checkLayout(true, root, false)
	checkLayout(true, filepath.Dir(wheel), false)
	checkLayout(true, wheel, true)
	for _, work := range []string{filepath.Join(root, "main-extension-cache"), filepath.Join(root, "envs-v2", "key", ".myce-extension", "example@1")} {
		p.Members = []member{{Dir: work, Env: []string{contract.EnvExtensionCache + "=" + work}}}
		checkLayout(false, work, true)
		checkLayout(false, work+"-other", false)
	}
	outside := t.TempDir()
	p.Members = []member{{Dir: outside, Env: []string{contract.EnvExtensionCache + "=" + outside}}}
	checkLayout(false, outside, false)
	p.Members = nil
	checkLayout(false, root, true)
	if err := os.WriteFile(step, []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	check(false)
}

func TestAttemptInheritsOOMScore(t *testing.T) {
	const own = "/proc/self/oom_score_adj"
	before, err := os.ReadFile(own)
	if err != nil {
		t.Fatal(err)
	}
	for _, score := range []int{500, 1000, 0} {
		t.Run(strconv.Itoa(score), func(t *testing.T) {
			want := strconv.Itoa(score)
			if score == 0 { // the worker's, but never the -1000 of a login over ssh, which only root or such a login can take
				if os.WriteFile(own, []byte("-1000"), 0) == nil {
					defer os.WriteFile(own, before, 0)
				} else {
					want = strings.TrimSpace(string(before))
				}
			}
			var logs logBuf
			s := spec(t, "cat /proc/self/oom_score_adj")
			s.OOMScoreAdj, s.Logs = score, &logs
			p := start(t, New(Config{}), s)
			if exit := waitExitOf(t, p); exit.Code != 0 || exit.Signaled {
				t.Fatalf("attempt exited %+v", exit)
			}
			if got := strings.TrimSpace(logs.String()); got != want {
				t.Fatalf("command inherited oom_score_adj %q, want %s", got, want)
			}
		})
	}
}

func TestCgroupOOMAttribution(t *testing.T) {
	const limit = 64 << 20
	for _, tc := range []struct {
		name            string
		events          string
		killed, atLimit bool
		adopted         bool
	}{
		{"host victim", "oom 0\noom_kill 1\n", true, false, false},
		{"local allocation failure then host kill", "oom 1\noom_kill 1\noom_group_kill 0\n", true, false, false},
		{"attempt cap", "oom 1\noom_kill 1\noom_group_kill 1\n", true, true, false},
		{"group event without a victim", "oom 1\noom_group_kill 1\n", true, false, false},
		{"allocation failed without a kill", "oom 1\noom_kill 0\n", false, false, false},
		{"cap without group counter", "oom 1\noom_kill 1\n", true, true, false},
		{"adopted cap", "oom 1\noom_kill 1\noom_group_kill 1\n", true, true, true},
		{"adopted host victim", "oom 0\noom_kill 1\noom_group_kill 1\n", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := &plan{Dirs: contract.AttemptDirs{Root: t.TempDir()}, MemoryLimit: limit}
			g := oomFixture(t, plan, tc.adopted)
			if err := os.WriteFile(filepath.Join(g.path, "memory.events"), []byte(tc.events), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(g.path, "memory.peak"), []byte(strconv.Itoa(limit)), 0600); err != nil {
				t.Fatal(err)
			}
			p := newProcess(nil, plan, g, 0, "")
			p.watch(func() error { return nil })
			exit := <-p.Done()
			if exit.OOM != tc.killed || exit.MemoryLimitHit != tc.atLimit || exit.RAMPeak != limit {
				t.Fatalf("exit %+v for events %q", exit, tc.events)
			}
		})
	}
}

// A release keeps new jobs in one of the worker's two units, and the release
// after or before it may keep them in the other.
func TestJobsOfEitherUnitAreAdopted(t *testing.T) {
	app := "/sys/fs/cgroup/app.slice/"
	for _, slice := range []string{app + "myce-worker.service", app + "myce-worker-jobs.service"} {
		h := linuxHost{probePidfd: func() error { return nil }, slice: slice}
		for path, want := range map[string]bool{
			app + "myce-worker.service/attempt-a-1":            true,
			app + "myce-worker-jobs.service/attempt-a-1/limit": true,
			app + "myce-worker.service":                        false,
			app + "myce-worker-jobs.service":                   false,
			app + "myce-queue.service/attempt-a-1":             false,
			app + "attempt-a-1":                                false,
		} {
			if _, err := h.openGroup(contract.Custody{Group: "cgroup:" + path}, &plan{}); (err == nil) != want {
				t.Errorf("a worker with its jobs in %s opens %s: %v, want %t", filepath.Base(slice), path, err, want)
			}
		}
	}
}

func oomFixture(t *testing.T, p *plan, adopted bool) *cgroupGroup {
	t.Helper()
	slice := t.TempDir()
	outer := filepath.Join(slice, attemptCgroup(p.Ref))
	if adopted {
		if err := os.Mkdir(outer, 0700); err != nil {
			t.Fatal(err)
		}
		c := contract.Custody{Group: "cgroup:" + outer}
		opened, err := (linuxHost{slice: slice}).openGroup(c, p)
		if err != nil {
			t.Fatal(err)
		}
		return opened.(*cgroupGroup)
	}
	g, err := (linuxHost{slice: slice}).newCgroup(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{outer, g.path} {
		// The fixture creates regular files where cgroupfs supplies controls.
		control := filepath.Join(dir, "memory.oom.group")
		if err := os.Chmod(control, 0600); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(control); err != nil || string(got) != "1" {
			t.Fatalf("missing group kill boundary at %s: %q, %v", dir, got, err)
		}
	}
	if filepath.Dir(g.path) != outer {
		t.Fatal("memory limit shares the host kill boundary")
	}
	return g
}

// The kernel takes whole numbers only, yet work keeps its rank down to a
// hundredth of the host. Production on every core gets the most there is.
func TestEveryRankGetsItsOwnShareOfTheProcessors(t *testing.T) {
	all := float64(goruntime.NumCPU())
	if got := cpuWeight(contract.Share("production", "low"), all); got != mostWeight {
		t.Errorf("production on every core has weight %d, not %d", got, mostWeight)
	}
	for _, cores := range []float64{all / 100, all / 30, all / 4, all} {
		last := mostWeight + 1
		for _, class := range []string{"production", "experiment"} {
			for _, priority := range []string{"urgent", "normal", "low"} {
				if got := cpuWeight(contract.Share(class, priority), cores); class == "experiment" && got >= last {
					t.Errorf("%s %s work on %v cores has weight %d, what it ranks under %d", class, priority, cores, got, last)
				} else {
					last = got
				}
			}
		}
	}
}

func TestSharesStayOnTheirCgroup(t *testing.T) {
	slice := t.TempDir()
	queue := filepath.Join(slice, "myce-queue.service")
	worker := filepath.Join(slice, workerLeaf)
	installed, jobs := filepath.Join(slice, "myce-worker.service"), filepath.Join(slice, "myce-worker-jobs.service")
	production := filepath.Join(slice, attemptCgroup(contract.AttemptRef{Job: "production", Attempt: 1}))
	install := filepath.Join(slice, attemptCgroup(contract.AttemptRef{Job: "env-build"}))
	leaf := filepath.Join(production, limitLeaf)
	// Jobs of an earlier release still run in this worker's own unit.
	mixed := filepath.Join(slice, "mixed.service")
	initial := "default 100"
	for _, group := range []string{slice, queue, worker, installed, filepath.Join(installed, workerLeaf), jobs, production, leaf, install, mixed, filepath.Join(mixed, workerLeaf), filepath.Join(mixed, "attempt-a-1")} {
		if err := os.MkdirAll(group, 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(group, "io.weight"), []byte(initial), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(group, "cpu.weight"), []byte("100"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := setQueueDiskWeight(queue, filepath.Base(queue)); err != nil {
		t.Fatal(err)
	}
	if err := setQueueDiskWeight(slice, filepath.Base(queue)); err != nil {
		t.Fatal(err)
	}
	preferWorker(slice, worker)
	preferWorker(slice, install)
	preferWorker(jobs, filepath.Join(installed, workerLeaf))
	if err := keepOldJobs(jobs, filepath.Join(installed, workerLeaf)); err != nil {
		t.Fatal(err)
	}
	if err := keepOldJobs(filepath.Join(slice, "mixed-jobs.service"), filepath.Join(mixed, workerLeaf)); err != nil {
		t.Fatal(err)
	}
	p := &process{g: &cgroupGroup{path: leaf}, plan: &plan{Cores: 2}}
	if err := p.SetShare(contract.Share("production", "urgent")); err != nil {
		t.Fatal(err)
	}
	if err := setShare(install, contract.Share("experiment", "normal"), 0); err != nil {
		t.Fatal(err)
	}
	for group, want := range map[string]string{
		slice: initial, queue: "default 1000", worker: "default 1000", installed: "default 1000", filepath.Join(installed, workerLeaf): initial, filepath.Join(mixed, workerLeaf): "default 1000", jobs: initial, production: "default 120", leaf: initial, install: "default 2",
	} {
		path := filepath.Join(group, "io.weight")
		if got, err := os.ReadFile(path); err != nil || string(got) != want {
			t.Fatalf("%s = %q, %v; want %q", path, got, err, want)
		}
	}
	for group, want := range map[string]int{
		slice: 100, queue: 100, worker: mostWeight, installed: 100, filepath.Join(installed, workerLeaf): 100, filepath.Join(mixed, workerLeaf): mostWeight, jobs: 100, production: cpuWeight(100, 2), leaf: 100, install: cpuWeight(2, 1),
	} {
		got, _ := os.ReadFile(filepath.Join(group, "cpu.weight"))
		if n, _ := strconv.Atoi(string(got)); n != want {
			t.Errorf("cpu.weight of %s = %q, want %d", group, got, want)
		}
	}
	withoutIO := t.TempDir()
	if err := setDiskWeight(withoutIO, 2); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(withoutIO, "io.weight")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("missing controller created a weight file: %v", err)
	}
}

func TestBuildVolumeCommandStartsInWeightedGroup(t *testing.T) {
	slice := testSlice()
	if slice == "" {
		t.Skip("needs a delegated cgroup v2 slice with io")
	}
	r := &Runner{cfg: Config{Slice: slice}}
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	slice = r.host.(linuxHost).slice
	if _, err := os.Stat(filepath.Join(slice, workerLeaf, "io.weight")); errors.Is(err, fs.ErrNotExist) {
		t.Skip("slice does not delegate io to its children")
	} else if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	cmd := exec.CommandContext(t.Context(), "cat", "/proc/self/cgroup")
	cmd.Stdout = &out
	if err := r.RunBuildVolumeCommand(cmd, contract.Share("experiment", "normal")); err != nil {
		t.Fatal(err)
	}
	group := filepath.Join(slice, "env-volume-io-2")
	if want := "0::" + strings.TrimPrefix(group, cgroupRoot); strings.TrimSpace(out.String()) != want {
		t.Fatalf("volume command cgroup = %q; want %q", out.String(), want)
	}
	data, err := os.ReadFile(filepath.Join(group, "io.weight"))
	if first, _, _ := strings.Cut(string(data), "\n"); err != nil || first != "default 2" {
		t.Fatalf("volume command io.weight = %q, %v", data, err)
	}
}

// A cgroup memory cap kills inside its attempt only: a sibling attempt and
// the worker keep running.
func TestCgroupCapKillsOnlyItsAttempt(t *testing.T) {
	slice := testSlice()
	if slice == "" {
		t.Skip("needs a delegated cgroup v2 slice: run under systemd-run --user --scope -p Delegate=yes with RUNTIME_TEST_SLICE=self")
	}
	r := New(Config{Slice: slice})
	sibling := start(t, r, spec(t, "sleep 30"))
	if c := sibling.Custody(); !strings.HasPrefix(c.Group, "cgroup:") {
		t.Fatalf("custody group %q", c.Group)
	}
	urgent := spec(t, "sleep 30")
	urgent.Share = contract.Share("test", "urgent")
	prod := spec(t, "sleep 30")
	prod.Share, prod.Background = contract.Share("production", "low"), true
	for p, want := range map[contract.Process]string{
		sibling: "default 1", start(t, r, urgent): "default 3", start(t, r, prod): "default 100",
	} {
		weight, err := os.ReadFile(filepath.Join(strings.TrimPrefix(p.Custody().Group, "cgroup:"), "io.weight"))
		if errors.Is(err, fs.ErrNotExist) {
			continue // the slice has no io controller
		}
		if first, _, _ := strings.Cut(string(weight), "\n"); err != nil || first != want {
			t.Fatalf("io.weight %q, %v; want %q", weight, err, want)
		}
	}
	hog := spec(t, `perl -e '$x = "a" x (256*1024*1024); sleep 30'`)
	hog.MemoryLimit = 64 << 20
	// The kill lands between samples; memory.peak still shows the charge.
	if e := waitExitOf(t, start(t, r, hog)); !e.OOM || !e.MemoryLimitHit || e.RAMPeak < hog.MemoryLimit/2 {
		t.Fatalf("exit %+v", e)
	}
	select {
	case e := <-sibling.Done():
		t.Fatalf("sibling ended: %+v", e)
	case <-time.After(200 * time.Millisecond):
	}
	if rd, err := sibling.Reading(); err != nil || !rd.Clean {
		t.Fatalf("sibling reading %+v %v", rd, err)
	}
}

// The Landlock path, used where namespaces are refused, enforces the same
// policy: the token is unreadable even inside a read root that is granted,
// sandboxed work writes only its folders and opens no network socket.
func TestLandlockConfinement(t *testing.T) {
	if landlockABI() < 1 {
		t.Skip("kernel has no Landlock")
	}
	secretDir := t.TempDir()
	token := secretDir + "/token"
	os.WriteFile(token, []byte("fleet-secret"), 0o600)
	os.WriteFile(secretDir+"/data", []byte("data-ok"), 0o600)
	exe, _ := os.Executable()
	r := &Runner{cfg: Config{Hide: []string{token}}}
	r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "landlock"} })
	// Package managers move files between folders (uv, pip): Landlock
	// refuses that unless the policy grants it (EXDEV).
	script := `cat ` + token + ` ` + secretDir + `/data; touch /var/tmp/landlock-escape-$$ && echo wrote-outside; perl -e 'use Socket; socket(S, PF_INET, SOCK_STREAM, 0) or die "socket denied\n"; print "socket ok\n"'; mkdir -p a b && echo x > a/f && perl -e 'rename("a/f", "b/f") or die "rename: $!\n"; print "moved-between-folders\n"'; echo done`
	for _, c := range []struct{ isolation, want, refuse string }{
		{"sandboxed", "socket denied", "wrote-outside"},
		{"unsandboxed", "socket ok", ""},
	} {
		t.Run(c.isolation, func(t *testing.T) {
			var logs logBuf
			s := spec(t, script)
			s.Isolation, s.Logs, s.ReadRoots = c.isolation, &logs, []string{secretDir}
			waitExitOf(t, start(t, r, s))
			out := logs.String()
			if strings.Contains(out, "fleet-secret") || !strings.Contains(out, "data-ok") || !strings.Contains(out, c.want) || !strings.Contains(out, "moved-between-folders") || !strings.Contains(out, "done") || c.refuse != "" && strings.Contains(out, c.refuse) {
				t.Fatalf("output %q", out)
			}
		})
	}
}

func TestBwrapSupervisorExitLeavesLauncherInControl(t *testing.T) {
	for _, tc := range []struct {
		sandbox, cooperative, dieWithParent bool
	}{
		{false, false, false},
		{true, false, true},
		{true, true, false},
	} {
		p := &plan{Policy: policy{Enforcer: "bwrap", Tool: "bwrap", Sandbox: tc.sandbox}}
		if tc.cooperative {
			p.Devices = []contract.Device{{Platform: "xpu"}}
		}
		args, err := confineArgv(p, []string{"launcher"})
		if err != nil || slices.Contains(args, "--die-with-parent") != tc.dieWithParent ||
			slices.Contains(args, "--unshare-pid") != tc.sandbox {
			t.Fatalf("supervisor exit policy %+v: %v, %v", tc, args, err)
		}
	}
}

// Under bubblewrap, dynamically linked programs start on merged-/usr hosts,
// where /bin and /lib64 are symlinks into /usr (seen: no sandboxed job could
// start, the loader was missing), and the hidden token stays unreadable
// inside a read grant.
func TestBwrapConfinement(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("bubblewrap cannot create namespaces here")
	}
	secretDir := t.TempDir()
	token := secretDir + "/token"
	os.WriteFile(token, []byte("fleet-secret"), 0o600)
	exe, _ := os.Executable()
	r := &Runner{cfg: Config{Hide: []string{token}}}
	r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "bwrap", tool: sandboxMode().tool} })
	var logs logBuf
	s := spec(t, `cat `+token+`; python3 -c 'print("python-ok")'; echo done`)
	s.Isolation, s.Logs, s.ReadRoots = "sandboxed", &logs, []string{secretDir}
	waitExitOf(t, start(t, r, s))
	if out := logs.String(); strings.Contains(out, "fleet-secret") || !strings.Contains(out, "python-ok") || !strings.Contains(out, "done") {
		t.Fatalf("output %q", out)
	}
}

// A job and its sidecars share one /dev/shm. Nobody else sees it, so its files
// end with them. A plain job's is as large as the machine's.
func TestBwrapJobHasItsOwnShm(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("bubblewrap cannot create namespaces here")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs("/dev/shm", &fs); err != nil {
		t.Fatal(err)
	}
	theirs, err := os.CreateTemp("/dev/shm", "shm-test-")
	if err != nil {
		t.Fatal(err)
	}
	theirs.Close()
	defer os.Remove(theirs.Name())
	mine := theirs.Name() + "-job"
	exe, _ := os.Executable()
	host := linuxHost{enforcer: "bwrap", tool: sandboxMode().tool}
	if host.ownShm(&plan{}) == nil {
		t.Skip("this bubblewrap cannot give a plain job a /dev/shm as large as the machine's")
	}
	r := &Runner{}
	r.once.Do(func() { r.exe, r.host = exe, host })
	for _, isolation := range []string{"unsandboxed", "sandboxed"} {
		var logs logBuf
		s := spec(t, `until [ -s `+mine+` ]; do sleep 0.05; done; cat `+mine+`; ls -d `+theirs.Name()+` 2>/dev/null; echo $(($(stat -fc '%b * %S' /dev/shm)))`)
		s.Isolation, s.Logs = isolation, &logs
		s.Sidecars = []contract.Sidecar{{Name: "helper", Command: []string{"/bin/sh", "-c", "echo from-sidecar >" + mine + "; sleep 60"}}}
		p := start(t, r, s)
		exit := waitExitOf(t, p)
		out := strings.Fields(logs.String())
		if exit.Code != 0 || len(out) != 2 || out[0] != "from-sidecar" {
			t.Fatalf("%s: %+v, output %q", isolation, exit, out)
		}
		if size, _ := strconv.ParseUint(out[1], 10, 64); isolation == "unsandboxed" && size < fs.Blocks*uint64(fs.Bsize) {
			t.Errorf("%s: %d bytes of room, the machine's has %d", isolation, size, fs.Blocks*uint64(fs.Bsize))
		}
		if _, err := os.Stat(mine); !os.IsNotExist(err) {
			os.Remove(mine)
			t.Errorf("%s: the job's file is in the machine's /dev/shm: %v", isolation, err)
		}
	}
}

// Where a job can't have its own /dev/shm it runs in the machine's, as it
// would without bubblewrap: an older one refuses it, or the job's folder is there.
func TestPlainJobFallsBackToTheMachinesShm(t *testing.T) {
	tool := sandboxMode().tool
	if tool == "" {
		t.Skip("bubblewrap cannot create namespaces here")
	}
	old := filepath.Join(t.TempDir(), "bwrap")
	if err := os.WriteFile(old, []byte("#!/bin/sh\ncase \"$*\" in *'--tmpfs /dev/shm'*) exit 1;; esac\nexec "+tool+" \"$@\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	there, err := os.MkdirTemp("/dev/shm", "shm-test-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(there)
	exe, _ := os.Executable()
	for name, c := range map[string]struct{ tool, root string }{"older bubblewrap": {old, t.TempDir()}, "folder in /dev/shm": {tool, filepath.Join(there, "attempt")}} {
		if err := os.MkdirAll(c.root, 0o700); err != nil {
			t.Fatal(err)
		}
		r := &Runner{}
		r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "bwrap", tool: c.tool} })
		left := filepath.Join(there, "left")
		s := specIn(t, c.root, "echo x >"+left)
		s.Isolation = "unsandboxed"
		if exit := waitExitOf(t, start(t, r, s)); exit.Code != 0 {
			t.Errorf("%s: %+v", name, exit)
		}
		if err := os.Remove(left); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A slice already resolved to a cgroup path stays a path, even when the
// unit it names ends in .service (seen live: every launch refused).
func TestWorkerSliceKeepsResolvedPaths(t *testing.T) {
	for in, want := range map[string]string{
		"":                                   "",
		"/sys/fs/cgroup/app.slice/w.service": "/sys/fs/cgroup/app.slice/w.service",
		"/user.slice/app.slice/w.service":    "/sys/fs/cgroup/user.slice/app.slice/w.service",
		"user.slice/app.slice/w.service":     "/sys/fs/cgroup/user.slice/app.slice/w.service",
	} {
		if got := WorkerSlice(in); got != want {
			t.Errorf("WorkerSlice(%q) = %q, want %q", in, got, want)
		}
	}
}

// /proc lists PIDs before reading their state. A child can fork after the
// listing and already be a zombie when read. Its child can repeat that race.
func TestStoppedSubreaperWaitsForInFlightForks(t *testing.T) {
	g := newSessionGroup(1, nil)
	g.birth = "a"
	table := []procInfo{{pid: 1, sid: 1, birth: "a"}}
	check := func(want bool) {
		t.Helper()
		previous := g.reaper
		pids, err := g.matchMembers(table, func(int, string) (bool, error) { return true, nil }, nil)
		if err != nil {
			t.Fatal(err)
		}
		if got := g.leaderAlone(pids, previous); got != want {
			t.Fatalf("release supervisor = %v, want %v for %+v", got, want, table)
		}
	}
	check(false)
	table[0].stopped = true
	check(false)
	table = append(table, procInfo{pid: 2, ppid: 1, sid: 2, birth: "b", zombie: true})
	check(false)
	table = append(table, procInfo{pid: 3, ppid: 1, sid: 3, birth: "c", zombie: true})
	check(false)
	table = append(table, procInfo{pid: 4, ppid: 1, sid: 4, birth: "d"})
	check(false)
	table[3].zombie = true
	check(false)
	check(true)
}

func TestTaskRSSWithoutAddressSpace(t *testing.T) {
	const header = "Name:\tsleep\nState:\tR (running)\n"
	const counters = "Threads:\t1\nvoluntary_ctxt_switches:\t0\nnonvoluntary_ctxt_switches:\t0\n"
	for _, tc := range []struct {
		name, status string
		gone         bool
	}{
		// exit_mm drops the address space before the task becomes a zombie.
		{"exiting", header + counters, true},
		{"missing breakdown", header + "VmRSS:\t64 kB\n" + counters, false},
		{"truncated", header, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "status")
			if err := os.WriteFile(path, []byte(tc.status), 0600); err != nil {
				t.Fatal(err)
			}
			if rss, err := taskRSS(os.Open(path)); rss != 0 || err == nil || errors.Is(err, syscall.ESRCH) != tc.gone {
				t.Fatalf("task RSS = %d, %v, want ESRCH = %t", rss, err, tc.gone)
			}
		})
	}
	t.Run("zombie", func(t *testing.T) {
		cmd := exec.Command("/bin/sh", "-c", "exit 0")
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = cmd.Wait() })
		pid := cmd.Process.Pid
		waitFor(t, "child becomes a zombie", func() bool {
			fields, err := statFields(pid)
			return err == nil && fields[0] == "Z"
		})
		if rss, err := taskRSS(os.Open(fmt.Sprintf("/proc/%d/status", pid))); rss != 0 || !errors.Is(err, syscall.ESRCH) {
			t.Fatalf("zombie task RSS = %d, %v", rss, err)
		}
	})
}

func TestSessionKillsForkingThreadsAfterLeaderExit(t *testing.T) {
	// Fork after the leader exits, then allocate only in the surviving
	// thread so the child cannot put the attempt over its cap.
	s := spec(t, `exec python3 -c '
import ctypes, os, threading, time
def worker():
    with open("pids", "w", buffering=1) as out:
        print(os.getpid(), file=out)
        while not os.path.exists("go"):
            time.sleep(.01)
        child = os.fork()
        if not child:
            time.sleep(5)
            os._exit(0)
        print(child, file=out)
        memory = b"x" * (128 * 1024 * 1024)
        os.waitpid(child, 0)
        os._exit(0)
threading.Thread(target=worker).start()
ctypes.CDLL(None).pthread_exit(None)
'`)
	s.Isolation = "unsandboxed"
	s.MemoryLimit = 64 << 20
	p := start(t, New(Config{}), s)
	path := filepath.Join(s.Dirs.Work, "pids")
	waitFor(t, "zombie leader with a forking sibling", func() bool {
		pids := readPids(t, path)
		if len(pids) == 0 {
			return false
		}
		f, err := statFields(pids[0])
		return err == nil && f[0] == "Z" && f[17] != "1"
	})
	leader := readPids(t, path)[0]
	if live, err := sameProcess(leader, ""); err != nil || !live {
		t.Errorf("thread group considered dead: %v", err)
	}
	if err := os.WriteFile(filepath.Join(s.Dirs.Work, "go"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	exit := waitExitOf(t, p)
	pids := readPids(t, path)
	if len(pids) != 2 || !exit.MemoryLimitHit || !exit.OOM || exit.RAMPeak <= s.MemoryLimit {
		t.Fatalf("surviving thread exceeded the memory cap: pids %v, exit %+v", pids, exit)
	}
	for _, pid := range pids {
		f, err := statFields(pid)
		if err == syscall.ESRCH || err == nil && f[0] == "Z" && f[17] == "1" {
			continue
		}
		t.Errorf("descendant %d survived session cleanup: %v, %v", pid, f, err)
	}
}

// Force exactly one successor between each /proc listing and SIGSTOP. At
// most one process can fork, and it only does so at the test's request.
func TestKillWaitsForForkingSessionToDrain(t *testing.T) {
	s := spec(t, `exec perl -e '
		while (1) {
			open F, ">ready" or die $!; close F;
			select(undef, undef, undef, 0.001) while -e "ready";
			my $child = fork();
			die $! unless defined $child;
			# Leave the parent to Kill. A normal exit of main would let
			# the launcher tear down the group before the next scan.
			if ($child) { sleep 20; exit }
		}'`)
	s.Isolation = "unsandboxed"
	p := start(t, New(Config{}), s).(*process)
	ready := filepath.Join(s.Dirs.Work, "ready")
	waitFor(t, "first generation", func() bool {
		_, err := os.Stat(ready)
		return err == nil
	})

	// The membership callback sees our own PID once per snapshot, after
	// the table is read and before any member is signalled.
	g := p.g.(*sessionGroup)
	stop := make(chan struct{})
	generations := 0
	g.mu.Lock()
	g.marked = func(pid int) (bool, bool) {
		if pid != os.Getpid() {
			return false, true
		}
		select {
		case <-stop:
			return false, true
		default:
		}
		if err := os.Remove(ready); err != nil {
			t.Error(err)
			return false, true
		}
		for {
			if _, err := os.Stat(ready); err == nil {
				generations++
				return false, true
			}
			select {
			case <-stop:
				return false, true
			case <-time.After(time.Millisecond):
			}
		}
	}
	g.mu.Unlock()

	result := make(chan error, 1)
	timer := time.NewTimer(2200 * time.Millisecond)
	defer timer.Stop()
	go func() { result <- p.Kill() }()
	select {
	case err := <-result:
		close(stop)
		t.Fatalf("Kill returned while the session could still fork: %v", err)
	case <-p.finished:
		close(stop)
		t.Fatal("reported a completed attempt with a live successor")
	case <-timer.C:
	}
	close(stop)
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Kill did not return after the session stopped forking")
	}
	waitExitOf(t, p)
	if generations < 2 {
		t.Errorf("only %d generations forked", generations)
	}
}

// Check every supervisor thread as well as a payload descendant. Changing
// just the Go process leader's nice leaves other threads at normal priority.
func TestSharedHostNiceFallback(t *testing.T) {
	s := spec(t, `nice > priority; exec /bin/sleep 60`)
	s.Background = true
	proc := start(t, New(Config{}), s)
	file := filepath.Join(s.Dirs.Work, "priority")
	waitFor(t, "nice output", func() bool { data, _ := os.ReadFile(file); return len(data) > 0 })
	data, err := os.ReadFile(file)
	if err != nil || strings.TrimSpace(string(data)) != "19" {
		t.Fatalf("payload nice %q: %v", data, err)
	}
	dir := filepath.Join("/proc", strconv.Itoa(proc.Custody().Leader), "task")
	tasks, err := os.ReadDir(dir)
	if err != nil || len(tasks) < 2 {
		t.Fatalf("supervisor threads: %d, %v", len(tasks), err)
	}
	for _, task := range tasks {
		tid, err := strconv.Atoi(task.Name())
		if err != nil {
			t.Fatal(err)
		}
		priority, err := syscall.Getpriority(syscall.PRIO_PROCESS, tid)
		if err == syscall.ESRCH {
			continue
		}
		if err != nil || priority != 1 {
			t.Fatalf("thread %d nice %d: %v", tid, 20-priority, err)
		}
	}
}

// Model both orders in which a mixed-generation /proc scan can observe a
// parent number. No PID allocation or signalling is needed on the test host.
func TestSessionRejectsAmbiguousParentNumber(t *testing.T) {
	for _, parentReplacedBeforeRead := range []bool{false, true} {
		for _, canOmit := range []func(int) bool{nil, omitAnyNewMember} {
			g := newSessionGroup(10, nil)
			g.birth = "100"
			table := []procInfo{
				{pid: 10, sid: 10, birth: "100"},
				{pid: 11, sid: 10, birth: "200", recent: parentReplacedBeforeRead},
				{pid: 12, ppid: 11, sid: 12, birth: "150"},
			}
			pids, err := g.matchMembers(table, func(pid int, birth string) (bool, error) {
				if pid != 11 || birth != "200" {
					t.Fatalf("unexpected parent verification: %d %s", pid, birth)
				}
				return parentReplacedBeforeRead, nil
			}, canOmit)
			if slices.Contains(pids, 12) || !errors.Is(err, errUnprovenMember) || g.known[12] != "" {
				t.Fatalf("ambiguous parent authorized a process (sampling=%t): pids=%v known=%v err=%v", canOmit != nil, pids, g.known, err)
			}
		}
	}
}

func TestSessionUsageReadsOnePIDGeneration(t *testing.T) {
	const status = "State:\tR (running)\nRssAnon:\t16 kB\nRssShmem:\t4 kB\n"
	dir := t.TempDir()
	slot := filepath.Join(dir, "51")
	write := func(path, data string) {
		t.Helper()
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	makeProcess := func(birth string) {
		t.Helper()
		if err := os.Mkdir(slot, 0700); err != nil {
			t.Fatal(err)
		}
		write(filepath.Join(slot, "stat"), "51 (worker) R"+strings.Repeat(" 1", 18)+" "+birth+"\n")
		write(filepath.Join(slot, "status"), status)
	}
	makeProcess("100")
	root, err := os.OpenRoot(slot)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if err := os.Rename(slot, filepath.Join(dir, "old")); err != nil {
		t.Fatal(err)
	}
	makeProcess("200")
	write(filepath.Join(slot, "status"), strings.Replace(status, "16", "64", 1))
	if use, err := readProcUsage(root, 51, "100"); err != nil || use.ram != 20<<10 {
		t.Fatalf("sample from opened generation: %+v, %v", use, err)
	}
	replacement, err := os.OpenRoot(slot)
	if err != nil {
		t.Fatal(err)
	}
	defer replacement.Close()
	if use, err := readProcUsage(replacement, 51, "100"); !errors.Is(err, syscall.ESRCH) || use.ram != 0 {
		t.Fatalf("sample accepted replacement: %+v, %v", use, err)
	}
}

func TestGroupRSSWithAllListedThreadsExiting(t *testing.T) {
	dir := t.TempDir()
	task := filepath.Join(dir, "task", "52")
	if err := os.MkdirAll(task, 0700); err != nil {
		t.Fatal(err)
	}
	for path, data := range map[string]string{
		"stat":           "51 (worker) Z" + strings.Repeat(" 1", 16) + " 2 1 100\n",
		"status":         "State:\tZ (zombie)\n",
		"task/52/status": "State:\tZ (zombie)\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, path), []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if rss, err := groupRSS(root, 51); rss != 0 || !errors.Is(err, syscall.EAGAIN) {
		t.Fatalf("missing sibling census reported as a memory reading: %d, %v", rss, err)
	}
	// The sole task can be scheduled out after exit_mm and before it
	// reaches the zombie state. It has no sibling with an address space.
	if err := os.WriteFile(filepath.Join(dir, "stat"), []byte("51 (worker) R"+strings.Repeat(" 1", 18)+" 100\n"), 0600); err != nil {
		t.Fatal(err)
	}
	status := "State:\tR (running)\nnonvoluntary_ctxt_switches:\t1\n"
	if err := os.WriteFile(filepath.Join(dir, "status"), []byte(status), 0600); err != nil {
		t.Fatal(err)
	}
	if rss, err := groupRSS(root, 51); rss != 0 || !errors.Is(err, syscall.ESRCH) {
		t.Fatalf("a sole task that dropped its address space: rss=%d, err=%v", rss, err)
	}
}

func TestSessionIgnoresYoungProcessOnlyWhileSampling(t *testing.T) {
	g := newSessionGroup(10, nil)
	g.birth = "100"
	table := []procInfo{
		{pid: 10, sid: 10, birth: "100"},
		{pid: 11, ppid: 10, sid: 10, birth: "200", recent: true},
	}
	alive := func(int, string) (bool, error) { return true, nil }
	pids, err := g.matchMembers(table, alive, omitAnyNewMember)
	if err != nil || !slices.Equal(pids, []int{10}) || g.known[11] != "" {
		t.Fatalf("sampling a young process: pids=%v known=%v err=%v", pids, g.known, err)
	}
	pids, err = g.matchMembers(table, alive, nil)
	if !errors.Is(err, errUnprovenMember) || !slices.Equal(pids, []int{10}) || g.known[11] != "" {
		t.Fatalf("strict census forgot a young process: pids=%v known=%v err=%v", pids, g.known, err)
	}
	// Even a row with zero bytes can be a CUDA context. Omit only a PID
	// absent from the compute snapshot, never an unproven GPU holder.
	if (computeMemory{}).omitsPID(11) {
		t.Fatal("an unavailable compute snapshot cannot rule out a CUDA context")
	}
	cuda := computeMemory{byPID: map[int]map[string]gpuReading{11: {"0000:01:00.0": {}}}}
	pids, err = g.matchMembers(table, alive, cuda.omitsPID)
	if !errors.Is(err, errUnprovenMember) || !slices.Equal(pids, []int{10}) || g.known[11] != "" {
		t.Fatalf("sampling an unproven GPU holder: pids=%v known=%v err=%v", pids, g.known, err)
	}
	table[1].recent = false
	pids, err = g.matchMembers(table, alive, omitAnyNewMember)
	if err != nil || !slices.Equal(pids, []int{10, 11}) || g.known[11] != "200" {
		t.Fatalf("sampling a mature process: pids=%v known=%v err=%v", pids, g.known, err)
	}
}

type procTaskReadFailure struct {
	fs.FS
	err error
}

func (p procTaskReadFailure) ReadDir(path string) ([]fs.DirEntry, error) {
	return nil, &fs.PathError{Op: "readdir", Path: path, Err: p.err}
}

func TestProcTaskReadDisappeared(t *testing.T) {
	for _, err := range []error{syscall.ENOENT, syscall.ESRCH, syscall.EACCES} {
		t.Run(err.Error(), func(t *testing.T) {
			want := err
			if want == syscall.ENOENT {
				want = syscall.ESRCH
			}
			if _, err := readProcTasks(procTaskReadFailure{err: err}); err != want && (want != syscall.EACCES || !errors.Is(err, want)) {
				t.Fatalf("task directory read returned %v, want %v", err, want)
			}
		})
	}
}

func TestSessionGPUReadingDuringForks(t *testing.T) {
	for _, loops := range []int{8, 32} {
		t.Run(strconv.Itoa(loops), func(t *testing.T) {
			testSessionReadingDuringForks(t, loops, true)
		})
	}
}

func TestSessionReadingDuringForks(t *testing.T) {
	testSessionReadingDuringForks(t, 16, false)
}

func testSessionReadingDuringForks(t *testing.T, loops int, gpu bool) {
	t.Helper()
	s := spec(t, `
sleep 60 &
echo "$!" > mature
i=0
while [ "$i" -lt "$0" ]; do
	(while :; do /bin/true; done) &
	i=$((i + 1))
done
: > ready
wait
`)
	s.Isolation = "unsandboxed"
	s.Command = append(s.Command, strconv.Itoa(loops))
	dev := contract.Device{ID: "fixture", Identity: "0000:01:00.0", Platform: "cuda"}
	if gpu {
		s.Devices = []contract.Device{dev}
	}
	p := start(t, New(Config{}), s).(*process)
	g := p.g.(*sessionGroup)
	waitFor(t, "fork loops", func() bool {
		_, err := os.Stat(filepath.Join(s.Dirs.Work, "ready"))
		return err == nil
	})
	data, err := os.ReadFile(filepath.Join(s.Dirs.Work, "mature"))
	if err != nil {
		t.Fatal(err)
	}
	mature, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "mature child counted", func() bool {
		_, _ = g.usage()
		g.mu.Lock()
		defer g.mu.Unlock()
		return g.used.live[mature].ram > 0
	})
	var cuda computeMemory
	const deviceBytes = 64 << 20
	if gpu {
		cuda.byPID = map[int]map[string]gpuReading{mature: {dev.Identity: {bytes: deviceBytes}}}
	}
	failures := map[string]int{}
	for range 100 {
		r, err := p.reading(cuda)
		switch {
		case err != nil:
			failures[err.Error()]++
		case r.Footprint["ram"] == 0 || r.HighWater["ram"] == 0:
			failures["missing RAM reading"]++
		case gpu && r.Footprint[dev.ID] != deviceBytes:
			failures["missing device reading for the mature member"]++
		}
	}
	p.mu.Lock()
	clean := p.clean
	p.mu.Unlock()
	if len(failures) != 0 || !clean {
		t.Fatalf("accounting stayed clean=%t, failures in 100 samples: %v", clean, failures)
	}
}
