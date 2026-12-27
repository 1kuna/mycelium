package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/procenv"
)

func TestRootlessVolatileOverlayKernel(t *testing.T) {
	for release, want := range map[string]bool{"4.19.0": false, "5.9.0": false, "5.10.120": false, "5.11.0-rc2": true, "6.1.0-custom": true, "7.0.0": true, "unknown": false} {
		if got := supportsRootlessVolatileOverlay(release); got != want {
			t.Errorf("supports release %s = %t, want %t", release, got, want)
		}
	}
}

func TestVolatileAttemptDirectories(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("bubblewrap is required for volatile attempt directories")
	}
	r := New(Config{}).(*Runner)
	s := spec(t, `set -eu
python3 - "$TMPDIR" "$MYCE_SCRATCH_DIR" "$PWD" <<'PY'
import errno
import mmap
import os
import shutil
import socket
import subprocess
import sys

tmp, scratch, work = sys.argv[1:]
path = os.path.join(tmp, "file")
with open(path, "w+b") as f:
    f.write(b"volatile")
    f.flush()
    os.fsync(f.fileno())
    os.link(path, os.path.join(tmp, "hard-link"))
    assert os.stat(path).st_ino == os.stat(os.path.join(tmp, "hard-link")).st_ino
    with mmap.mmap(f.fileno(), 0) as mapped:
        assert mapped[:] == b"volatile"
sock = socket.socket(socket.AF_UNIX)
os.chdir(tmp)
sock.bind("socket")
sock.close()
with open(os.path.join(scratch, "sparse"), "wb") as f:
    f.seek(4 << 20)
    f.write(b"x")
    f.flush()
    os.fsync(f.fileno())
direct = os.path.join(tmp, "direct")
try:
    fd = os.open(direct, os.O_CREAT | os.O_WRONLY | getattr(os, "O_DIRECT", 0), 0o600)
    try:
        os.write(fd, b"x" * 4096)
    finally:
        os.close(fd)
except OSError:
    with open(os.path.join(work, "direct-fallback"), "wb") as f:
        f.write(b"direct fallback")
source = os.path.join(scratch, "moved")
dest = os.path.join(work, "moved")
with open(source, "wb") as f:
    f.write(b"moved from volatile scratch")
    f.flush()
    os.fsync(f.fileno())
try:
    os.rename(source, dest)
except OSError as e:
    if e.errno != errno.EXDEV:
        raise
    with open(source, "rb") as src, open(dest, "wb") as out:
        shutil.copyfileobj(src, out)
        out.flush()
        os.fsync(out.fileno())
    os.unlink(source)
dirfd = os.open(work, os.O_DIRECTORY)
try:
    os.fsync(dirfd)
finally:
    os.close(dirfd)
nested = os.path.join(scratch, "nested")
upper = os.path.join(scratch, "nested-upper")
nested_work = os.path.join(scratch, "nested-work")
os.makedirs(nested)
os.makedirs(upper)
os.makedirs(nested_work)
mounted = False
try:
    subprocess.run(["mount", "-t", "overlay", "overlay", "-o",
                    "lowerdir=" + work + ",upperdir=" + upper + ",workdir=" + nested_work, nested],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    mounted = True
except (OSError, subprocess.CalledProcessError):
    pass
finally:
    if mounted:
        subprocess.run(["umount", nested], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
with open(os.path.join(work, "nested-overlay-fallback"), "wb") as f:
    f.write(b"nested overlay path")
if shutil.which("qemu-img") and shutil.which("qemu-io"):
    image = os.path.join(work, "qemu-direct.qcow2")
    subprocess.run(["qemu-img", "create", "-f", "qcow2", image, "16M"],
                   check=True, stdout=subprocess.DEVNULL)
    subprocess.run(["qemu-io", "-c", "open -o cache.direct=on " + image,
                    "-c", "write 0 4096"], check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
with open(os.path.join(work, "result"), "wb") as f:
    f.write(b"durable output")
    f.flush()
    os.fsync(f.fileno())
PY`)
	s.Isolation = "sandboxed"
	s.Env[contract.EnvScratch] = s.Dirs.Scratch
	s.Env["TMPDIR"] = s.Dirs.Tmp
	logs := &logBuf{}
	s.Logs = logs
	var status contract.EnvironmentView
	s.EnvironmentStatus = func(view contract.EnvironmentView) { status = view }
	p := start(t, r, s)
	if exit := waitExitOf(t, p); exit.Code != 0 {
		t.Fatalf("volatile attempt failed: %+v\n%s", exit, logs.String())
	}
	if status.Method != "overlayfs_volatile" {
		t.Fatalf("temporary storage status = %+v", status)
	}
	if got, err := os.ReadFile(filepath.Join(s.Dirs.Work, "result")); err != nil || string(got) != "durable output" {
		t.Fatalf("durable output = %q, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(s.Dirs.Tmp, "file")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("volatile tmp survived outside the mount: %v", err)
	}
	if _, err := os.Stat(filepath.Join(s.Dirs.Root, ".myce-volatile")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("volatile upper was not discarded after exit: %v", err)
	}
	if err := os.RemoveAll(s.Dirs.Root); err != nil {
		t.Fatal(err)
	}
}

func TestVolatileAttemptSurvivesWorkerAdoption(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("bubblewrap is required for volatile attempt directories")
	}
	s := spec(t, `set -eu
printf live > "$TMPDIR/live"
touch ready
while [ ! -e release ]; do
    test "$(cat "$TMPDIR/live")" = live
    sleep 0.01
done
test "$(cat "$TMPDIR/live")" = live
printf adopted > result`)
	s.Isolation = "sandboxed"
	s.Env[contract.EnvScratch] = s.Dirs.Scratch
	s.Env["TMPDIR"] = s.Dirs.Tmp
	var custody contract.Custody
	s.Record = func(c contract.Custody) error {
		custody = c
		return nil
	}
	r1 := New(Config{}).(*Runner)
	p1, err := r1.Start(t.Context(), s)
	if err != nil {
		t.Fatal(err)
	}
	defer p1.Kill()
	waitFor(t, "adoptable command", func() bool {
		_, err := os.Stat(filepath.Join(s.Dirs.Work, "ready"))
		return err == nil
	})
	r2 := New(Config{}).(*Runner)
	var logs logBuf
	p2, err := r2.Adopt(t.Context(), custody, &logs, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(s.Dirs.Work, "release"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if exit := waitExitOf(t, p2); exit.Code != 0 {
		t.Fatalf("adopted volatile attempt failed: %+v\n%s", exit, logs.String())
	}
	if got, err := os.ReadFile(filepath.Join(s.Dirs.Work, "result")); err != nil || string(got) != "adopted" {
		t.Fatalf("adopted result = %q, %v", got, err)
	}
}

func TestVolatileAttemptSupervisorCrashDiscardsUpper(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("bubblewrap is required for volatile attempt directories")
	}
	s := spec(t, `set -eu
printf live > "$TMPDIR/live"
touch ready
while true; do sleep 0.05; done`)
	s.Isolation = "sandboxed"
	s.Env[contract.EnvScratch] = s.Dirs.Scratch
	s.Env["TMPDIR"] = s.Dirs.Tmp
	r := New(Config{}).(*Runner)
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), self)
	cmd.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=worker", "RUNTIME_TEST_SPEC="+string(data))
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("worker: %v: %s", err, out)
	}
	var custody contract.Custody
	if err := json.Unmarshal(out, &custody); err != nil {
		t.Fatal(err)
	}
	proc, err := r.Adopt(t.Context(), custody, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "volatile attempt running", func() bool {
		_, err := os.Stat(filepath.Join(s.Dirs.Work, "ready"))
		return err == nil
	})
	if err := syscall.Kill(custody.Leader, syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	if exit := waitExitOf(t, proc); !lostExit(exit) {
		t.Fatalf("crashed supervisor exit: %+v", exit)
	}
	if _, err := os.Stat(filepath.Join(s.Dirs.Root, ".myce-volatile")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("stale volatile upper survived supervisor crash: %v", err)
	}

	s2 := s
	s2.Command = []string{"/bin/sh", "-c", `set -eu
test ! -e "$TMPDIR/live"
printf fresh > "$TMPDIR/fresh"`}
	p2, err := r.Start(t.Context(), s2)
	if err != nil {
		t.Fatal(err)
	}
	if exit := waitExitOf(t, p2); exit.Code != 0 {
		t.Fatalf("fresh volatile attempt failed: %+v", exit)
	}
}

func TestResidentPipelineKeepsScratchProtocolVisible(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("bubblewrap is required for volatile attempt directories")
	}
	r := New(Config{}).(*Runner)
	s := spec(t, `set -eu
printf protocol > "$MYCE_SCRATCH_DIR/pipeline-protocol"
printf temporary > "$TMPDIR/temporary"
`)
	s.PreserveScratch = true
	s.Isolation = "sandboxed"
	s.Env[contract.EnvScratch] = s.Dirs.Scratch
	s.Env["TMPDIR"] = s.Dirs.Tmp
	var status contract.EnvironmentView
	s.EnvironmentStatus = func(view contract.EnvironmentView) { status = view }
	p := start(t, r, s)
	if exit := waitExitOf(t, p); exit.Code != 0 {
		t.Fatalf("pipeline-compatible launch failed: %+v", exit)
	}
	if status.Method != "overlayfs_volatile" || status.Reason == "" {
		t.Fatalf("pipeline temporary status = %+v", status)
	}
	if got, err := os.ReadFile(filepath.Join(s.Dirs.Scratch, "pipeline-protocol")); err != nil || string(got) != "protocol" {
		t.Fatalf("scratch protocol = %q, %v", got, err)
	}
	if _, err := os.Stat(filepath.Join(s.Dirs.Tmp, "temporary")); !os.IsNotExist(err) {
		t.Fatalf("temporary file survived outside volatile view: %v", err)
	}
}

func TestVolatileAttemptLaunchFailureCleansUpper(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("bubblewrap is required for volatile attempt directories")
	}
	r := New(Config{}).(*Runner)
	s := spec(t, `true`)
	s.Isolation = "sandboxed"
	s.Env[contract.EnvScratch] = s.Dirs.Scratch
	s.Env["TMPDIR"] = s.Dirs.Tmp
	s.EnvOverlay = &contract.EnvironmentOverlay{
		Image: s.Dirs.Work,
		Root:  filepath.Join(s.Dirs.Root, "missing-environment-view"),
	}
	if _, err := r.Start(t.Context(), s); err == nil {
		t.Fatal("launch with a missing environment attachment unexpectedly succeeded")
	}
	if _, err := os.Stat(filepath.Join(s.Dirs.Root, ".myce-volatile")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("volatile upper survived failed launch: %v", err)
	}
}

func TestCleanupVolatileTreeRepairsKernelMarker(t *testing.T) {
	root := filepath.Join(t.TempDir(), ".myce-volatile")
	marker := filepath.Join(root, "scratch", "work", "incompat", "volatile")
	if err := os.MkdirAll(marker, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Dir(marker), 0); err != nil {
		t.Fatal(err)
	}
	cleanupVolatileOverlays(&plan{
		Dirs:             contract.AttemptDirs{Root: filepath.Dir(root)},
		VolatileOverlays: []contract.EnvironmentOverlay{{Root: filepath.Join(root, "scratch")}},
	})
	if _, err := os.Stat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("volatile tree remains after marker cleanup: %v", err)
	}
}

func TestVolatileAttemptTwentyGBDoesNotStallPeer(t *testing.T) {
	if os.Getenv("MYCE_TEST_VOLATILE_LARGE") != "1" {
		t.Skip("set MYCE_TEST_VOLATILE_LARGE=1 for the 20 GiB dirty-memory trial")
	}
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("bubblewrap is required for volatile attempt directories")
	}
	r := New(Config{}).(*Runner)
	peer := spec(t, `exec python3 - <<'PY'
import os, time
samples = []
with open("peer", "wb", buffering=0) as f:
    while not os.path.exists("done"):
        f.seek(0)
        f.write(b"x" * 4096)
        start = time.monotonic_ns()
        os.fsync(f.fileno())
        samples.append((time.monotonic_ns() - start) / 1e6)
        if len(samples) == 1:
            open("ready", "w").close()
        time.sleep(0.01)
samples.sort()
print("peer fsync: n=%d p50=%.3fms p99=%.3fms max=%.3fms" %
      (len(samples), samples[len(samples)//2], samples[len(samples)*99//100], samples[-1]))
assert len(samples) > 1
PY`)
	peer.Isolation = "sandboxed"
	var logs logBuf
	peer.Logs = &logs
	pp := start(t, r, peer)
	waitFor(t, "peer to start syncing", func() bool {
		select {
		case exit := <-pp.Done():
			t.Fatalf("peer failed to start: %+v, %s", exit, logs.String())
		default:
		}
		_, err := os.Stat(filepath.Join(peer.Dirs.Work, "ready"))
		return err == nil
	})
	writer := spec(t, `exec python3 - <<'PY'
import os
path = os.path.join(os.environ["TMPDIR"], "twenty-gib")
block = b"x" * (4 << 20)
with open(path, "wb", buffering=0) as f:
    for i in range(5120):
        assert f.write(block) == len(block)
        if i % 16 == 15:
            os.fsync(f.fileno())
    assert f.tell() == 20 << 30
os.unlink(path)
PY`)
	writer.Isolation = "sandboxed"
	writer.MemoryLimit = 1 << 30
	var writerLogs logBuf
	writer.Logs = &writerLogs
	started := time.Now()
	wp := start(t, r, writer)
	if exit := waitExitOf(t, wp); exit.Code != 0 {
		t.Fatalf("20 GiB writer failed: %+v, %s", exit, writerLogs.String())
	}
	t.Logf("20 GiB in %v", time.Since(started))
	if err := os.WriteFile(filepath.Join(peer.Dirs.Work, "done"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if exit := waitExitOf(t, pp); exit.Code != 0 {
		t.Fatalf("peer failed: %+v, %s", exit, logs.String())
	}
	t.Log(logs.String())
}

func TestPrepareOverlayReportsMountError(t *testing.T) {
	for _, shared := range []bool{false, true} {
		t.Run(fmt.Sprintf("shared=%v", shared), func(t *testing.T) {
			testOverlayMountError(t, shared)
		})
	}
}

func testOverlayMountError(t *testing.T, shared bool) {
	root := t.TempDir()
	tool := filepath.Join(t.TempDir(), "bwrap")
	script := "#!/bin/sh\necho \"mount environment overlay: invalid argument, nice=$(nice)\" >&2\nexit 125\n"
	if err := os.WriteFile(tool, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	r := &Runner{exe: "/bin/true", host: linuxHost{enforcer: "bwrap", tool: tool}}
	r.once.Do(func() {})
	view := contract.EnvironmentOverlay{Image: t.TempDir(), Root: filepath.Join(root, "view")}
	err := r.PrepareOverlay(procenv.WithBackground(t.Context(), shared), &view, root, "unsandboxed")
	var kernel unix.Utsname
	if err := unix.Uname(&kernel); err != nil {
		t.Fatal(err)
	}
	if supportsRootlessVolatileOverlay(unix.ByteSliceToString(kernel.Release[:])) {
		var exit *exec.ExitError
		priority, priorityErr := unix.Getpriority(unix.PRIO_PROCESS, 0)
		if priorityErr != nil {
			t.Fatal(priorityErr)
		}
		want := 20 - priority
		if shared {
			want = 19
		}
		if !errors.As(err, &exit) || !strings.Contains(err.Error(), fmt.Sprintf("mount environment overlay: invalid argument, nice=%d", want)) {
			t.Fatalf("lost mount error: %v", err)
		}
	} else if err == nil || !strings.Contains(err.Error(), "requires Linux 5.11") {
		t.Fatalf("old kernel did not reject the overlay before calling the mount helper: %v", err)
	}
	if err := r.OverlayViewsIdle(root); err != nil {
		t.Fatalf("failed mount leaked scratch lease: %v", err)
	}
}

func cleanOverlayTestView(t *testing.T, root string) {
	t.Helper()
	t.Cleanup(func() { _ = makeOverlayTestWorkRemovable(root) })
}

func makeOverlayTestWorkRemovable(root string) error {
	return filepath.WalkDir(filepath.Join(root, "work"), func(path string, entry fs.DirEntry, err error) error {
		if err == nil && entry.IsDir() {
			return os.Chmod(path, 0700)
		}
		return err
	})
}

func requireOverlay(t *testing.T, r *Runner, view *contract.EnvironmentOverlay, scratch, isolation string) {
	t.Helper()
	cleanOverlayTestView(t, view.Root)
	if err := r.PrepareOverlay(t.Context(), view, scratch, isolation); err != nil {
		if os.Getenv("MYCE_TEST_REQUIRE_OVERLAY") == "1" {
			t.Fatal(err)
		}
		t.Skipf("host cannot prepare a volatile environment overlay: %v", err)
	}
	t.Cleanup(view.Close)
}

// Bubblewrap killed as it starts leaves a child that never exits and keeps
// its output open. A cancel must not wait for it, or a worker can't stop.
func TestCanceledOverlayEndsBubblewrapsChild(t *testing.T) {
	dir := t.TempDir()
	tool, started := filepath.Join(dir, "bwrap"), filepath.Join(dir, "started")
	script := "#!/bin/sh\nsleep 60 &\necho $! > " + started + ".new\nmv " + started + ".new " + started + "\nwait\n"
	if err := os.WriteFile(tool, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- runOverlayCommand(ctx, procenv.CommandContext(ctx, tool)) }()
	var child int
	for deadline := time.Now().Add(10 * time.Second); child == 0; time.Sleep(5 * time.Millisecond) {
		data, _ := os.ReadFile(started)
		child, _ = strconv.Atoi(strings.TrimSpace(string(data)))
		if time.Now().After(deadline) {
			t.Fatal("the stand-in never started its child")
		}
	}
	defer syscall.Kill(child, syscall.SIGKILL)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the cancel is waiting for bubblewrap's child")
	}
}

func TestPreparedEnvironmentOverlayStages(t *testing.T) {
	scratch, image, sidecar := t.TempDir(), t.TempDir(), t.TempDir()
	for _, dir := range []string{image, sidecar} {
		if err := os.WriteFile(filepath.Join(dir, "data"), []byte("lower"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	r := New(Config{}).(*Runner)
	main := contract.EnvironmentOverlay{Image: image, Root: filepath.Join(scratch, "main")}
	side := contract.EnvironmentOverlay{Image: sidecar, Root: filepath.Join(scratch, "sidecar")}
	requireOverlay(t, r, &main, scratch, "sandboxed")
	requireOverlay(t, r, &side, scratch, "sandboxed")
	for _, stage := range []struct {
		name, isolation, script string
		stage                   contract.OverlayStage
	}{
		{"setup", "unsandboxed", `test "$(cat "$IMAGE/data")" = lower
printf setup > "$IMAGE/data"
printf setup > "$SIDE/data"`, contract.OverlaySetup},
		{"qualification", "sandboxed", `test "$(cat "$IMAGE/data")" = setup
test "$(cat "$SIDE/data")" = setup
printf qualified > "$IMAGE/data"
printf qualified > "$SIDE/data"`, contract.OverlayQualification},
		{"main", "sandboxed", `test "$(cat "$IMAGE/data")" = qualified
test "$(cat "$SIDE/data")" = qualified
while [ ! -f "$SIDE/ready" ]; do sleep 0.01; done
for fd in 4 5 6 7; do
	test ! -e "/proc/self/fd/$fd"
done
printf output > result
printf checkpoint > "$CHECKPOINT/save"`, contract.OverlayMain},
	} {
		t.Run(stage.name, func(t *testing.T) {
			s := spec(t, "set -eu\n"+stage.script)
			s.Env["IMAGE"], s.Env["SIDE"], s.Env["CHECKPOINT"] = image, sidecar, s.Dirs.Checkpoint
			s.Isolation, s.OverlayRoot, s.OverlayStage = stage.isolation, scratch, stage.stage
			s.EnvOverlay, s.SidecarOverlays = &main, []contract.EnvironmentOverlay{side}
			s.ReadRoots = []string{image, sidecar}
			if stage.stage == contract.OverlayMain {
				s.Sidecars = []contract.Sidecar{{Name: "helper", Command: []string{"/bin/sh", "-ec",
					`test "$(cat "$SIDE/data")" = qualified; touch "$SIDE/ready"; exec sleep 10`}}}
				s.Record = func(contract.Custody) error {
					for _, path := range []string{filepath.Join(s.Dirs.Work, "result"), filepath.Join(side.Root, "upper", "ready")} {
						if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
							return fmt.Errorf("payload or sidecar ran before custody: %s: %v", path, err)
						}
					}
					return nil
				}
			}
			logs := &logBuf{}
			s.Logs = logs
			p := start(t, r, s)
			if e := waitExitOf(t, p); e.Code != 0 {
				t.Fatalf("overlay stage failed: %+v\n%s", e, logs.String())
			}
			if stage.stage == contract.OverlayMain {
				for path, want := range map[string]string{
					filepath.Join(s.Dirs.Work, "result"):     "output",
					filepath.Join(s.Dirs.Checkpoint, "save"): "checkpoint",
				} {
					if b, err := os.ReadFile(path); err != nil || string(b) != want {
						t.Fatalf("durable file missing after overlay teardown: %q, %v", b, err)
					}
				}
			}
		})
	}
	for _, dir := range []string{image, sidecar} {
		if b, err := os.ReadFile(filepath.Join(dir, "data")); err != nil || string(b) != "lower" {
			t.Fatalf("lower changed across stages: %q, %v", b, err)
		}
	}
}

func TestSandboxExitBeforeOverlayReadiness(t *testing.T) {
	const detail = "private sandbox setup diagnostic"
	tool := filepath.Join(t.TempDir(), "sandbox")
	if err := os.WriteFile(tool, []byte("#!/bin/sh\necho '"+detail+"' >&2\nexit 125\n"), 0700); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r := &Runner{}
	r.once.Do(func() { r.exe, r.host = exe, linuxHost{enforcer: "bwrap", tool: tool} })
	s := spec(t, "touch ran")
	var logs logBuf
	s.Logs = &logs
	s.Record = func(contract.Custody) error {
		t.Fatal("recorded custody before attachment")
		return nil
	}
	s.Observe = func(contract.Process) {
		if err := r.OverlayViewsIdle(s.Dirs.Root); err == nil {
			t.Error("the unrecorded attachment did not hold a lease on its attempt tree")
		}
	}
	// The sandbox exits before consuming the mount or lease descriptors.
	view := &contract.EnvironmentOverlay{Image: t.TempDir(), Root: filepath.Join(s.Dirs.Scratch, "view")}
	t.Cleanup(func() { view.Close() })
	view.Mounts[contract.OverlayMain], err = os.Open(view.Image)
	if err != nil {
		t.Fatal(err)
	}
	view.Lease, err = os.Open(s.Dirs.Root)
	if err != nil {
		t.Fatal(err)
	}
	s.EnvOverlay = view
	_, err = r.Start(t.Context(), s)
	if err := r.OverlayViewsIdle(s.Dirs.Root); err != nil {
		t.Fatalf("the failed attachment left the attempt leased: %v", err)
	}
	var failure *contract.CauseError
	if !errors.As(err, &failure) || failure.Cause.Operation != "launch" || failure.Cause.Class != "host" ||
		failure.Cause.Code != faultLauncher || errors.Is(err, contract.ErrPublicViewUnavailable) {
		t.Fatalf("expected a typed launcher refusal, got %v", err)
	}
	if failure.Err == nil || !strings.Contains(failure.Err.Error(), detail) {
		t.Fatalf("missing private sandbox diagnostic: %v", failure.Err)
	}
	spool, err := os.ReadFile(logPath(s.Dirs.Root))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logs.String()+failure.Error()+failure.Cause.Reason, detail) || string(spool) != "mycelium: "+faultLauncher+"\n" {
		t.Fatalf("public refusal %+v, stream %q, spool %q", failure.Cause, logs.String(), spool)
	}
}

func TestOverlayAttachmentFailureBeforeCustody(t *testing.T) {
	s := spec(t, "touch ran")
	view := contract.EnvironmentOverlay{Image: t.TempDir(), Root: filepath.Join(s.Dirs.Scratch, "view")}
	r := New(Config{}).(*Runner)
	requireOverlay(t, r, &view, s.Dirs.Root, s.Isolation)

	// The preparation proof passed. Give the actual launch an fd that
	// MoveMount cannot attach, to exercise the post-proof failure.
	if err := view.Mounts[contract.OverlayMain].Close(); err != nil {
		t.Fatal(err)
	}
	invalid, err := os.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer invalid.Close()
	view.Mounts[contract.OverlayMain] = invalid
	s.EnvOverlay = &view
	recorded := false
	s.Record = func(contract.Custody) error {
		recorded = true
		return nil
	}
	proc, err := r.Start(t.Context(), s)
	if proc != nil {
		waitExitOf(t, proc)
	}
	if !errors.Is(err, contract.ErrPublicViewUnavailable) || !strings.Contains(err.Error(), "attach environment overlay") {
		t.Fatalf("launch did not return the attachment failure: %v", err)
	}
	if recorded {
		t.Fatal("a failed attachment recorded a payload tree")
	}
	if _, err := os.Stat(filepath.Join(s.Dirs.Work, "ran")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("command ran without its view: %v", err)
	}
}

func TestEnvironmentOverlayInsideAttemptMountNamespace(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is required for the rename syscall check")
	}
	for _, isolation := range []string{"unsandboxed", "sandboxed"} {
		t.Run(isolation, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			image := filepath.Join(home, "cache", "image")
			if err := os.MkdirAll(image, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(image, "package"), []byte("original\n"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(image, "renameme"), []byte("rename payload"), 0600); err != nil {
				t.Fatal(err)
			}
			hidden := filepath.Join(home, "cache", "sentinel")
			if err := os.WriteFile(hidden, []byte("hidden sentinel"), 0600); err != nil {
				t.Fatal(err)
			}
			s := spec(t, `
set -eu
test "$(cat "$IMAGE/package")" = original
test -z "$(cat "$HIDDEN" 2>/dev/null || true)"
for capability in CapEff CapPrm CapInh CapBnd CapAmb; do
	test "$(awk -v c="$capability:" '$1 == c { print $2 }' /proc/self/status)" = 0000000000000000
done
test "$(awk '$1 == "NoNewPrivs:" { print $2 }' /proc/self/status)" = 1
ln "$IMAGE/package" "$IMAGE/hardlink"
printf 'modified\n' > "$IMAGE/hardlink"
test "$(cat "$IMAGE/package")" = modified
python3 -c 'import os; root=os.environ["IMAGE"]; os.rename(root+"/renameme", root+"/renamed")'
test ! -e "$IMAGE/renameme"
test "$(cat "$IMAGE/renamed")" = 'rename payload'
printf 'new\n' > "$IMAGE/new"
if [ "$ISOLATION" = unsandboxed ]; then printf 'ordinary write\n' > "$OUTSIDE"; fi
`)
			s.Isolation, s.ReadRoots = isolation, []string{image}
			s.Env["IMAGE"], s.Env["HIDDEN"], s.Env["ISOLATION"] = image, hidden, isolation
			outside := filepath.Join(home, "outside")
			s.Env["OUTSIDE"] = outside
			logs := &logBuf{}
			s.Logs = logs
			r := New(Config{Hide: []string{filepath.Dir(image)}, PublicImages: filepath.Dir(image)}).(*Runner)
			for _, name := range []string{"first", "second"} {
				overlay := &contract.EnvironmentOverlay{Image: image, Root: filepath.Join(s.Dirs.Scratch, name)}
				s.EnvOverlay = overlay
				requireOverlay(t, r, overlay, s.Dirs.Scratch, isolation)
				p := start(t, r, s)
				if exit := waitExitOf(t, p); exit.Code != 0 {
					t.Fatalf("overlay launch: %+v\n%s", exit, logs.String())
				}
				if b, err := os.ReadFile(filepath.Join(image, "package")); err != nil || string(b) != "original\n" {
					t.Fatalf("lower package was modified: %q, %v", b, err)
				}
				for _, name := range []string{"new", "renamed", "hardlink"} {
					if _, err := os.Stat(filepath.Join(image, name)); !os.IsNotExist(err) {
						t.Fatalf("%s reached the lower image: %v", name, err)
					}
				}
				if b, err := os.ReadFile(filepath.Join(image, "renameme")); err != nil || string(b) != "rename payload" {
					t.Fatalf("rename affected the lower file: %q, %v", b, err)
				}
				if b, err := os.ReadFile(filepath.Join(s.EnvOverlay.Root, "upper", "package")); err != nil || string(b) != "modified\n" {
					t.Fatalf("write did not reach the attempt upper: %q, %v", b, err)
				}
				if isolation == "unsandboxed" {
					if b, err := os.ReadFile(outside); err != nil || string(b) != "ordinary write\n" {
						t.Fatalf("plain job lost ordinary write access: %q, %v", b, err)
					}
				}
			}
		})
	}
}

func TestEnvironmentOverlayTeardownAfterWorkerRestart(t *testing.T) {
	for _, stop := range []string{"cancel", "supervisor-crash"} {
		t.Run(stop, func(t *testing.T) {
			image := t.TempDir()
			lower := filepath.Join(image, "package")
			if err := os.WriteFile(lower, []byte("lower"), 0600); err != nil {
				t.Fatal(err)
			}
			s := spec(t, `
set -eu
test "$(cat "$IMAGE/package")" = lower
printf upper > "$IMAGE/package"
trap 'exit 9' TERM
touch ready
while true; do sleep 0.05; done
`)
			s.Env["IMAGE"] = image
			view := &contract.EnvironmentOverlay{Image: image, Root: filepath.Join(s.Dirs.Scratch, "environment-view")}
			s.EnvOverlay = view
			r := New(Config{}).(*Runner)
			probe := contract.EnvironmentOverlay{Image: image, Root: t.TempDir()}
			requireOverlay(t, r, &probe, "", s.Isolation)
			probe.Close()
			cleanOverlayTestView(t, view.Root)
			data, err := json.Marshal(s)
			if err != nil {
				t.Fatal(err)
			}
			self, err := os.Executable()
			if err != nil {
				t.Fatal(err)
			}
			cmd := exec.CommandContext(t.Context(), self)
			cmd.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=worker", "RUNTIME_TEST_SPEC="+string(data))
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("worker: %v: %s", err, out)
			}
			var custody contract.Custody
			if err := json.Unmarshal(out, &custody); err != nil {
				t.Fatal(err)
			}
			proc, err := r.Adopt(context.Background(), custody, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = proc.Kill() })
			waitFor(t, "attempt running in overlay", func() bool {
				_, err := os.Stat(filepath.Join(s.Dirs.Work, "ready"))
				return err == nil
			})
			if b, err := os.ReadFile(lower); err != nil || string(b) != "lower" {
				t.Fatalf("lower while overlay was live: %q, %v", b, err)
			}
			if err := r.OverlayViewsIdle(s.Dirs.Root); err == nil {
				t.Fatal("live overlay did not retain a scratch lease")
			}
			if stop == "cancel" {
				if err := proc.Terminate(); err != nil {
					t.Fatal(err)
				}
				if e := waitExitOf(t, proc); e.Code != 9 {
					t.Fatalf("cancel exit: %+v", e)
				}
			} else {
				if err := syscall.Kill(custody.Leader, syscall.SIGKILL); err != nil {
					t.Fatal(err)
				}
				if e := waitExitOf(t, proc); !lostExit(e) {
					t.Fatalf("crashed supervisor exit: %+v", e)
				}
			}
			if !r.Exited(custody) || r.OverlayViewsIdle(s.Dirs.Root) != nil {
				t.Fatal("the stopped attempt retained runtime custody or its overlay lease")
			}
			h := r.host.(linuxHost)
			args := appendOverlayCaps([]string{"--die-with-parent", "--unshare-user", "--dev-bind", "/", "/", "--ro-bind", image, image})
			cmd = exec.CommandContext(t.Context(), h.tool, append(args, "--", r.exe, childArg, "overlay-open", image, view.Root)...)
			if out, err := cmd.CombinedOutput(); err == nil || !strings.Contains(string(out), "mount environment overlay: invalid argument") {
				t.Fatalf("marked volatile workdir was not rejected: %v, %s", err, out)
			}
			if err := makeOverlayTestWorkRemovable(view.Root); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(view.Root); err != nil {
				t.Fatal(err)
			}
			if err := r.PrepareOverlay(t.Context(), view, s.Dirs.Root, s.Isolation); err != nil {
				t.Fatalf("fresh upper and work after recovery: %v", err)
			}
			defer view.Close()
			if files, err := os.ReadDir(filepath.Join(view.Root, "upper")); err != nil || len(files) != 0 {
				t.Fatalf("old upper survived recovery: %v, %v", files, err)
			}
			if b, err := os.ReadFile(lower); err != nil || string(b) != "lower" {
				t.Fatalf("teardown changed lower: %q, %v", b, err)
			}
		})
	}
}

func TestProtectedCopyVerificationRefusesLaunch(t *testing.T) {
	cache := t.TempDir()
	copy := filepath.Join(cache, contract.ImageCopiesDir, "attempt", "main")
	s := spec(t, "true")
	s.ImageCopies = []string{copy}
	plan := func(cache string) (*plan, error) {
		return buildPlan(s, Config{PrivateWheelCache: cache}, "/bin/sh", func(bool) bool { return false })
	}
	if _, err := plan(""); !errors.Is(err, contract.ErrImageCopyUnavailable) {
		t.Fatalf("missing cache mask: %v", err)
	}
	if _, err := plan(cache); !errors.Is(err, contract.ErrImageCopyUnavailable) || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing copy: %v", err)
	}
	if err := os.MkdirAll(copy, 0700); err != nil {
		t.Fatal(err)
	}
	p, err := plan(cache)
	if err != nil {
		t.Fatal(err)
	}
	if err := (linuxHost{enforcer: "landlock"}).admit(p); !errors.Is(err, contract.ErrImageCopyUnavailable) {
		t.Fatalf("missing bubblewrap: %v", err)
	}
}

type failedTeardownHost struct {
	host
	err error
}

func (h failedTeardownHost) newGroup(p *plan) (group, *syscall.SysProcAttr, error) {
	g, attr, err := h.host.newGroup(p)
	if err != nil {
		return nil, nil, err
	}
	return failedTeardownGroup{g, h.err}, attr, nil
}

type failedTeardownGroup struct {
	group
	err error
}

func (g failedTeardownGroup) kill() error {
	return errors.Join(g.group.kill(), g.err)
}

func TestProtectedCopyAttachmentCauseSurvivesFailedTeardown(t *testing.T) {
	const bindRefusal = "protected copy bind refused"
	tool := filepath.Join(t.TempDir(), "bwrap")
	if err := os.WriteFile(tool, []byte("#!/bin/sh\necho '"+bindRefusal+"' >&2\nexit 125\n"), 0700); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cache := t.TempDir()
	copy := filepath.Join(cache, contract.ImageCopiesDir, "attempt", "main")
	if err := os.MkdirAll(copy, 0700); err != nil {
		t.Fatal(err)
	}
	cleanupErr := errors.New("group teardown unconfirmed")
	r := &Runner{cfg: Config{PrivateWheelCache: cache}, exe: exe,
		host: failedTeardownHost{linuxHost{enforcer: "bwrap", tool: tool}, cleanupErr}}
	r.once.Do(func() {})
	s := spec(t, "touch ran")
	s.ImageCopies = []string{copy}
	s.Record = func(contract.Custody) error {
		t.Fatal("recorded custody before attachment")
		return nil
	}
	proc, err := r.Start(t.Context(), s)
	if proc != nil || !errors.Is(err, contract.ErrImageCopyUnavailable) || !errors.Is(err, cleanupErr) ||
		!strings.Contains(err.Error(), bindRefusal) {
		t.Fatalf("expected the bind refusal and unconfirmed teardown, process=%v error=%v", proc, err)
	}
}

func TestProjectWheelOverlayMasksCacheBeforeBindingSelectedImage(t *testing.T) {
	cache := t.TempDir()
	image := filepath.Join(cache, "images", "selected")
	if err := os.MkdirAll(image, 0700); err != nil {
		t.Fatal(err)
	}
	s := spec(t, "true")
	s.EnvOverlay = &contract.EnvironmentOverlay{Image: image, Root: filepath.Join(s.Dirs.Scratch, "environment-view")}
	for _, isolation := range []string{"unsandboxed", "sandboxed"} {
		s.Isolation = isolation
		p, err := buildPlan(s, Config{PrivateWheelCache: cache}, "/bin/sh", func(bool) bool { return false })
		if err != nil {
			t.Fatal(err)
		}
		p.Policy.Tool, p.Policy.Enforcer = "bwrap", "bwrap"
		args, err := confineArgv(p, []string{"/bin/true"})
		if err != nil {
			t.Fatal(err)
		}
		hide := slices.IndexFunc(args, func(arg string) bool { return arg == "--tmpfs" })
		bind := slices.IndexFunc(args, func(arg string) bool { return arg == "--ro-bind" })
		if hide < 0 || hide+1 >= len(args) || args[hide+1] != canonical(cache) ||
			bind <= hide || bind+2 >= len(args) || args[bind+1] != canonical(image) || args[bind+2] != canonical(image) {
			t.Fatalf("%s exposed the wrong cache directories: %v", isolation, args)
		}
	}
}

func TestLegacySupervisorOverlayInvocation(t *testing.T) {
	image := t.TempDir()
	view := contract.EnvironmentOverlay{Image: image, Root: t.TempDir()}
	r := New(Config{}).(*Runner)
	probe := contract.EnvironmentOverlay{Image: image, Root: t.TempDir()}
	requireOverlay(t, r, &probe, "", "unsandboxed")
	probe.Close()
	cleanOverlayTestView(t, view.Root)
	for _, dir := range []string{"upper", "work"} {
		if err := os.Mkdir(filepath.Join(view.Root, dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	h := r.host.(linuxHost)
	// An in-flight supervisor from the previous release can exec the new
	// helper at the installed binary path with this single-view argv.
	cmd := exec.CommandContext(t.Context(), h.tool, "--die-with-parent", "--unshare-user",
		"--dev-bind", "/", "/", "--ro-bind", image, image, "--cap-add", "CAP_SYS_ADMIN",
		"--cap-add", "CAP_DAC_OVERRIDE", "--cap-add", "CAP_FOWNER", "--cap-add", "CAP_SETPCAP",
		"--", r.exe, childArg, "overlay", image, view.Root, "/bin/sh", "-ec", "echo upgraded")
	out, err := cmd.CombinedOutput()
	if err != nil || string(out) != "upgraded\n" {
		t.Fatalf("legacy supervisor lost its launch during upgrade: %v, %s", err, out)
	}
}
