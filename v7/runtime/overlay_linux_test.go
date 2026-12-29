package runtime

import (
	"context"
	"encoding/binary"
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

func requireNPMOverlayCI(t *testing.T, reason string) {
	t.Helper()
	if os.Getenv("MYCE_TEST_REQUIRE_NPM_OVERLAY") == "1" {
		t.Fatal(reason)
	}
	t.Skip(reason)
}

func TestNPMModulesView(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		requireNPMOverlayCI(t, "bubblewrap is required for npm cache protection")
	}
	node, err := exec.LookPath("node")
	if err != nil {
		requireNPMOverlayCI(t, "Node is required for the module-resolution fixture")
	}
	for _, tc := range []struct {
		name  string
		slice string
	}{
		{name: "read-only"},
		{name: "cgroup", slice: testSlice()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			private := tc.name != "read-only"
			if tc.name == "cgroup" && tc.slice == "" {
				requireNPMOverlayCI(t, "requires a delegated memory cgroup")
			}
			r := New(Config{Slice: tc.slice}).(*Runner)
			t.Run("copied", func(t *testing.T) { testNPMModulesView(t, r, node, private, false) })
			t.Run("linked", func(t *testing.T) { testNPMModulesView(t, r, node, private, true) })
		})
	}
}

func testNPMModulesView(t *testing.T, r *Runner, node string, private, linked bool) {
	for _, isolation := range []string{"sandboxed", "unsandboxed"} {
		s := spec(t, "")
		cache := filepath.Join(s.Dirs.Root, "npm-workspaces")
		modules := filepath.Join(cache, "node_modules")
		pkg := filepath.Join(modules, "fixture")
		registry := filepath.Join(s.Dirs.Root, "npm-cache")
		if linked {
			pkg = filepath.Join(registry, "node_modules", "fixture")
		}
		if err := os.MkdirAll(modules, 0o700); err != nil {
			t.Fatal(err)
		}
		if linked {
			if err := os.Symlink(pkg, filepath.Join(modules, "fixture")); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.MkdirAll(pkg, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(pkg, "index.js"), []byte("module.exports = {};"), 0o600); err != nil {
			t.Fatal(err)
		}
		workspace := filepath.Join(s.Dirs.Work, "packages", "app")
		if err := os.MkdirAll(workspace, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(workspace, "index.js"), []byte("module.exports = 42;"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(workspace, filepath.Join(modules, "app")); err != nil {
			t.Fatal(err)
		}
		for _, dir := range []string{s.Dirs.Work, workspace} {
			if err := os.Symlink(modules, filepath.Join(dir, "node_modules")); err != nil {
				t.Fatal(err)
			}
		}
		s.Isolation, s.Workdir = isolation, workspace
		s.PreserveScratch = true // as used by GPU translation and resident pipelines
		s.ReadOnly, s.ReadRoots = []string{cache}, []string{cache, node}
		if linked {
			s.ReadOnly = append(s.ReadOnly, registry)
			s.ReadRoots = append(s.ReadRoots, registry)
		}
		s.NPMModules = modules
		s.Env[contract.EnvScratch] = s.Dirs.Scratch
		s.Command = []string{node, "-e", `
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const { createRequire } = require('node:module');
const root = createRequire(path.resolve('../../package.json'));
const modules = fs.realpathSync('node_modules');
assert.equal(fs.realpathSync('../../node_modules'), modules);
assert.equal(require.resolve('app'), fs.realpathSync('index.js'));
assert.equal(require('app'), 42);
assert.equal(require.resolve('fixture'), root.resolve('fixture'));
assert.equal(require('fixture'), root('fixture'));
import('fixture').then(dep => assert.equal(dep.default, root('fixture')));
assert.equal(fs.existsSync('node_modules/.vite-temp'), false);
fs.writeFileSync(path.join(process.env.MYCE_SCRATCH_DIR, 'report'), 'visible');
if (process.argv[1] === 'false') {
  assert.throws(() => fs.mkdirSync('node_modules/.vite-temp'), { code: 'EROFS' });
} else {
  fs.mkdirSync('node_modules/.vite-temp');
  fs.writeFileSync('node_modules/.vite-temp/config.mjs', 'export default {}');
  fs.mkdirSync('node_modules/.cache');
  fs.writeFileSync('node_modules/.cache/result', 'writable');
  if (process.argv[2] === 'true') {
    assert.throws(() => fs.writeFileSync('node_modules/fixture/index.js', ''), { code: 'EROFS' });
  } else {
    fs.writeFileSync('node_modules/fixture/index.js', 'module.exports = "private";');
    assert.equal(fs.readFileSync(require.resolve('fixture'), 'utf8'), 'module.exports = "private";');
  }
}
`, strconv.FormatBool(private), strconv.FormatBool(linked)}
		logs := &logBuf{}
		s.Logs = logs
		var status contract.EnvironmentView
		s.EnvironmentStatus = func(view contract.EnvironmentView) { status = view }
		began := time.Now()
		proc := start(t, r, s)
		t.Logf("%s launch setup: %v", isolation, time.Since(began))
		exit := waitExitOf(t, proc)
		if exit.Code != 0 {
			t.Fatalf("%s npm command: %+v\n%s\nstatus: %+v", isolation, exit, logs.String(), status)
		}
		if private && status.NPMReason != "" || !private && !strings.Contains(status.NPMReason, "node_modules stays read-only") {
			t.Fatalf("npm view status: %+v", status)
		}
		if got, err := os.ReadFile(filepath.Join(s.Dirs.Scratch, "report")); err != nil || string(got) != "visible" {
			t.Fatalf("scratch report = %q, %v", got, err)
		}
		if got, err := os.ReadFile(filepath.Join(pkg, "index.js")); err != nil || string(got) != "module.exports = {};" {
			t.Fatalf("shared package = %q, %v", got, err)
		}
	}
}

func TestNPMModulesViewSurvivesAdoptionAndChargesMemory(t *testing.T) {
	slice := testSlice()
	if sandboxMode().enforcer != "bwrap" || slice == "" {
		requireNPMOverlayCI(t, "requires bubblewrap and a delegated memory cgroup")
	}
	r := New(Config{Slice: slice}).(*Runner)
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	cache := t.TempDir()
	modules := filepath.Join(cache, "node_modules")
	if err := os.Mkdir(modules, 0o700); err != nil {
		t.Fatal(err)
	}
	s := spec(t, `set -eu
dd if=/dev/zero of="$MODULES/private" bs=1M count=24 status=none
touch ready
while [ ! -f check ]; do sleep 0.05; done
test "$(wc -c < "$MODULES/private")" = 25165824
touch checked
exec sleep 60
`)
	s.NPMModules, s.ReadRoots, s.ReadOnly = modules, []string{cache}, []string{cache}
	s.Env["MODULES"] = modules
	s.MemoryLimit = 128 << 20
	custody := startInDepartedWorker(t, s)
	p, err := r.Adopt(t.Context(), custody, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Kill() })
	ready := func(name string) {
		t.Helper()
		waitFor(t, name, func() bool {
			_, err := os.Stat(filepath.Join(s.Dirs.Work, name))
			return err == nil
		})
	}
	ready("ready")
	group := strings.TrimPrefix(custody.Group, "cgroup:")
	stat, err := os.ReadFile(filepath.Join(group, "memory.stat"))
	if err != nil {
		t.Fatal(err)
	}
	shmem := uint64(0)
	for _, line := range strings.Split(string(stat), "\n") {
		if value, ok := strings.CutPrefix(line, "shmem "); ok {
			shmem, err = strconv.ParseUint(value, 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if shmem < 24<<20 {
		t.Fatalf("job has %d bytes of charged shared memory after writing 24 MiB", shmem)
	}
	t.Logf("job cgroup charged %d bytes of shared memory after writing 24 MiB", shmem)
	if err := os.WriteFile(filepath.Join(s.Dirs.Work, "check"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ready("checked")
	hog := spec(t, `exec dd if=/dev/zero of="$MODULES/private" bs=1M count=64 status=none`)
	hog.NPMModules, hog.ReadRoots, hog.ReadOnly = modules, s.ReadRoots, s.ReadOnly
	hog.Env["MODULES"] = modules
	hog.MemoryLimit = 40 << 20
	if exit := waitExitOf(t, start(t, r, hog)); !exit.OOM || !exit.MemoryLimitHit {
		t.Fatalf("writes beyond the job's memory cap: %+v", exit)
	}
	if !p.(*process).LiveTree() {
		t.Fatal("the adopted sibling died when another job met its memory cap")
	}
	if err := p.Kill(); err != nil {
		t.Fatal(err)
	}
	waitExitOf(t, p)
	for _, path := range []string{filepath.Join(modules, "private"), filepath.Join(s.Dirs.Root, ".myce-volatile")} {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("private writes or their upper survived cancellation: %v", err)
		}
	}
}

func TestNPMModulesAttachRefusalKeepsLowerReadOnly(t *testing.T) {
	r := New(Config{}).(*Runner)
	if err := r.init(); err != nil {
		t.Fatal(err)
	}
	h := r.host.(linuxHost)
	if h.enforcer != "bwrap" {
		requireNPMOverlayCI(t, "bubblewrap is required for npm cache protection")
	}
	cache := t.TempDir()
	modules := filepath.Join(cache, "node_modules")
	if err := os.Mkdir(modules, 0o700); err != nil {
		t.Fatal(err)
	}
	status, err := os.CreateTemp(t.TempDir(), "status")
	if err != nil {
		t.Fatal(err)
	}
	defer status.Close()
	badMount, err := os.Open(os.DevNull)
	if err != nil {
		t.Fatal(err)
	}
	defer badMount.Close()
	p := &plan{Exe: r.exe, PreparedOverlays: true,
		VolatileOverlays: []contract.EnvironmentOverlay{{Image: modules, MemoryUpper: true}},
		Policy: policy{Tool: h.tool, Enforcer: h.enforcer, Sandbox: true,
			Read: canonicalAll(append(systemRoots(false), cache)),
		},
	}
	argv, err := confineArgv(p, []string{"/bin/sh", "-ec", `test -d "$1"; if touch "$1/changed"; then exit 1; fi`, "check", modules})
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), argv[0], argv[1:]...)
	cmd.Env, cmd.Dir, cmd.ExtraFiles = []string{}, "/", []*os.File{status, badMount}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("read-only fallback: %v\n%s", err, out)
	}
	data, err := os.ReadFile(status.Name())
	if err != nil {
		t.Fatal(err)
	}
	var result launchStatus
	if err := json.Unmarshal(data, &result); err != nil || !result.TemporaryFallback {
		t.Fatalf("missing attachment fallback: %s, %v", data, err)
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
mounts = [line.split() for line in open("/proc/self/mountinfo")]
for directory in (tmp, scratch):
    assert any(m[4] == directory and "overlay" in m and {"volatile", "fsync=volatile"}.intersection(m[-1].split(","))
               for m in mounts), [m for m in mounts if m[4] == directory]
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
    f.seek(5 << 30)
    f.write(b"x")
    f.flush()
    os.fsync(f.fileno())
    assert os.fstat(f.fileno()).st_size == (5 << 30) + 1
    assert os.fstat(f.fileno()).st_blocks * 512 < 1 << 20
def direct_write(directory):
    fd = os.open(os.path.join(directory, "direct"), os.O_CREAT | os.O_WRONLY | os.O_DIRECT, 0o600)
    try:
        with mmap.mmap(-1, 4096) as aligned:
            assert os.write(fd, aligned) == 4096
    finally:
        os.close(fd)
direct_write(tmp)
direct_write(scratch)
source = os.path.join(scratch, "moved")
dest = os.path.join(work, "moved")
with open(source, "wb") as f:
    f.write(b"moved from volatile scratch")
    f.flush()
    os.fsync(f.fileno())
try:
    os.rename(source, dest)
    raise AssertionError("expected cross-mount rename")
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
if shutil.which("qemu-img") and shutil.which("qemu-io"):
    image = os.path.join(scratch, "qemu-direct.qcow2")
    subprocess.run(["qemu-img", "create", "-f", "qcow2", image, "16M"], check=True)
    subprocess.run(["qemu-io", "-t", "none", "-f", "qcow2", "-c", "write -P 0x42 0 4096",
                    "-c", "read -P 0x42 0 4096", image], check=True)
    print("verified direct QEMU I/O")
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
	if _, err := exec.LookPath("qemu-io"); err == nil && !strings.Contains(logs.String(), "verified direct QEMU I/O") {
		t.Fatal("QEMU did not verify the image in scratch")
	}
	if status.Method != "overlayfs_volatile" {
		t.Fatalf("temporary storage status = %+v", status)
	}
	if got, err := os.ReadFile(filepath.Join(s.Dirs.Work, "moved")); err != nil || string(got) != "moved from volatile scratch" {
		t.Fatalf("moved output = %q, %v", got, err)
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

func startInDepartedWorker(t *testing.T, s contract.ProcessSpec) contract.Custody {
	t.Helper()
	data, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(t.Context(), self)
	cmd.Env = append(os.Environ(), "RUNTIME_TEST_ROLE=worker", "RUNTIME_TEST_SPEC="+string(data), "RUNTIME_TEST_SLICE="+testSlice())
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("worker: %v: %s", err, out)
	}
	var custody contract.Custody
	if err := json.Unmarshal(out, &custody); err != nil {
		t.Fatal(err)
	}
	return custody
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
printf more >> "$TMPDIR/live"
test "$(cat "$TMPDIR/live")" = livemore
printf adopted > result`)
	s.Isolation = "sandboxed"
	s.Env[contract.EnvScratch] = s.Dirs.Scratch
	s.Env["TMPDIR"] = s.Dirs.Tmp
	custody := startInDepartedWorker(t, s)
	var logs logBuf
	p2, err := New(Config{}).Adopt(t.Context(), custody, &logs, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer p2.Kill()
	waitFor(t, "adoptable command", func() bool {
		_, err := os.Stat(filepath.Join(s.Dirs.Work, "ready"))
		return err == nil
	})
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
	custody := startInDepartedWorker(t, s)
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
		Image: t.TempDir(),
		Root:  filepath.Join(s.Dirs.Scratch, "missing-environment-view"),
	}
	base := filepath.Join(s.Dirs.Root, ".myce-volatile")
	if err := os.Mkdir(base, 0700); err != nil {
		t.Fatal(err)
	}
	events, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(events)
	if _, err := unix.InotifyAddWatch(events, base, unix.IN_CREATE|unix.IN_ONLYDIR); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Start(t.Context(), s); !errors.Is(err, contract.ErrPublicViewUnavailable) {
		t.Fatalf("expected the missing environment attachment to refuse the launch: %v", err)
	}
	var event [4096]byte
	n, err := unix.Read(events, event[:])
	if err != nil || n < unix.SizeofInotifyEvent || binary.NativeEndian.Uint32(event[4:8])&unix.IN_CREATE == 0 {
		t.Fatalf("launch did not create a volatile view before it failed: %v", err)
	}
	if _, err := os.Stat(base); !errors.Is(err, os.ErrNotExist) {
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

func TestLateCleanupKeepsNextLaunch(t *testing.T) {
	root := t.TempDir()
	base := filepath.Join(root, ".myce-volatile")
	old, next := filepath.Join(base, "old"), filepath.Join(base, "next")
	for _, dir := range []string{old, next} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
	}
	cleanupVolatileOverlays(&plan{Dirs: contract.AttemptDirs{Root: root},
		VolatileOverlays: []contract.EnvironmentOverlay{{Root: old}}})
	if _, err := os.Stat(old); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old view survived cleanup: %v", err)
	}
	if _, err := os.Stat(next); err != nil {
		t.Fatalf("old launch removed the new view: %v", err)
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
assert len(samples) >= 10
# The opt-in trial runs on a local SSD. Fail on prolonged stalls, even
# when the peer eventually completes and the writer exits successfully.
assert samples[len(samples)*99//100] < 250 and samples[-1] < 1000, samples[-10:]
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
tmp = os.environ["TMPDIR"]
assert any(m[4] == tmp and "overlay" in m and {"volatile", "fsync=volatile"}.intersection(m[-1].split(",")) for m in map(str.split, open("/proc/self/mountinfo")))
path = os.path.join(tmp, "twenty-gib")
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
	writer.Env["TMPDIR"] = writer.Dirs.Tmp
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

func TestTemporaryAttachRefusal(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("needs bubblewrap")
	}
	for _, withImage := range []bool{false, true} {
		for _, index := range []int{-1, 0, 1} {
			t.Run(fmt.Sprintf("image=%t/mount=%d", withImage, index), func(t *testing.T) {
				r := New(Config{}).(*Runner)
				if err := r.init(); err != nil {
					t.Fatal(err)
				}
				s := spec(t, `set -eu
echo retained > "$TMPDIR/file"
echo retained > "$MYCE_SCRATCH_DIR/file"
if [ -n "${IMAGE:-}" ]; then echo changed > "$IMAGE/test"; fi`)
				s.Isolation = "sandboxed"
				s.Env["TMPDIR"] = s.Dirs.Tmp
				s.Env[contract.EnvScratch] = s.Dirs.Scratch
				fd := 4 + index
				if withImage {
					view := &contract.EnvironmentOverlay{Image: t.TempDir(), Root: filepath.Join(s.Dirs.Scratch, "view")}
					requireOverlay(t, r, view, s.Dirs.Root, s.Isolation)
					s.EnvOverlay = view
					s.Env["IMAGE"] = view.Image
					s.ReadRoots = []string{view.Image}
					fd++
				}
				// Spoil exactly one launch descriptor after the standalone
				// proofs. Exercise the real move_mount and rollback.
				h := r.host.(linuxHost)
				script := fmt.Sprintf("#!/bin/sh\ncase \" $* \" in *' --temporary '*) exec %d</dev/null;; esac\nexec %q \"$@\"\n", fd, h.tool)
				wantReason := "attached"
				if index < 0 {
					// A kernel or policy refusal during preparation must
					// have the same ordinary-directory behavior.
					script = fmt.Sprintf("#!/bin/sh\ncase \" $* \" in *' overlay-open-volatile '*) exit 1;; esac\nexec %q \"$@\"\n", h.tool)
					wantReason = "unavailable"
				}
				h.tool = filepath.Join(t.TempDir(), "bwrap")
				if err := os.WriteFile(h.tool, []byte(script), 0700); err != nil {
					t.Fatal(err)
				}
				r.host = h
				var status contract.EnvironmentView
				s.EnvironmentStatus = func(v contract.EnvironmentView) { status = v }
				s.Record = func(contract.Custody) error {
					if status.Method != "filesystem" || !strings.Contains(status.Reason, wantReason) {
						return fmt.Errorf("no fallback before custody: %+v", status)
					}
					return nil
				}
				if exit := waitExitOf(t, start(t, r, s)); exit.Code != 0 {
					t.Fatalf("late fallback: %+v", exit)
				}
				for _, dir := range []string{s.Dirs.Tmp, s.Dirs.Scratch} {
					if b, err := os.ReadFile(filepath.Join(dir, "file")); err != nil || string(b) != "retained\n" {
						t.Fatalf("ordinary directory: %q, %v", b, err)
					}
				}
				if withImage {
					if _, err := os.Stat(filepath.Join(s.EnvOverlay.Root, "upper", "test")); err != nil {
						t.Fatalf("lost environment overlay: %v", err)
					}
				}
			})
		}
	}
}

func TestNestedOverlayUsesWorkWhenScratchUpperRefused(t *testing.T) {
	if sandboxMode().enforcer != "bwrap" {
		t.Skip("needs bubblewrap")
	}
	s := spec(t, `set -eu
exec bwrap --unshare-user --uid 0 --gid 0 --cap-add ALL --dev-bind / / sh -ec '
    grep -F " $MYCE_SCRATCH_DIR " /proc/self/mountinfo | grep " - overlay " | grep -Eq "(,|=)volatile(,|$)"
    mkdir lower merged
    echo lower > lower/source
    nested() {
        mkdir "$1/upper" "$1/work"
        mount -t overlay overlay -o "lowerdir=$PWD/lower,upperdir=$1/upper,workdir=$1/work,userxattr" merged
    }
    root="$MYCE_SCRATCH_DIR"
    if ! nested "$root"; then
        root="$MYCE_WORK_DIR"
        nested "$root"
    fi
    test "$(stat -f -c %T merged)" = overlayfs
    test "$(cat merged/source)" = lower
    echo nested > merged/source
    test "$(cat "$root/upper/source")" = nested
    test "$(cat lower/source)" = lower
    umount merged
    chmod -R u+rwx "$root/work"
'`)
	s.Env[contract.EnvScratch] = s.Dirs.Scratch
	s.Env["MYCE_WORK_DIR"] = s.Dirs.Work
	var logs logBuf
	s.Logs = &logs
	if e := waitExitOf(t, start(t, New(Config{}), s)); e.Code != 0 {
		t.Fatalf("nested mount failed: %+v\n%s", e, logs.String())
	}
	t.Log(logs.String())
}

func TestMemoryRefusalDrainsAttachedLauncher(t *testing.T) {
	// This confiner reports readiness, then stays in the supervisor's
	// session. Losing the control pipe alone does not end it.
	tool := filepath.Join(t.TempDir(), "bwrap")
	if err := os.WriteFile(tool, []byte("#!/bin/sh\nprintf '{\"ready\":true}\\n' >&3\nexec /bin/sleep 3\n"), 0700); err != nil {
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
	r := &Runner{cfg: Config{PrivateWheelCache: cache}, exe: exe,
		host: linuxHost{enforcer: "bwrap", tool: tool}}
	r.once.Do(func() {})
	s := spec(t, "touch ran")
	s.Dirs.Tmp, s.Dirs.Scratch = s.Dirs.Work, s.Dirs.Work
	s.ImageCopies = []string{copy}
	recorded := false
	s.Record = func(contract.Custody) error {
		recorded = true
		return contract.ErrLaunchRAM
	}
	proc, err := r.Start(t.Context(), s)
	if !recorded || proc != nil || !errors.Is(err, contract.ErrLaunchRAM) {
		t.Fatalf("attached launch refusal: custody recorded %t, process %v, error %v", recorded, proc, err)
	}
}
