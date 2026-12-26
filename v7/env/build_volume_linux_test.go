package env

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

func TestIsolatedBuildRejectsLinksOutsideWheelCache(t *testing.T) {
	requireBuildVolume(t)
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	runner := &stepRunner{install: func(spec contract.ProcessSpec) error {
		venv := spec.Env["UV_PROJECT_ENVIRONMENT"]
		if err := os.Rename(filepath.Join(spec.Workdir, "venv"), venv); err != nil {
			return err
		}
		return os.Link(filepath.Join(venv, "bin", "python"), filepath.Join(spec.Workdir, "alias"))
	}}
	c := newCacheAt(t.TempDir(), nil, runner, nil)
	c.fixedStaging = 96 << 20
	r := sourceLockFixture(t, "registry")
	r.Key = isolatedImageKey(r, "fixture")
	_, err := c.buildIsolated(t.Context(), contract.EnvRequest{Recipe: r}, io.Discard)
	var failure *contract.CauseError
	if !errors.As(err, &failure) || failure.Cause.DetailCode != contract.BuildDiagnosticIntegrity ||
		!strings.Contains(failure.Err.Error(), "hard link") {
		t.Fatalf("expected rejection of surviving hard link, got %v", err)
	}
}

// The kernel charges the image's writeback to whichever cgroup dirtied it
// first, so a helper in the build's disk group must create it.
func TestBuildVolumeImageCreatedByHelper(t *testing.T) {
	requireBuildVolume(t)
	stage := t.TempDir()
	image := filepath.Join(stage, buildVolumeBacking)
	stop := errors.New("stop after the first helper")
	v := &buildVolume{image: image}
	v.run = func(cmd *exec.Cmd) error {
		if _, err := os.Stat(image); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("the worker created the image before %v: %v", cmd.Args, err)
		}
		if err := cmd.Run(); err != nil {
			return err
		}
		_, err := os.Stat(image)
		return errors.Join(err, stop)
	}
	if err := v.create(t.Context(), 1<<20); !errors.Is(err, stop) || errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("first helper did not create the image: %v", err)
	}
}

func TestIsolatedBuildGitLockExcludesSecondOpen(t *testing.T) {
	requireBuildVolume(t)
	run := runtime.New(runtime.Config{}).(*runtime.Runner)
	if !run.IsolatesBuilds() {
		if os.Getenv("MYCE_TEST_REQUIRE_BWRAP") == "1" {
			t.Fatal("requires bubblewrap")
		}
		t.Skip("requires bubblewrap")
	}
	stage := t.TempDir()
	t.Cleanup(func() {
		if err := removeBuildStage(t.Context(), stage); err != nil {
			t.Error(err)
		}
	})
	volume, err := (&Cache{}).mountBuildVolume(t.Context(), stage, 96<<20, 0, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	// uv publishes a temporary lock file by hard link when renameat2
	// with RENAME_NOREPLACE is unavailable. It locks the original fd.
	const script = `
		set -eu
		dir="$UV_CACHE_DIR/git-v0/locks"
		mkdir -p "$dir"
		exec 9>"$dir/tmp"
		ln "$dir/tmp" "$dir/repo"
		rm "$dir/tmp"
		flock -x 9
		status=0
		flock -n -E 42 "$dir/repo" true || status=$?
		test "$status" = 42
	`
	work := filepath.Join(volume.work, "build")
	c := &Cache{run: run}
	_, err = c.runIsolatedBuildStep(t.Context(), stage, work, "/bin/sh", []string{"/bin/sh", "-c", script},
		buildEnv(work, work), contract.EnvRequest{}, installerLock{})
	if err != nil {
		t.Fatalf("Git cache lock did not exclude a second open: %v", err)
	}
}

func TestBuildVolumeAllowsGitPackCreation(t *testing.T) {
	requireBuildVolume(t)
	c := &Cache{}
	var group string
	if os.Getenv("RUNTIME_TEST_SLICE") == "self" {
		data, err := os.ReadFile("/proc/self/cgroup")
		if err != nil {
			t.Fatal(err)
		}
		slice := filepath.Join("/sys/fs/cgroup", strings.TrimPrefix(strings.TrimSpace(string(data)), "0::"))
		c.run = runtime.New(runtime.Config{Slice: slice})
		group = filepath.Join(slice, "env-volume-io-2")
	}
	stage := t.TempDir()
	t.Cleanup(func() {
		if err := removeBuildStage(t.Context(), stage); err != nil {
			t.Error(err)
		}
	})
	v, err := c.mountBuildVolume(t.Context(), stage, 96<<20, 0, nil, contract.Share("experiment", "normal"))
	if err != nil {
		t.Fatal(err)
	}
	if group != "" {
		data, err := os.ReadFile(filepath.Join(group, "io.weight"))
		if first, _, _ := strings.Cut(string(data), "\n"); err != nil || first != "default 2" {
			t.Fatalf("FUSE cgroup io.weight = %q, %v", data, err)
		}
		data, err = os.ReadFile(filepath.Join(group, "cgroup.procs"))
		if err != nil || len(strings.Fields(string(data))) != 1 {
			t.Fatalf("FUSE cgroup must hold the daemon: %q, %v", data, err)
		}
		comm, err := os.ReadFile(filepath.Join("/proc", strings.TrimSpace(string(data)), "comm"))
		if err != nil || strings.TrimSpace(string(comm)) != "fuse2fs" {
			t.Fatalf("FUSE cgroup member = %q, %v", comm, err)
		}
	}
	name := filepath.Join(v.work, "tmp_pack")
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0444)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.WriteString("pack")
	if err := errors.Join(writeErr, f.Close()); err != nil {
		t.Fatal(err)
	}
	if f, err := os.OpenFile(name, os.O_WRONLY, 0); !errors.Is(err, fs.ErrPermission) {
		if err == nil {
			f.Close()
		}
		t.Fatalf("a new write open must respect the file mode: %v", err)
	}
}

// A stopped fuse2fs answers nothing, and a call waiting on it can't be killed.
func TestBuildVolumeAbortFreesAStalledCall(t *testing.T) {
	requireBuildVolume(t)
	stage := t.TempDir()
	volume, err := (&Cache{}).mountBuildVolume(t.Context(), stage, 96<<20, 0, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	image := filepath.Join(stage, buildVolumeBacking)
	var helper int
	procs, _ := filepath.Glob("/proc/[0-9]*/cmdline")
	for _, p := range procs {
		if raw, err := os.ReadFile(p); err == nil && strings.HasPrefix(string(raw), "fuse2fs\x00") && strings.Contains(string(raw), image) {
			helper, _ = strconv.Atoi(filepath.Base(filepath.Dir(p)))
		}
	}
	if helper == 0 {
		t.Fatal("no fuse2fs serves the volume")
	}
	if err := syscall.Kill(helper, syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	defer syscall.Kill(helper, syscall.SIGKILL)
	// It can still answer until the kernel has stopped each of its threads.
	for stopped := false; !stopped; time.Sleep(time.Millisecond) {
		stopped = true
		tasks, _ := filepath.Glob(fmt.Sprintf("/proc/%d/task/*/stat", helper))
		for _, task := range tasks {
			raw, _ := os.ReadFile(task)
			_, state, _ := strings.Cut(string(raw), ") ")
			stopped = stopped && strings.HasPrefix(state, "T")
		}
	}
	stalled := make(chan error, 1)
	go func() { stalled <- os.WriteFile(filepath.Join(volume.work, "file"), []byte("x"), 0o600) }()
	select {
	case err := <-stalled:
		t.Fatalf("a stopped helper answered: %v", err)
	case <-time.After(time.Second):
	}
	if err := abortBuildVolume(stage); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-stalled:
		if err == nil {
			t.Fatal("a write to an aborted volume succeeded")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the call is still waiting on the stopped helper")
	}
	if err := removeBuildStage(t.Context(), stage); err != nil {
		t.Fatal(err)
	}
}

type isolatedProbeRunner struct{ contract.Runner }

func (isolatedProbeRunner) IsolatesBuilds() bool { return true }

func TestIsolatedBuildStatusNamesMissingFuse2fs(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	c := &Cache{project: &Cache{}, run: isolatedProbeRunner{}}
	if reason := c.IsolatedBuildStatus(t.Context()); reason == nil || !strings.Contains(reason.Reason, "fuse2fs") {
		t.Fatalf("wanted the missing staging dependency in inventory, got %+v", reason)
	}
}

func TestPrepareWithdrawsIsolationWhenFuse2fsDisappears(t *testing.T) {
	bin := t.TempDir()
	fuse := filepath.Join(bin, "fuse2fs")
	if err := os.WriteFile(fuse, []byte("#!/bin/sh\n"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	c := NewWithProjectWheels(t.TempDir(), nil, isolatedProbeRunner{}, nil, nil).(*Cache)
	if !c.hasIsolatedBuildRuntime() {
		t.Fatal("fixture must have a build runtime")
	}
	if err := os.Remove(fuse); err != nil {
		t.Fatal(err)
	}
	r := sourceLockFixture(t, "registry")
	r.ImageKey = isolatedImageKey(r, "fixture")
	r.Key = r.ImageKey
	_, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r})
	var failure *contract.CauseError
	if !errors.As(err, &failure) || failure.Cause.Code != contract.CauseIsolatedBuildUnavailable ||
		failure.Cause.DetailCode != contract.BuildDiagnosticStaging ||
		!strings.Contains(failure.Cause.Reason, "fuse2fs") {
		t.Fatalf("expected capability withdrawal with the missing prerequisite, got %v", err)
	}
}

func TestPrepareWithdrawsIsolationWithoutFuseAccess(t *testing.T) {
	if dev, err := os.OpenFile("/dev/fuse", os.O_RDWR, 0); err == nil {
		dev.Close()
		t.Skip("requires a test host without access to /dev/fuse")
	}
	bin := t.TempDir()
	for _, tool := range []string{"fuse2fs", "fusermount3", "mke2fs"} {
		if err := os.WriteFile(filepath.Join(bin, tool), []byte("#!/bin/sh\n"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin)
	c := NewWithProjectWheels(t.TempDir(), nil, isolatedProbeRunner{}, nil, nil).(*Cache)
	r := sourceLockFixture(t, "registry")
	r.ImageKey = isolatedImageKey(r, "fixture")
	r.Key = r.ImageKey
	_, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r})
	var failure *contract.CauseError
	if !errors.As(err, &failure) || failure.Cause.Code != contract.CauseIsolatedBuildUnavailable ||
		failure.Cause.DetailCode != contract.BuildDiagnosticStaging ||
		failure.Cause.Reason != "bounded staging requires read and write access to /dev/fuse" {
		t.Fatalf("expected capability withdrawal with the device prerequisite, got %v", err)
	}
}

// Another process can have a file of the volume open for a moment after the
// installer is gone: a child between its fork and its exec does.
func TestABusyBuildVolumeIsDetachedOnceItIsFree(t *testing.T) {
	requireBuildVolume(t)
	stage := t.TempDir()
	volume, err := (&Cache{}).mountBuildVolume(t.Context(), stage, 96<<20, 0, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	held, err := os.Open(volume.work)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { held.Close(); removeBuildStage(t.Context(), stage) })
	if err := unmountBuildVolume(t.Context(), volume.work); !errors.Is(err, syscall.EBUSY) {
		t.Errorf("a volume in use: %v", err)
	}
	time.AfterFunc(400*time.Millisecond, func() { held.Close() })
	if err := removeBuildStage(t.Context(), stage); err != nil {
		t.Fatal(err)
	}
}
