package env

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

// The installer may write only on the bounded volume. Account for the
// backing file before mounting it so installer writes cannot consume new
// space on the worker volume between disk samples.
func (c *Cache) mountBuildVolume(ctx context.Context, stage string, bytes uint64, hold contract.DiskReservation, diskWeight int) (*buildVolume, error) {
	v := &buildVolume{stage: stage, work: filepath.Join(stage, "work"), image: filepath.Join(stage, buildVolumeBacking), bytes: bytes, hold: hold, run: (*exec.Cmd).Run}
	if err := os.MkdirAll(v.work, 0700); err != nil {
		return nil, err
	}
	if runner, ok := c.run.(interface{ RunBuildVolumeCommand(*exec.Cmd, int) error }); ok {
		v.run = func(cmd *exec.Cmd) error { return runner.RunBuildVolumeCommand(cmd, diskWeight) }
	}
	if err := v.create(ctx); err != nil {
		return nil, err
	}
	return v, v.attach(ctx)
}

// buildVolume is the bounded filesystem one build writes to.
type buildVolume struct {
	stage, work, image string
	bytes              uint64
	hold               contract.DiskReservation
	run                func(*exec.Cmd) error
	served             *os.File // Linux: reads EOF once the FUSE server has written everything and exited
}

func (v *buildVolume) attach(ctx context.Context) error {
	if err := v.mount(ctx); err != nil {
		return err
	}
	mounted, err := mountedBuildVolume(v.stage, v.work)
	if err != nil {
		return err
	}
	if !mounted {
		return errors.New("isolated environment build volume did not mount")
	}
	_, total, err := localfs.Usage(v.work)
	if err != nil {
		return err
	}
	if total == 0 || total > v.bytes {
		return errors.New("isolated environment build volume exceeds its disk budget")
	}
	return nil
}

// grow gives a volume that filled up more room and keeps all it holds. No
// installer may be running. The caller has reserved the difference.
func (v *buildVolume) grow(ctx context.Context, bytes uint64) error {
	// Once detached, finish: a canceled resize could leave neither size.
	ctx = context.WithoutCancel(ctx)
	if err := detachBuildVolume(ctx, v.stage, unmountBuildVolume); err != nil {
		return err
	}
	if err := v.settle(); err != nil {
		return err
	}
	more := bytes - v.bytes
	if err := allocateBuildBacking(v.hold, v.image, more, func() (bool, error) { return v.extend(ctx, bytes) }); err != nil {
		return err
	}
	v.bytes = bytes
	return v.attach(ctx)
}

func allocateBuildBacking(hold contract.DiskReservation, path string, bytes uint64, allocate func() (bool, error)) error {
	var allocated bool
	var err error
	if hold != nil {
		allocated, err = hold.Allocate(path, bytes, allocate)
	} else {
		allocated, err = allocate()
	}
	if err == nil && !allocated {
		err = syscall.ENOTSUP
	}
	if err != nil {
		return buildVolumeError("reserve backing file", err)
	}
	return nil
}

func mountedBuildVolume(stage, work string) (bool, error) {
	dev, err := localfs.Device(work)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if errors.Is(err, syscall.ENOTCONN) {
		return true, nil // its FUSE server died; only a detach clears the mount
	}
	if err != nil {
		return false, err
	}
	parent, err := localfs.Device(stage)
	return dev != parent, err
}

// The supervisor must have released the installer before cleanup. Leave
// the stage in place if the mount could not be detached.
func removeBuildStage(ctx context.Context, stage string) error {
	if err := detachBuildVolume(ctx, stage, unmountBuildVolume); err != nil {
		return err
	}
	return os.RemoveAll(stage)
}

func detachBuildVolume(ctx context.Context, stage string, detach func(context.Context, string) error) error {
	work := filepath.Join(stage, "work")
	mounted, err := mountedBuildVolume(stage, work)
	if err != nil {
		return err
	}
	if !mounted {
		return nil
	}
	// Detach finishes before cleanup or publication can use the mount
	// state. Cancellation may still stop publication after this returns.
	ctx = context.WithoutCancel(ctx)
	err = detach(ctx, work)
	// macOS can briefly report a busy volume after the installer exits.
	// Retry only a normal detach and leave the stage intact on failure.
	for range 4 {
		if !errors.Is(err, syscall.EBUSY) {
			break
		}
		time.Sleep(250 * time.Millisecond)
		mounted, checkErr := mountedBuildVolume(stage, work)
		if checkErr != nil || !mounted {
			return checkErr
		}
		err = detach(ctx, work)
	}
	if err != nil {
		return err
	}
	mounted, err = mountedBuildVolume(stage, work)
	if err != nil {
		return err
	}
	if mounted {
		return errors.New("isolated environment build volume is still mounted after detach")
	}
	return nil
}

var buildVolumeProbeKey = hash("isolated environment volume probe")

const probeBytes = 96 << 20

// Exercise the installed runner and the mounted writable tree together.
// Settle a prior probe before starting another one in the same stage.
func (c *Cache) probeBuildVolume(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	stage := c.project.buildStage(buildVolumeProbeKey)
	if err := c.project.cleanPublicBuild(ctx, stage); err != nil {
		return err
	}
	installer, err := c.project.isolatedUV(ctx, true)
	if err != nil {
		if canceled := ctx.Err(); canceled != nil && errors.Is(err, canceled) {
			return canceled
		}
		return isolationSetupFailure(contract.BuildDiagnosticMissingTool, err)
	}
	// Inventory is proved before the queue sends its protected keys. A
	// startup probe has no authority to reclaim space from the cache.
	budget, err := localfs.NewWriteBudget(c.project.root)
	if err != nil {
		return err
	}
	if err := budget.Add("cache/builds/probe/"+buildVolumeBacking, probeBytes); err != nil {
		return err
	}
	if err := budget.Add("cache/builds/probe/"+stepFile, 4096); err != nil {
		return err
	}
	sweep := c.sweep
	if sweep == nil {
		sweep = files.NewSweeper(0)
	}
	hold, err := sweep.Reserve(ctx, contract.DiskWrite{
		Path: filepath.Join(stage, buildVolumeBacking), Bytes: budget.Bytes, NoEvict: true,
	})
	if err != nil {
		return buildVolumeError("probe disk headroom", err)
	}
	defer hold.Release()
	if c.DevVolumeProbe != nil {
		// Keep the reservation through the helper's detach. The helper
		// allocates the backing file on this same worker volume.
		return c.DevVolumeProbe(ctx, installer.path)
	}
	return c.testBuildVolume(ctx, stage, installer, hold)
}

// ProbeDevVolume owns a fresh stage. Only the process that created it
// can reach the detach and removal below.
func ProbeDevVolume(ctx context.Context, root, uv string, runner contract.Runner) *contract.Cause {
	dir := filepath.Join(ProjectWheelCache(root), publicBuilds)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return probeFailure(ctx, err)
	}
	stage := filepath.Join(dir, buildVolumeProbeKey)
	if err := os.Mkdir(stage, 0700); err != nil {
		return probeFailure(ctx, err)
	}
	installer := isolatedUVSource{uv, isolatedUVChecksums[runtime.GOOS+"/"+runtime.GOARCH]}
	c := Cache{run: runner}
	return probeFailure(ctx, c.testBuildVolume(ctx, stage, installer, nil))
}

func (c *Cache) testBuildVolume(ctx context.Context, stage string, installer isolatedUVSource, hold contract.DiskReservation) (err error) {
	finished := freeOnceCanceled(ctx, stage)
	defer func() {
		if !errors.Is(err, errBuildStepStillRunning) {
			defer finished()
			if cleanup := removeBuildStage(ctx, stage); cleanup != nil {
				err = errors.Join(err, isolationSetupFailure(contract.BuildDiagnosticStaging, cleanup))
			}
		}
	}()
	if err := ctx.Err(); err != nil {
		return err
	}
	// Once mounting starts, wait for the helper's actual result before
	// cleanup inspects the mount. Killing an attaching helper can race it.
	mounted, err := c.mountBuildVolume(context.WithoutCancel(ctx), stage, probeBytes, hold, 0)
	if err != nil {
		return err
	}
	volume := mounted.work
	if err := ctx.Err(); err != nil {
		return err
	}
	uv, err := installer.stage(ctx, volume)
	if err != nil {
		return isolationSetupFailure(contract.BuildDiagnosticMissingTool, err)
	}
	work := filepath.Join(volume, "build")
	req := contract.EnvRequest{BackgroundRAM: 128 << 20, OOMScoreAdj: 1000}
	// Redirect inside the sandbox so the version check also proves the
	// sandbox can write to the mounted build directory.
	argv := []string{"/bin/sh", "-c", `exec "$1" --version > .probe`, "probe", uv}
	if _, err := c.runIsolatedBuildStep(ctx, stage, work, uv, argv, buildEnv(work, work), req, installerLock{}); err != nil {
		return fmt.Errorf("isolated build probe: %w", err)
	}
	data, err := os.ReadFile(filepath.Join(work, ".probe"))
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return errors.New("isolated build probe did not write to the mounted stage")
	}
	return nil
}

func buildVolumeError(op string, err error) error {
	return fmt.Errorf("isolated environment staging %s: %w", op, err)
}
