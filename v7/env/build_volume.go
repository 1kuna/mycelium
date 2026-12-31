package env

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

// buildVolume is the filesystem one build writes to. It is as large as the
// build could grow, on a sparse image, and ballast files fill all of it
// except the bytes granted so far. Releasing ballast gives a running installer
// more room at once. The filesystem itself refuses a write past the grant, so
// the installer can't consume unreserved space between two disk samples.
type buildVolume struct {
	work, image string
	bytes       uint64 // granted, and reserved on the machine's disk
	written     uint64 // of those, already on the machine's disk
	hold        contract.DiskReservation
	run         func(*exec.Cmd) error
	ballast     []ballastFile
}

type ballastFile struct {
	path  string
	bytes uint64
	open  *os.File // macOS: keeps the space allocated
}

// buildVolumes finds the open ballast of a mounted volume, which would keep
// it from detaching. Every detach goes by path, even one after a late exit.
var buildVolumes sync.Map // mount point to *buildVolume

func (v *buildVolume) closeBallast() {
	for i := range v.ballast {
		if file := v.ballast[i].open; file != nil {
			file.Close()
		}
	}
	v.ballast = nil
}

const volumeUnit = 1 << 20

// mountBuildVolume grants bytes of a volume which can grow to capacity.
func (c *Cache) mountBuildVolume(ctx context.Context, stage string, bytes, capacity uint64, hold contract.DiskReservation, diskWeight int) (*buildVolume, error) {
	v := &buildVolume{work: filepath.Join(stage, "work"), image: filepath.Join(stage, buildVolumeBacking), bytes: bytes, hold: hold, run: (*exec.Cmd).Run}
	if err := os.MkdirAll(v.work, 0700); err != nil {
		return nil, err
	}
	if runner, ok := c.run.(interface{ RunBuildVolumeCommand(*exec.Cmd, int) error }); ok {
		v.run = func(cmd *exec.Cmd) error { return runner.RunBuildVolumeCommand(cmd, diskWeight) }
	}
	if err := v.create(ctx, max(bytes, capacity)/volumeUnit*volumeUnit); err != nil {
		return nil, err
	}
	mounted, err := mountedBuildVolume(stage, v.work)
	if err != nil {
		return nil, err
	}
	if !mounted {
		return nil, errors.New("isolated environment build volume did not mount")
	}
	buildVolumes.Store(v.work, v)
	return v, v.fill(ctx)
}

// smallCapacity is a volume size that costs fuse2fs little more for each file
// than a volume of 1 GiB, and which few environments outgrow.
const smallCapacity = 16 << 30

// buildCapacity is the most a volume that starts at staging can grow to. Don't
// size it by the machine's room. fuse2fs works on the whole volume's block maps
// for every file it closes: at 200 GiB, six times as long as at 1 GiB. Growing
// also makes room by evicting, so what is free now is no limit either.
//
// On macOS the free space now does bound it. A volume there never shows more
// than its disk has free, so ballast can't fill more, and an installer could
// write to whatever is freed later.
func (c *Cache) buildCapacity(staging uint64) (uint64, error) {
	capacity := max(smallCapacity, contract.AddBytes(staging, staging))
	if runtime.GOOS != "darwin" {
		return capacity, nil
	}
	// The private cache of a job that leaves nothing behind doesn't exist yet.
	if err := os.MkdirAll(c.root, 0700); err != nil {
		return 0, err
	}
	free, total, err := localfs.Usage(c.root)
	if err != nil {
		return 0, err
	}
	// The published copy needs as much again.
	return min(capacity, (free-min(free, files.Floor(total)))/2), nil
}

// outgrown is the size to start the next try at, once a build filled its whole
// volume. That gives only a lower bound, so the next volume is four times as
// large. Above smallCapacity, half of that is growth. A size the machine can't
// make room for would never start, so take at most three quarters of what it
// could free for the volume and its copy, and go on in small steps from there.
func outgrown(staging uint64, hold contract.DiskReservation) uint64 {
	twice := contract.AddBytes(staging, staging)
	next := max(twice, min(contract.AddBytes(twice, twice), smallCapacity))
	return max(contract.AddBytes(staging, staging/4), min(next, files.Attainable(hold)/8*3))
}

// fill leaves only the granted bytes free. The image's own metadata counts
// against the grant, and laying out ballast adds some, so it measures again.
func (v *buildVolume) fill(ctx context.Context) error {
	dir := filepath.Join(v.work, "ballast")
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	for range 4 {
		free, _, err := localfs.Usage(v.work)
		if err != nil {
			return err
		}
		used, err := allocatedBytes(v.image)
		if err != nil {
			return err
		}
		left := v.bytes - min(v.bytes, used)
		if free < left+volumeUnit {
			return v.charge()
		}
		largest := uint64(math.MaxUint64)
		for excess := free - left; excess > 0; {
			if err := ctx.Err(); err != nil {
				return err
			}
			// The last files are the smallest, and the first released.
			n := min(excess, largest, max(ballastChunk, excess/16))
			path := filepath.Join(dir, strconv.Itoa(len(v.ballast)))
			open, err := allocateBallast(path, n)
			if err != nil {
				err = errors.Join(err, os.RemoveAll(path))
				if errors.Is(err, syscall.ENOSPC) && n > volumeUnit {
					largest = n / 2 // the file's own metadata needs room too
					continue
				}
				return buildVolumeError("bound the volume", err)
			}
			v.ballast = append(v.ballast, ballastFile{path, n, open})
			excess -= n
		}
	}
	return errors.New("isolated environment build volume exceeds its disk budget")
}

// charge moves what the image has written since the last call from the
// reservation's pending bytes to the disk's used ones.
func (v *buildVolume) charge() error {
	used, err := allocatedBytes(v.image)
	if err != nil {
		return err
	}
	used = min(used, v.bytes)
	if used <= v.written {
		return nil
	}
	if v.hold != nil {
		if _, err := v.hold.Allocate(v.image, used-v.written, func() (bool, error) { return true, nil }); err != nil {
			return err
		}
	}
	v.written = used
	return nil
}

// seal fills what the build has not written, so an installer that outlives its
// reservation can't use it.
func (v *buildVolume) seal(ctx context.Context) error {
	if err := v.charge(); err != nil {
		return err
	}
	v.bytes = v.written
	err := v.fill(ctx)
	if errors.Is(err, syscall.ENOSPC) {
		return nil // nothing is left for the installer either
	}
	return err
}

// releasable is the largest release up to bytes, or the smallest one possible.
func (v *buildVolume) releasable(bytes uint64) uint64 {
	var n uint64
	for _, file := range slices.Backward(v.ballast) {
		if ballastSplits {
			file.bytes = min(file.bytes, bytes-n)
		}
		if file.bytes == 0 || n > 0 && file.bytes > bytes-min(n, bytes) {
			break
		}
		n += file.bytes
	}
	return n
}

// grow gives the mounted volume more room, as releasable measured it. The
// caller has reserved it. An installer may be running.
func (v *buildVolume) grow(bytes uint64) error {
	for bytes > 0 {
		if len(v.ballast) == 0 {
			return errors.New("build volume has no ballast left")
		}
		last := &v.ballast[len(v.ballast)-1]
		n := min(bytes, last.bytes)
		var err error
		if n < last.bytes {
			err = os.Truncate(last.path, int64(last.bytes-n))
		} else {
			err = os.Remove(last.path)
			if last.open != nil {
				err = errors.Join(err, last.open.Close())
			}
		}
		if err != nil {
			return buildVolumeError("grow", err)
		}
		v.bytes += n
		bytes -= n
		if last.bytes -= n; last.bytes == 0 {
			v.ballast = v.ballast[:len(v.ballast)-1]
		}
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
	// An unmounted macOS image can still hold the entire backing file.
	if !mounted && runtime.GOOS != "darwin" {
		return nil
	}
	if v, ok := buildVolumes.LoadAndDelete(work); ok {
		v.(*buildVolume).closeBallast()
	}
	// Detach finishes before cleanup or publication can use the mount
	// state. Cancellation may still stop publication after this returns.
	ctx = context.WithoutCancel(ctx)
	var grace time.Duration
	if runtime.GOOS == "darwin" {
		// hdiutil can return EBUSY for several seconds while macOS
		// finishes using the image. Keep trying a normal detach.
		grace = darwinDetachGrace
	}
	err = retryBuildVolumeDetach(grace, func() error { return detach(ctx, work) }, func() (bool, error) {
		mounted, err := mountedBuildVolume(stage, work)
		return mounted || runtime.GOOS == "darwin", err
	})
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

const darwinDetachGrace = 15 * time.Second

// DetachStoppedMacBuildVolumes releases the installed worker's shared build
// images before uninstall removes its state. The caller has stopped the
// worker and its job trees. Leave other mounts to the state removal guard.
func DetachStoppedMacBuildVolumes(ctx context.Context, state string) error {
	info, err := os.Lstat(state)
	if errors.Is(err, fs.ErrNotExist) || err == nil && !info.IsDir() {
		return nil
	}
	if err != nil {
		return err
	}
	resolvedState, err := filepath.EvalSymlinks(state)
	if err != nil {
		return err
	}
	device, err := localfs.Device(state)
	if err != nil {
		return err
	}
	root := filepath.Join("cache", "environments")
	for _, cache := range []string{filepath.Join(root, publicCacheDir), ProjectWheelCache(root)} {
		relative := filepath.Join(cache, publicBuilds)
		parent := filepath.Join(state, relative)
		resolved, err := filepath.EvalSymlinks(parent)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if resolved != filepath.Join(resolvedState, relative) { // a redirected cache
			continue
		}
		stages, err := os.ReadDir(parent)
		if err != nil {
			return err
		}
		for _, entry := range stages {
			key, _, _ := strings.Cut(entry.Name(), "-")
			if !entry.IsDir() || !wheelDigest.MatchString(key) {
				continue
			}
			stage := filepath.Join(parent, entry.Name())
			stageDevice, err := localfs.Device(stage)
			if err != nil {
				return err
			}
			if stageDevice != device {
				continue
			}
			image, err := os.Lstat(filepath.Join(stage, buildVolumeBacking))
			if errors.Is(err, fs.ErrNotExist) || err == nil && !image.Mode().IsRegular() {
				continue
			}
			if err != nil {
				return err
			}
			if err := detachBuildVolume(ctx, stage, unmountBuildVolume); err != nil {
				return fmt.Errorf("release the stopped worker's build volume: %w", err)
			}
		}
	}
	return nil
}

func retryBuildVolumeDetach(grace time.Duration, detach func() error, stillAttached func() (bool, error)) error {
	err := detach()
	// A volume can be busy for a moment after the installer exits. On Linux a
	// child of this process holds its open files until it runs its program.
	// Retry only a normal detach and leave the stage intact on failure.
	deadline := time.Now().Add(grace)
	for retries := 0; errors.Is(err, syscall.EBUSY) && (retries < 4 || time.Now().Before(deadline)); retries++ {
		time.Sleep(250 * time.Millisecond)
		attached, checkErr := stillAttached()
		if checkErr != nil || !attached {
			return checkErr
		}
		err = detach()
	}
	return err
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
		// writes the backing file on this same worker volume.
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
	mounted, err := c.mountBuildVolume(context.WithoutCancel(ctx), stage, probeBytes, 2*probeBytes, hold, 0)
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
