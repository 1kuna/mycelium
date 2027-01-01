package env

import (
	"bytes"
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
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/localfs"
	"mycelium/v7/procenv"
)

const hdiutil = "/usr/bin/hdiutil"
const buildVolumeBacking = "staging.sparseimage"
const diskImageTimeout = 2 * time.Minute

// APFS writes zeros through a file's length, so ballast is space preallocated
// past the end of empty files. APFS takes it back when the kernel recycles a
// closed file, so the files stay open. Only removing a whole file releases it.
const ballastChunk = 64 << 20
const ballastSplits = false

func diskImageCommand(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := procenv.CommandContext(ctx, name, args...)
	cmd.WaitDelay = time.Second // bound inherited output pipes after a killed helper
	return cmd
}

// runHdiutil keeps the tool's own message, because unrelated failures all exit
// 1. Only detach exits with EBUSY; create says so in its message.
func runHdiutil(ctx context.Context, args ...string) error {
	out, err := diskImageCommand(ctx, hdiutil, args...).CombinedOutput()
	if err == nil {
		return nil
	}
	text := strings.TrimSpace(string(out))
	var exit *exec.ExitError
	if errors.As(err, &exit) && (exit.ExitCode() == int(syscall.EBUSY) || strings.Contains(text, "Resource busy")) {
		err = syscall.EBUSY
	}
	if text != "" {
		return fmt.Errorf("%w: %s", err, text)
	}
	return err
}

func buildVolumeDependencyProblem() string { return "" }

func (v *buildVolume) create(ctx context.Context, capacity uint64) error {
	create := func() error {
		return runHdiutil(ctx, "create", "-sectors", strconv.FormatUint(capacity/512, 10), "-type", "SPARSE",
			"-nospotlight", "-fs", "Case-sensitive APFS", "-volname", "Mycelium environment build", v.image)
	}
	err := create()
	for range 4 { // macOS can briefly report a new image busy
		if !errors.Is(err, syscall.EBUSY) || ctx.Err() != nil {
			break
		}
		time.Sleep(250 * time.Millisecond)
		if err := os.RemoveAll(v.image); err != nil {
			return buildVolumeError("create backing file", err)
		}
		err = create()
	}
	if err != nil {
		return buildVolumeError("create backing file", err)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Disk Arbitration can finish attaching after the client exits. Let
	// attach settle before cancellation can clean up its backing file.
	attach, cancel := context.WithTimeout(context.WithoutCancel(ctx), diskImageTimeout)
	defer cancel()
	if err := runHdiutil(attach, "attach", "-nobrowse", "-owners", "on", "-mountpoint", v.work, v.image); err != nil {
		return buildVolumeError("mount backing file", errors.Join(err, attach.Err()))
	}
	return nil
}

func allocatedBytes(path string) (uint64, error) {
	var st syscall.Stat_t
	if err := syscall.Stat(path, &st); err != nil {
		return 0, err
	}
	return uint64(st.Blocks) * 512, nil
}

func allocateBallast(path string, bytes uint64) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return nil, err
	}
	store := unix.Fstore_t{Flags: unix.F_ALLOCATEALL, Posmode: unix.F_PEOFPOSMODE, Length: int64(bytes)}
	if err := unix.FcntlFstore(file.Fd(), unix.F_PREALLOCATE, &store); err != nil {
		return nil, errors.Join(err, file.Close())
	}
	return file, nil
}

type diskImageEntry struct {
	Path     string `json:"image-path"`
	Entities []struct {
		Device string `json:"dev-entry"`
		Mount  string `json:"mount-point"`
	} `json:"system-entities"`
}

func buildImageInventory(ctx context.Context) ([]diskImageEntry, error) {
	plist, err := diskImageCommand(ctx, hdiutil, "info", "-plist").Output()
	if err != nil {
		return nil, err
	}
	cmd := diskImageCommand(ctx, "/usr/bin/plutil", "-convert", "json", "-o", "-", "-")
	cmd.Stdin = bytes.NewReader(plist)
	data, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	var inventory struct {
		Images []diskImageEntry `json:"images"`
	}
	if err := json.Unmarshal(data, &inventory); err != nil {
		return nil, err
	}
	return inventory.Images, nil
}

func buildImageMountSources(ctx context.Context, image, mount string) ([]string, error) {
	entries, err := buildImageInventory(ctx)
	if err != nil {
		return nil, err
	}
	return imageMountSources(entries, image, mount)
}

// Find the expected mount's sources, or an empty list for a listed image
// that has no mounts. An omitted image provides neither proof.
func imageMountSources(entries []diskImageEntry, image, mount string) ([]string, error) {
	var sources []string
	found := false
	for _, entry := range entries {
		if !sameBuildVolumePath(entry.Path, image) {
			continue
		}
		found = true
		if len(entry.Entities) == 0 {
			return nil, errors.New("build image inventory has no device entries")
		}
		for _, entity := range entry.Entities {
			if entity.Mount == "" {
				continue
			}
			if !sameBuildVolumePath(entity.Mount, mount) {
				return nil, fmt.Errorf("build image is mounted outside its staging folder at %q", entity.Mount)
			}
			if entity.Device == "" {
				return nil, errors.New("build image mount has no device")
			}
			sources = append(sources, entity.Device)
		}
	}
	if !found {
		return nil, errors.New("backing image missing from inventory")
	}
	return sources, nil
}

// hdiutil can report a path alias such as /var for /private/var.
func sameBuildVolumePath(reported, resolved string) bool {
	if reported == resolved {
		return true
	}
	if filepath.Base(reported) != filepath.Base(resolved) {
		return false
	}
	path, err := filepath.EvalSymlinks(reported)
	return err == nil && path == resolved
}

func unmountBuildVolume(ctx context.Context, work string) error {
	return detachBuildVolumeWithTimeout(ctx, work, diskImageTimeout, buildImageMountSources)
}

func detachBuildVolumeWithTimeout(ctx context.Context, work string, timeout time.Duration, findSources func(context.Context, string, string) ([]string, error)) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err := detachBuildVolumeByMount(ctx, work, findSources)
	if deadlineErr := ctx.Err(); deadlineErr != nil {
		// Preserve the stage. A timed-out command may still have changed the device.
		return buildVolumeError("detach backing file", deadlineErr)
	}
	return err
}

func detachBuildVolumeByMount(ctx context.Context, work string, findSources func(context.Context, string, string) ([]string, error)) error {
	stage, err := filepath.EvalSymlinks(filepath.Dir(work))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	mount := filepath.Join(stage, filepath.Base(work))
	image := filepath.Join(stage, buildVolumeBacking)
	mounted, locked, err := macBuildVolumeState(stage, mount, image)
	if err != nil || !mounted && !locked {
		return err
	}
	if !locked {
		return buildVolumeError("has no confirmed mount of its backing image", syscall.EBUSY)
	}
	sources, err := findSources(ctx, image, mount)
	if err != nil {
		return errors.Join(buildVolumeError("find build image mount", err), syscall.EBUSY)
	}
	if !mounted && len(sources) == 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := remountBuildImage(ctx, image, mount); err != nil {
			return err
		}
		sources, err = findSources(ctx, image, mount)
		if err != nil {
			return errors.Join(buildVolumeError("find remounted build image", err), syscall.EBUSY)
		}
	}
	var st unix.Statfs_t
	if err := unix.Statfs(mount, &st); err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return buildVolumeError("mount disappeared before detach", syscall.EBUSY)
		}
		return buildVolumeError("verify build image mount", err)
	}
	if !slices.Contains(sources, unix.ByteSliceToString(st.Mntfromname[:])) || mount != unix.ByteSliceToString(st.Mntonname[:]) {
		return buildVolumeError("has no confirmed mount of its backing image", syscall.EBUSY)
	}

	// Eject by private mount point and verify both states afterward.
	detachErr := runHdiutil(ctx, "detach", mount)
	if err := ctx.Err(); err != nil {
		return err
	}
	mounted, locked, err = macBuildVolumeState(stage, mount, image)
	if err != nil {
		if detachErr != nil {
			return fmt.Errorf("%w (detach backing file: %v)", err, detachErr)
		}
		return err
	}
	if !mounted && !locked {
		return nil
	}
	if detachErr != nil {
		return errors.Join(buildVolumeError("detach backing file", detachErr), syscall.EBUSY)
	}
	return buildVolumeError("image is still attached after detach", syscall.EBUSY)
}

// A normal eject can unmount the filesystem and still leave the image
// attached. Mount that writable image by its backing path.
func remountBuildImage(ctx context.Context, image, mount string) error {
	if err := os.Mkdir(mount, 0700); err != nil && !errors.Is(err, fs.ErrExist) {
		return buildVolumeError("restore stage mount directory", err)
	}
	info, err := os.Lstat(mount)
	if err != nil {
		return buildVolumeError("check stage mount directory", err)
	}
	if !info.IsDir() {
		return errors.New("isolated environment stage mount point is not a directory")
	}
	mounted, locked, err := macBuildVolumeState(filepath.Dir(mount), mount, image)
	if err != nil {
		return err
	}
	if mounted || !locked {
		return buildVolumeError("attachment changed before remount", syscall.EBUSY)
	}
	if err := runHdiutil(ctx, "attach", "-readwrite", "-nobrowse", "-owners", "on", "-mountpoint", mount, image); err != nil {
		return errors.Join(buildVolumeError("remount backing image", err), syscall.EBUSY)
	}
	return nil
}

func macBuildVolumeState(stage, work, image string) (mounted, locked bool, err error) {
	lockErr := checkBuildImageUnlocked(image)
	locked = errors.Is(lockErr, unix.EWOULDBLOCK)
	if lockErr != nil && !locked {
		return false, false, lockErr
	}
	mounted, err = mountedBuildVolume(stage, work)
	return mounted, locked, err
}

// An attached writable image holds a file lock even without a mount.
func checkBuildImageUnlocked(image string) error {
	fd, err := unix.Open(image, unix.O_RDONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_EXLOCK, 0)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil
	case err == nil:
		err = unix.Close(fd)
	}
	if err != nil {
		return buildVolumeError("verify detached backing file", err)
	}
	return nil
}

// The kernel serves a disk image itself, with no helper to stall.
func abortBuildVolume(string) error { return nil }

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
