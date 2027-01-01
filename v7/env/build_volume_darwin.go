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

// APFS writes zeros through a file's length, so ballast is space preallocated
// past the end of empty files. APFS takes it back when the kernel recycles a
// closed file, so the files stay open. Only removing a whole file releases it.
const ballastChunk = 64 << 20
const ballastSplits = false

// runHdiutil keeps the tool's own message, because unrelated failures all exit
// 1. Only detach exits with EBUSY; create says so in its message.
func runHdiutil(ctx context.Context, args ...string) error {
	out, err := procenv.CommandContext(ctx, hdiutil, args...).CombinedOutput()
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
	attach, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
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

// Look up whole disk devices by backing path, including attached images
// without a mounted volume. For uninstall, mount limits where the image's
// volumes may be mounted.
func attachedBuildDevices(ctx context.Context, image, mount string) ([]string, error) {
	plist, err := procenv.CommandContext(ctx, hdiutil, "info", "-plist").Output()
	if err != nil {
		return nil, err
	}
	cmd := procenv.CommandContext(ctx, "/usr/bin/plutil", "-convert", "json", "-o", "-", "-")
	cmd.Stdin = bytes.NewReader(plist)
	data, err := cmd.Output()
	if err != nil {
		return nil, err
	}
	var inventory struct {
		Images []struct {
			Path     string `json:"image-path"`
			Entities []struct {
				Device string `json:"dev-entry"`
				Hint   string `json:"content-hint"`
				Mount  string `json:"mount-point"`
			} `json:"system-entities"`
		} `json:"images"`
	}
	if err := json.Unmarshal(data, &inventory); err != nil {
		return nil, err
	}
	// hdiutil can report a resolved path, including /private aliases.
	resolved := image
	if dir, err := filepath.EvalSymlinks(filepath.Dir(image)); err == nil {
		resolved = filepath.Join(dir, filepath.Base(image))
	}
	resolvedMount := mount
	if mount != "" {
		if dir, err := filepath.EvalSymlinks(filepath.Dir(mount)); err == nil {
			resolvedMount = filepath.Join(dir, filepath.Base(mount))
		}
	}
	var devices []string
	for _, entry := range inventory.Images {
		if entry.Path != image && entry.Path != resolved {
			continue
		}
		if mount != "" {
			for _, entity := range entry.Entities {
				if entity.Mount != "" && entity.Mount != mount && entity.Mount != resolvedMount {
					return nil, fmt.Errorf("build image is mounted outside its staging folder at %q", entity.Mount)
				}
			}
		}
		found := false
		for _, entity := range entry.Entities {
			id, ok := strings.CutPrefix(entity.Device, "/dev/disk")
			_, numberErr := strconv.ParseUint(id, 10, 32)
			if entity.Hint == "GUID_partition_scheme" && ok && numberErr == nil {
				devices = append(devices, entity.Device)
				found = true
				break
			}
		}
		if !found {
			return nil, errors.New("attached build image has no whole disk device")
		}
	}
	return devices, nil
}

func unmountBuildVolume(ctx context.Context, work string) error {
	return detachBuildDevices(ctx, work, "")
}

func unmountOwnedBuildVolume(ctx context.Context, work string) error {
	return detachBuildDevices(ctx, work, work)
}

func detachBuildDevices(ctx context.Context, work, mount string) error {
	image := filepath.Join(filepath.Dir(work), buildVolumeBacking)
	devices, err := attachedBuildDevices(ctx, image, mount)
	if err != nil {
		return buildVolumeError("find attached backing file", err)
	}
	return detachListedBuildDevices(ctx, work, devices)
}

func detachListedBuildDevices(ctx context.Context, work string, devices []string) error {
	var detachErr error
	for _, device := range devices {
		if err := runHdiutil(ctx, "detach", device); err != nil {
			detachErr = errors.Join(detachErr, buildVolumeError("detach backing file", err))
		}
	}

	// The inventory can omit a live device or list one that has gone away.
	// Verify both states even when a detach command failed.
	stage := filepath.Dir(work)
	lockErr := checkBuildImageUnlocked(filepath.Join(stage, buildVolumeBacking))
	mountErr := checkBuildVolumeUnmounted(stage, work)
	if lockErr == nil && mountErr == nil {
		return nil
	}
	return errors.Join(detachErr, lockErr, mountErr, syscall.EBUSY)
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
			if err := detachBuildVolume(ctx, stage, unmountOwnedBuildVolume); err != nil {
				return fmt.Errorf("release the stopped worker's build volume: %w", err)
			}
		}
	}
	return nil
}
