package env

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

func newMacDetachTestVolume(t *testing.T, stage string) *buildVolume {
	t.Helper()
	v := &buildVolume{image: filepath.Join(stage, buildVolumeBacking), work: filepath.Join(stage, "work")}
	if err := os.MkdirAll(v.work, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := removeBuildStage(context.WithoutCancel(t.Context()), stage); err != nil {
			t.Error(err)
		}
	})
	if err := v.create(t.Context(), probeBytes); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestMacDetachIgnoresReusedDeviceForDetachedImage(t *testing.T) {
	oldRoot, err := os.MkdirTemp("", "myce-old-image-")
	if err != nil {
		t.Fatal(err)
	}
	old := newMacDetachTestVolume(t, oldRoot)
	mountSource := func(path string) string {
		t.Helper()
		var st unix.Statfs_t
		if err := unix.Statfs(path, &st); err != nil {
			t.Fatal(err)
		}
		return unix.ByteSliceToString(st.Mntfromname[:])
	}
	oldSource := mountSource(old.work)
	if err := detachBuildVolume(t.Context(), oldRoot, unmountBuildVolume); err != nil {
		t.Fatal(err)
	}

	otherRoot, err := os.MkdirTemp("", "myce-other-image-")
	if err != nil {
		t.Fatal(err)
	}
	other := newMacDetachTestVolume(t, otherRoot)
	otherSource := mountSource(other.work)
	t.Logf("kernel reused the old APFS device: %t", oldSource == otherSource)

	// A stale snapshot for the detached image would identify the other disk.
	err = detachBuildVolumeByMount(t.Context(), old.work, func(context.Context, string, string) ([]string, error) {
		t.Error("consulted a stale device listing for a detached image")
		return []string{otherSource}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	mounted, locked, err := macBuildVolumeState(otherRoot, other.work, other.image)
	if err != nil || !mounted || !locked {
		t.Fatalf("the other image must stay attached: mounted=%t locked=%t err=%v", mounted, locked, err)
	}

	// Even with a live mount, the inventory must match the kernel's source.
	err = detachBuildVolumeByMount(t.Context(), other.work, func(context.Context, string, string) ([]string, error) {
		return []string{"/dev/nonmatching-source"}, nil
	})
	if !errors.Is(err, syscall.EBUSY) {
		t.Fatalf("a mismatched source must prevent eject: %v", err)
	}
	if mounted, locked, err := macBuildVolumeState(otherRoot, other.work, other.image); err != nil || !mounted || !locked {
		t.Fatalf("unverified mount was disturbed: mounted=%t locked=%t err=%v", mounted, locked, err)
	}

	err = detachBuildVolumeByMount(t.Context(), other.work, func(ctx context.Context, image, mount string) ([]string, error) {
		entries, err := buildImageInventory(ctx)
		if err != nil {
			return nil, err
		}
		for _, entry := range entries {
			if sameBuildVolumePath(entry.Path, image) {
				entry.Entities = slices.Clone(entry.Entities)
				for i := range entry.Entities {
					if entry.Entities[i].Mount != "" {
						entry.Entities[i].Device = "/dev/nonmatching-source"
					}
				}
				return imageMountSources(append([]diskImageEntry{entry}, entries...), image, mount)
			}
		}
		return nil, errors.New("test image missing from inventory")
	})
	if err != nil {
		t.Fatalf("duplicate inventory rows prevented a verified eject: %v", err)
	}
}

func TestMacDetachDoesNotRetryUnreadableBacking(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can open the unreadable file")
	}
	stage := t.TempDir()
	if err := os.WriteFile(filepath.Join(stage, buildVolumeBacking), nil, 0); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		err := detachBuildVolume(t.Context(), stage, unmountBuildVolume)
		if !errors.Is(err, syscall.EACCES) || time.Since(start) != 0 {
			t.Fatalf("unreadable backing must fail immediately: %s, %v", time.Since(start), err)
		}
	})
}

func TestMacDetachTimeoutKeepsStageAndReleasesKey(t *testing.T) {
	stage, err := os.MkdirTemp("", "myce-detach-timeout-")
	if err != nil {
		t.Fatal(err)
	}
	v := newMacDetachTestVolume(t, stage)
	cache := &Cache{keyLock: make(map[string]chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	attempts := 0
	start := time.Now()
	err = func() error {
		unlock := cache.lockKey(buildVolumeProbeKey)
		defer unlock()
		return removeBuildStageWithDetach(ctx, stage, func(ctx context.Context, work string) error {
			attempts++
			return detachBuildVolumeWithTimeout(ctx, work, time.Second, func(ctx context.Context, _, _ string) ([]string, error) {
				// The shell hangs, and its child keeps stdout open after the shell dies.
				cmd := diskImageCommand(ctx, "/bin/sh", "-c", "/bin/sleep 15 & printf 'ready\\n'; wait")
				cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
				var output bytes.Buffer
				cmd.Stdout = &output
				if err := cmd.Start(); err != nil {
					return nil, err
				}
				defer unix.Kill(-cmd.Process.Pid, unix.SIGKILL)
				err := cmd.Wait()
				if output.String() != "ready\n" {
					t.Errorf("test helper did not start: %q, %v", output.String(), err)
				}
				return nil, err
			})
		})
	}()
	if elapsed := time.Since(start); !errors.Is(err, context.DeadlineExceeded) || attempts != 1 || elapsed > 8*time.Second {
		t.Fatalf("cleanup must return its deadline without retrying: attempts=%d elapsed=%s err=%v", attempts, elapsed, err)
	}
	if _, err := os.Stat(v.image); err != nil {
		t.Fatalf("timed-out cleanup removed the backing file: %v", err)
	}
	if unlock, ok := cache.tryLockKey(buildVolumeProbeKey); ok {
		unlock()
	} else {
		t.Fatal("timed-out cleanup still holds the build key")
	}
}

func openTestBuildDisk(t *testing.T, image string) *os.File {
	t.Helper()
	entries, err := buildImageInventory(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !sameBuildVolumePath(entry.Path, image) || len(entry.Entities) == 0 {
			continue
		}
		disk := entry.Entities[0].Device
		if !strings.HasPrefix(disk, "/dev/disk") {
			t.Fatalf("expected the test image's whole disk, got %q", disk)
		}
		if _, err := strconv.Atoi(strings.TrimPrefix(disk, "/dev/disk")); err != nil {
			t.Fatalf("expected the test image's whole disk, got %q", disk)
		}
		f, err := os.Open(disk)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { f.Close() })
		return f
	}
	t.Fatal("test image missing from disk inventory")
	return nil
}

func TestMacBuildPublishesBeforeEject(t *testing.T) {
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	runner := &stepRunner{install: func(spec contract.ProcessSpec) error {
		venv := spec.Env["UV_PROJECT_ENVIRONMENT"]
		if err := os.Rename(filepath.Join(spec.Workdir, "venv"), venv); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(venv, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(venv, "bin", "python"), []byte("#!/bin/sh\necho usable\n"), 0700)
	}}
	root := isolatedBuildTestDir(t)
	const lent = 4 * probeBytes
	sweep := files.NewSweeper(lent)
	c := newCacheAt(root, sweep, runner, nil)
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	c.fixedStaging = probeBytes
	r := sourceLockFixture(t, "registry")
	r.Key = isolatedImageKey(r, "fixture")
	stage := filepath.Join(root, publicBuilds, r.Key)
	image := filepath.Join(stage, buildVolumeBacking)
	var disk *os.File
	m, err := c.buildIsolated(t.Context(), contract.EnvRequest{Recipe: r, BuildPhase: func(phase string) {
		if phase == "publish" {
			disk = openTestBuildDisk(t, image)
		}
	}}, io.Discard)
	if err != nil || m.Key != r.Key || disk == nil {
		t.Fatalf("build did not publish with the disk held: %+v %v", m, err)
	}
	if got := c.buildStage(r.Key); got == stage {
		t.Fatal("another build can reuse the stage before eject")
	}
	if err := checkBuildImageUnlocked(image); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("expected an attached backing image: %v", err)
	}
	if out, err := exec.CommandContext(t.Context(), filepath.Join(c.envDir(r.Key), "venv", "bin", "python")).CombinedOutput(); err != nil || string(out) != "usable\n" {
		t.Fatalf("published environment is unusable: %q %v", out, err)
	}
	assertBuildRoom(t, sweep, root, lent-probeBytes-m.Bytes)
	// Wait for the real eject to unmount the filesystem while the
	// whole-disk handle still prevents detaching the image.
	deadline := time.Now().Add(10 * time.Second)
	for {
		mounted, locked, err := macBuildVolumeState(stage, filepath.Join(stage, "work"), image)
		if err != nil || !locked {
			t.Fatalf("lost the held image during cleanup: mounted=%t locked=%t err=%v", mounted, locked, err)
		}
		if !mounted {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background cleanup did not unmount the held image")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	waitForTestBuildCleanup(t, c)
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cleanup left its stage: %v", err)
	}
	assertBuildRoom(t, sweep, root, lent-m.Bytes)
}

func TestMacFailedBuildKeepsOnlyItsStage(t *testing.T) {
	fixturePinnedUV(t, "#!/bin/sh\nexit 0\n")
	root := isolatedBuildTestDir(t)
	const lent = 4 * probeBytes
	sweep := files.NewSweeper(lent)
	r := sourceLockFixture(t, "registry")
	r.Key = isolatedImageKey(r, "fixture")
	stage := filepath.Join(root, publicBuilds, r.Key)
	image := filepath.Join(stage, buildVolumeBacking)
	var disk *os.File
	runner := &stepRunner{fail: true, install: func(contract.ProcessSpec) error {
		disk = openTestBuildDisk(t, image)
		return nil
	}}
	c := newCacheAt(root, sweep, runner, nil)
	c.fixedStaging = probeBytes
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	if _, err := c.buildIsolated(t.Context(), contract.EnvRequest{Recipe: r}, io.Discard); !IsInstallerExit(err) || disk == nil {
		t.Fatalf("wanted installer failure with a held disk: %v", err)
	}
	if err := checkBuildImageUnlocked(image); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("expected an attached backing image: %v", err)
	}
	id, err := localfs.Volume(root)
	if err != nil {
		t.Fatal(err)
	}
	volume := files.SampleWrites(sweep, []contract.DiskVolume{{ID: id, Roots: []string{root}}})[0]
	if len(volume.Writes) != 1 || volume.Writes[0].Content != "" {
		t.Errorf("failed build must only report a private stage: %+v", volume.Writes)
	}
	assertBuildRoom(t, sweep, root, lent-probeBytes)
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	waitForTestBuildCleanup(t, c)
	assertBuildRoom(t, sweep, root, lent)
}

func TestMacRecoverBuildsReclaimsHeldStage(t *testing.T) {
	root := isolatedBuildTestDir(t)
	key := hash("abandoned mac build")
	stage := filepath.Join(root, publicCacheDir, publicBuilds, key)
	v := newMacDetachTestVolume(t, stage)
	if err := os.WriteFile(filepath.Join(stage, buildCleanupBudgetFile), strconv.AppendUint(nil, probeBytes, 10), 0600); err != nil {
		t.Fatal(err)
	}
	const lent, publishedBytes = 2 * probeBytes, 1 << 20
	sweep := files.NewSweeper(lent)
	cache := newCacheWithClock(root, sweep, nil, contract.SystemClock{})
	t.Cleanup(func() { waitForTestBuildCleanup(t, cache) })
	publish := filepath.Join(stage, "publish")
	if err := os.Mkdir(publish, 0700); err != nil {
		t.Fatal(err)
	}
	if err := cache.public.publishImageTree(t.Context(), publish, marker{Key: key, Bytes: publishedBytes}, io.Discard); err != nil {
		t.Fatal(err)
	}
	disk := openTestBuildDisk(t, v.image)
	if err := runHdiutil(t.Context(), "detach", v.work); err == nil {
		t.Fatal("ejected the disk while its test handle was open")
	}
	if mounted, locked, err := macBuildVolumeState(stage, v.work, v.image); err != nil || mounted || !locked {
		t.Fatalf("expected an attached-only leftover: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
	cache.RecoverBuilds(context.WithoutCancel(t.Context()))
	if cache.public.buildStage(key) == stage {
		t.Fatal("restart did not fence the old stage")
	}
	assertBuildRoom(t, sweep, root, lent-probeBytes-publishedBytes)
	if err := disk.Close(); err != nil {
		t.Fatal(err)
	}
	waitForTestBuildCleanup(t, cache)
	if _, err := os.Stat(stage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("restart left the stage: %v", err)
	}
	assertBuildRoom(t, sweep, root, lent-publishedBytes)
}

func TestBuildStageRecoversImageWithoutMountedVolume(t *testing.T) {
	stage, err := os.MkdirTemp("", "myce-unmounted-image-")
	if err != nil {
		t.Fatal(err)
	}
	v := newMacDetachTestVolume(t, stage)
	t.Cleanup(func() {
		// Give the normal cleanup a mount path even if recovery regresses.
		ctx := context.WithoutCancel(t.Context())
		mounted, locked, err := macBuildVolumeState(stage, v.work, v.image)
		if err != nil {
			t.Error(err)
			return
		}
		if mounted || !locked {
			return
		}
		if err := os.MkdirAll(v.work, 0700); err != nil {
			t.Error(err)
			return
		}
		if err := runHdiutil(ctx, "attach", "-nobrowse", "-mountpoint", v.work, v.image); err != nil {
			t.Error(err)
		}
	})
	// Reproduce the state left by an eject that unmounts successfully
	// but cannot finish its detach.
	if out, err := exec.CommandContext(t.Context(), "/usr/sbin/diskutil", "unmount", v.work).CombinedOutput(); err != nil {
		t.Fatalf("unmount the test image: %v: %s", err, out)
	}
	if mounted, locked, err := macBuildVolumeState(stage, v.work, v.image); err != nil || mounted || !locked {
		t.Fatalf("expected an attached-only image: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	err = detachBuildVolumeByMount(ctx, v.work, func(context.Context, string, string) ([]string, error) {
		cancel()
		return nil, nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation before remount returned %v", err)
	}
	if mounted, locked, err := macBuildVolumeState(stage, v.work, v.image); err != nil || mounted || !locked {
		t.Fatalf("canceled detach changed the image: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		err := retryBuildVolumeDetach(0, func() error {
			attempts++
			if attempts < 5 {
				return syscall.EBUSY
			}
			return unmountBuildVolume(t.Context(), v.work)
		}, func() (bool, error) { return true, nil })
		if err != nil || attempts != 5 {
			t.Fatalf("detach on the last attempt: attempts=%d err=%v", attempts, err)
		}
	})
	if mounted, locked, err := macBuildVolumeState(stage, v.work, v.image); err != nil || mounted || locked {
		t.Fatalf("expected the image to be detached: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
}

func TestDetachStoppedMacBuildVolumes(t *testing.T) {
	state, err := os.MkdirTemp("", "myce-detach-state-")
	if err != nil {
		t.Fatal(err)
	}
	// The volume cleanups below run first. Only remove the empty parents
	// afterward, so a failed detach leaves the stage in place.
	root := filepath.Join(state, "cache", "environments")
	builds := filepath.Join(ProjectWheelCache(root), publicBuilds)
	t.Cleanup(func() {
		os.Remove(filepath.Join(builds, buildVolumeProbeKey+"-1"))
		for dir := builds; dir != filepath.Dir(state); dir = filepath.Dir(dir) {
			if err := os.Remove(dir); err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Error(err)
				break
			}
		}
	})
	ownedStage := filepath.Join(builds, buildVolumeProbeKey)
	owned := newMacDetachTestVolume(t, ownedStage)
	otherStage, err := os.MkdirTemp("", "myce-detach-other-")
	if err != nil {
		t.Fatal(err)
	}
	other := newMacDetachTestVolume(t, otherStage)
	if err := os.Symlink(otherStage, filepath.Join(builds, buildVolumeProbeKey+"-1")); err != nil {
		t.Fatal(err)
	}
	ctx := context.WithoutCancel(t.Context())
	if err := DetachStoppedMacBuildVolumes(ctx, state); err != nil {
		t.Fatal(err)
	}
	if mounted, locked, err := macBuildVolumeState(ownedStage, owned.work, owned.image); err != nil || mounted || locked {
		t.Fatalf("worker's image remains: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
	if mounted, locked, err := macBuildVolumeState(otherStage, other.work, other.image); err != nil || !mounted || !locked {
		t.Fatalf("unrelated image was disturbed: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
	if err := DetachStoppedMacBuildVolumes(ctx, state); err != nil {
		t.Fatalf("retry with no attached image: %v", err)
	}

	relocated := filepath.Join(ownedStage, "relocated")
	if err := os.Mkdir(relocated, 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := detachBuildVolume(ctx, ownedStage, func(ctx context.Context, _ string) error {
			return unmountBuildVolume(ctx, relocated)
		}); err != nil {
			t.Error(err)
		}
	})
	if err := runHdiutil(t.Context(), "attach", "-nobrowse", "-mountpoint", relocated, owned.image); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		if err := DetachStoppedMacBuildVolumes(t.Context(), state); !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("uninstall must retain a relocated image: %v", err)
		}
		if err := removeBuildStage(t.Context(), ownedStage); !errors.Is(err, syscall.EBUSY) {
			t.Fatalf("cleanup must retain a relocated image: %v", err)
		}
	})
	if _, err := os.Stat(owned.image); err != nil {
		t.Fatalf("failed cleanup removed the backing file: %v", err)
	}
	if mounted, locked, err := macBuildVolumeState(ownedStage, relocated, owned.image); err != nil || !mounted || !locked {
		t.Fatalf("relocated image was disturbed: mounted=%t locked=%t err=%v", mounted, locked, err)
	}
}
