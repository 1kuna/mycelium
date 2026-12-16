package env

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

func TestBackgroundUVGitLockWaitsForOtherBuild(t *testing.T) {
	req := uvRecipe(t)
	req.BackgroundRAM = 1 << 30
	req.Recipe.Files["requirements.txt"] = []byte("fixture @ git+https://example.invalid/dependency.git\n")
	root := t.TempDir()
	cacheRoot := buildEnv(root, root)["UV_CACHE_DIR"]
	lock := filepath.Join(cacheRoot, "git-v0", "locks", "5a2e97e69e7478ad")
	if err := os.MkdirAll(filepath.Dir(lock), 0700); err != nil {
		t.Fatal(err)
	}
	holder, err := os.Create(lock)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Close()
	if err := localfs.TryLock(holder); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		var released, running atomic.Bool
		var syncs atomic.Int32
		req.BuildRunning = running.Store
		runner := &stepRunner{install: func(spec contract.ProcessSpec) error {
			if !slices.Contains(spec.Command, "sync") {
				return nil
			}
			syncs.Add(1)
			if !released.Load() {
				output := spec.Logs.(*installerOutput)
				fmt.Fprintf(output, "error: Git operation failed\n  Caused by: Timeout (300s) when waiting for lock on `https://example.invalid/dependency` at `%s`, is another uv process running? You can set `UV_LOCK_TIMEOUT` to increase the timeout.\n", lock)
				return &buildStepExit{exit: contract.Exit{Code: 2}, tail: string(output.tail)}
			}
			return nil
		}}
		cache := New(root, nil, runner)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			act, err := cache.Prepare(ctx, req)
			if err == nil {
				cache.Release(act.Key)
			}
			result <- err
		}()
		time.Sleep(301 * time.Second)
		synctest.Wait()
		if syncs.Load() != 1 || running.Load() || len(result) != 0 {
			t.Errorf("Git fetch contention ended preparation: syncs %d, running %v, results %d", syncs.Load(), running.Load(), len(result))
		}
		released.Store(true)
		if err := holder.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil || syncs.Load() != 2 {
			t.Fatalf("background preparation did not resume the same install: %v, syncs %d", err, syncs.Load())
		}
	})
}

func TestUVInstallerWaitsForHeldCacheLock(t *testing.T) {
	root := t.TempDir()
	lockFile, err := os.Create(filepath.Join(root, ".lock"))
	if err != nil {
		t.Fatal(err)
	}
	defer lockFile.Close()
	if err := localfs.TryLock(lockFile); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		released := make(chan struct{})
		var starts atomic.Int32
		var running atomic.Bool
		req := contract.EnvRequest{BuildRunning: running.Store}
		result := make(chan error, 1)
		go func() {
			_, _, err := runInstaller(t.Context(), req, root, map[string]string{"UV_CACHE_DIR": root},
				func(output *installerOutput) (contract.AttemptReading, error) {
					starts.Add(1)
					select {
					case <-released:
						return contract.AttemptReading{}, nil
					default:
						return contract.AttemptReading{}, uvLockExit(output, lockFile.Name())
					}
				})
			result <- err
		}()
		// Another wait longer than uv's default must not fail the step or
		// claim installer progress for the production start window.
		time.Sleep(301 * time.Second)
		synctest.Wait()
		if running.Load() || starts.Load() != 1 || len(result) != 0 {
			t.Errorf("installer did not wait: running %t, starts %d, ready %d", running.Load(), starts.Load(), len(result))
		}
		close(released)
		if err := lockFile.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil || starts.Load() != 2 {
			t.Fatalf("installer did not finish on lock release: %v, starts %d", err, starts.Load())
		}
	})
}

func TestUVInstallerKeepsRepeatedUnverifiedLockFinding(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, ".lock")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	starts := 0
	_, output, err := runInstaller(t.Context(), contract.EnvRequest{}, root, map[string]string{"UV_CACHE_DIR": root},
		func(output *installerOutput) (contract.AttemptReading, error) {
			starts++
			return contract.AttemptReading{}, uvLockExit(output, path)
		})
	if !IsInstallerExit(err) || starts != 2 || !strings.Contains(string(output.tail), "waiting for lock") {
		t.Fatalf("repeated lock error was not retained: %v, starts %d, output %q", err, starts, output.tail)
	}
}

func TestUVInstallerRejectsLockOutsideOwnedDirectories(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	path := filepath.Join(outside, ".lock")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, ".lock")
	if err := os.Symlink(path, link); err != nil {
		if os.IsPermission(err) {
			t.Skip("symlink privilege is unavailable")
		}
		t.Fatal(err)
	}
	for _, name := range []string{path, link} {
		starts := 0
		_, _, err := runInstaller(t.Context(), contract.EnvRequest{}, root, map[string]string{"UV_CACHE_DIR": root},
			func(output *installerOutput) (contract.AttemptReading, error) {
				starts++
				return contract.AttemptReading{}, uvLockExit(output, name)
			})
		if !IsInstallerExit(err) || starts != 1 {
			t.Fatalf("unexpected outcome for rejected lock: %v, starts %d", err, starts)
		}
	}
	if available, _ := waitForUVLock(t.Context(), root, ".lock"); available {
		t.Fatal("accessed a lock through a symlink outside the build root")
	}
}

func uvLockExit(output *installerOutput, path string) *buildStepExit {
	fmt.Fprintf(output, "error: Timeout (300s) when waiting for lock on `cache` at `%s`, is another uv process running?\n", path)
	return &buildStepExit{exit: contract.Exit{Code: 2}, tail: string(output.tail)}
}
