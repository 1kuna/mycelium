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

func TestBackgroundUVLimitsConcurrentWriters(t *testing.T) {
	limits := map[string]string{"UV_CONCURRENT_INSTALLS": "1", "UV_CONCURRENT_DOWNLOADS": "8"}
	leaked := func(env map[string]string) bool {
		for setting := range limits {
			if _, ok := env[setting]; ok {
				return true
			}
		}
		return false
	}
	paths := map[string]func(*testing.T, *Cache, contract.EnvRequest){
		"ordinary": func(t *testing.T, c *Cache, req contract.EnvRequest) {
			// The recipe's own build step must not inherit the uv limit.
			req.Recipe.Build = []string{"/fixture/custom-build"}
			act, err := c.Prepare(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			c.Release(act.Key)
			if leaked(act.Env) {
				t.Error("the job environment inherited the uv limit")
			}
		},
		"isolated": func(t *testing.T, c *Cache, req contract.EnvRequest) {
			environ := buildEnv(c.root, c.root)
			if _, err := c.runIsolatedBuildStep(t.Context(), c.root, c.root, "uv", []string{"uv", "sync"}, environ, req, installerLock{}); err != nil {
				t.Fatal(err)
			}
			if leaked(environ) {
				t.Error("the uv limit changed the caller's environment")
			}
		},
		"verified wheels": func(t *testing.T, c *Cache, req contract.EnvRequest) {
			environ := buildEnv(c.root, c.root)
			environ["PATH"] = os.Getenv("PATH")
			run, err := c.wheelCommand(t.Context(), req, c.root, environ, &marker{})
			if err == nil {
				err = run(true, "pip", "sync")
			}
			if err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, prepare := range paths {
		for _, tc := range []struct {
			name string
			ram  uint64
		}{{"background", 1 << 30}, {"foreground", 0}} {
			t.Run(name+"/"+tc.name, func(t *testing.T) {
				req := uvRecipe(t)
				req.BackgroundRAM = tc.ram
				var installs int
				runner := &stepRunner{install: func(spec contract.ProcessSpec) error {
					limited := false
					if slices.Contains(spec.Command, "sync") {
						installs++
						limited = tc.ram > 0
					} else if filepath.Base(spec.Command[0]) == "uv" {
						return nil // creating the venv installs no wheels
					}
					for setting, want := range limits {
						if !limited {
							want = ""
						}
						if got := spec.Env[setting]; got != want {
							t.Errorf("%v ran with %s=%q, want %q", spec.Command, setting, got, want)
						}
					}
					return nil
				}}
				prepare(t, newCacheAt(t.TempDir(), nil, runner, nil), req)
				if installs != 1 {
					t.Fatalf("expected one install, got %d", installs)
				}
			})
		}
	}
}

const uvUnavailableFixture = "  × Failed to download `fixture==1.0`\n" +
	"  ╰─▶ HTTP status server error (503 Service Unavailable) for url\n" +
	"      (https://files.pythonhosted.org/fixture.whl)\n"

const uvConnectRefusedFixture = "error: Failed to fetch: `https://example.invalid/simple/fixture/`\n" +
	"  Caused by: error sending request for url (https://example.invalid/simple/fixture/)\n" +
	"  Caused by: client error (Connect)\n" +
	"  Caused by: tcp connect error\n" +
	"  Caused by: Connection refused (os error 61)\n"

func TestUVRegistryWaitsForRecovery(t *testing.T) {
	for _, fixture := range []struct{ name, output string }{
		{"service unavailable", uvUnavailableFixture},
		{"connection refused", uvConnectRefusedFixture},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			t.Run("foreground", func(t *testing.T) { testUVRegistryWaitsForRecovery(t, fixture.output, 0) })
			t.Run("background", func(t *testing.T) { testUVRegistryWaitsForRecovery(t, fixture.output, 1<<30) })
		})
	}
}

// Captured from uv 0.9.27, which wraps long wheel names and adds a help line
// for project installs.
const uvWheelStalled = "  × Failed to download `fixture==1.0`\n" +
	"  ├─▶ Failed to extract archive: fixture-1.0-py3-none-any.whl\n" +
	"  ├─▶ I/O operation failed during extraction\n"
const uvWheelTimeoutFixture = uvWheelStalled +
	"  ╰─▶ Failed to download distribution due to network timeout. Try increasing\n" +
	"      UV_HTTP_TIMEOUT (current value: 30s).\n"

func TestUVWheelReadTimeoutRepeatsInstall(t *testing.T) {
	const help = "  help: `fixture` (v1.0) was included because `app` (v1) depends on `fixture`\n"
	wrapped := strings.Replace(uvWheelTimeoutFixture, "archive: ", "archive:\n  │   ", 1)
	for _, tc := range []struct {
		name, output string
		retry        bool
	}{
		{"timeout", uvWheelTimeoutFixture, true},
		{"wrapped URL", strings.Replace(uvWheelTimeoutFixture, "fixture==1.0", "fixture @\n  │ https://example.invalid/fixture-1.0-py3-none-any.whl", 1), true},
		{"wrapped name and help", "Downloading fixture (7.6MiB)\n" + wrapped + help, true},
		{"corrupt archive", uvWheelStalled + "  ╰─▶ deflate decompression error: invalid stored block lengths\n" + help, false},
		{"full disk", uvWheelStalled + "  ╰─▶ No space left on device (os error 28)\n", false},
		{"text inside a failed build", "  × Failed to build `other==1.0`\n" + uvWheelTimeoutFixture + "      error: subprocess exited\n", false},
		{"unrelated timeout text", "error: Try increasing UV_HTTP_TIMEOUT (current value: 30s).\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start, starts := time.Now(), 0
				_, _, err := runInstaller(t.Context(), contract.EnvRequest{}, true, "", map[string]string{},
					func(output *installerOutput, env map[string]string) (contract.AttemptReading, error) {
						if starts++; starts > 1 {
							if env["UV_HTTP_TIMEOUT"] != "61" {
								t.Errorf("retry read window %q, want 61", env["UV_HTTP_TIMEOUT"])
							}
							return contract.AttemptReading{}, nil
						}
						time.Sleep(204 * time.Second) // other wheels downloaded first
						fmt.Fprint(output, tc.output)
						return contract.AttemptReading{}, &buildStepExit{exit: contract.Exit{Code: 1}, tail: tc.output}
					})
				if !tc.retry {
					if !IsInstallerExit(err) || starts != 1 {
						t.Fatalf("terminal failure was retried: %v, starts %d", err, starts)
					}
					return
				}
				if err != nil || starts != 2 || time.Since(start) != 234*time.Second {
					t.Fatalf("stalled download: %v, starts %d after %s", err, starts, time.Since(start))
				}
			})
		})
	}
}

func TestUVRegistryTimeoutAllowsSlowIndex(t *testing.T) {
	for _, backgroundRAM := range []uint64{0, 1 << 30} {
		t.Run(fmt.Sprint(backgroundRAM), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const failure = "error: Request failed after 1 retry\n" +
					"  Caused by: Failed to fetch: `https://example.invalid/simple/fixture/`\n" +
					"  Caused by: error sending request for url (https://example.invalid/simple/fixture/)\n" +
					"  Caused by: operation timed out\n"
				req := uvRecipe(t)
				req.BackgroundRAM = backgroundRAM
				var runs int
				runner := &stepRunner{install: func(spec contract.ProcessSpec) error {
					if !slices.Contains(spec.Command, "sync") {
						return nil
					}
					runs++
					if runs == 1 {
						time.Sleep(2 * time.Second) // two 1-second reads from uv
						fmt.Fprint(spec.Logs, failure)
						return &buildStepExit{exit: contract.Exit{Code: 1}, tail: failure}
					}
					if spec.Env["UV_HTTP_TIMEOUT"] != "3" {
						t.Errorf("retry read window %q does not cover the slow index", spec.Env["UV_HTTP_TIMEOUT"])
					}
					return nil
				}}
				cache := New(t.TempDir(), nil, runner)
				act, err := cache.Prepare(t.Context(), req)
				if err == nil {
					cache.Release(act.Key)
				}
				if err != nil || runs != 2 {
					t.Fatalf("slow index ended the build: %v, syncs %d", err, runs)
				}
			})
		})
	}
}

func testUVRegistryWaitsForRecovery(t *testing.T, output string, backgroundRAM uint64) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		req := uvRecipe(t)
		req.BackgroundRAM = backgroundRAM
		var recovered, waiting atomic.Bool
		var syncs atomic.Int32
		req.BuildRegistryWait = waiting.Store
		runner := &stepRunner{install: func(spec contract.ProcessSpec) error {
			if !slices.Contains(spec.Command, "sync") {
				return nil
			}
			syncs.Add(1)
			if recovered.Load() {
				return nil
			}
			fmt.Fprint(spec.Logs, output)
			return &buildStepExit{exit: contract.Exit{Code: 1}, tail: output}
		}}
		cache := New(t.TempDir(), nil, runner)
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
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if !waiting.Load() || syncs.Load() < 2 || len(result) != 0 {
			t.Errorf("registry outage ended the receipt: waiting %v, syncs %d, results %d",
				waiting.Load(), syncs.Load(), len(result))
		}
		recovered.Store(true)
		if err := <-result; err != nil || waiting.Load() {
			t.Fatalf("the original preparation did not recover: %v, waiting %v", err, waiting.Load())
		}
	})
}

func TestUVRegistryWaitHonorsCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		waiting := make(chan bool, 2)
		req := contract.EnvRequest{BuildRegistryWait: func(wait bool) { waiting <- wait }}
		result := make(chan error, 1)
		var starts atomic.Int32
		go func() {
			_, _, err := runInstaller(ctx, req, true, "", nil, func(output *installerOutput, _ map[string]string) (contract.AttemptReading, error) {
				starts.Add(1)
				fmt.Fprint(output, uvUnavailableFixture)
				return contract.AttemptReading{}, &buildStepExit{exit: contract.Exit{Code: 1}, tail: uvUnavailableFixture}
			})
			result <- err
		}()
		if !<-waiting {
			t.Fatal("installer did not report the registry wait")
		}
		cancel()
		if err := <-result; err != context.Canceled || <-waiting || starts.Load() != 1 {
			t.Fatalf("registry wait continued after cancellation: %v, starts %d", err, starts.Load())
		}
	})
}

func TestUVRegistryWaitUsesSpecificServerFinding(t *testing.T) {
	for _, tc := range []struct {
		output string
		wait   bool
	}{
		{"error: Request failed after 3 retries\n  Caused by: HTTP status server error (503 Service Unavailable) for url (https://pypi.org/simple/fixture/)\n", true},
		{"  × Failed to download `fixture`\n  ╰─▶ HTTP status client error (404 Not Found) for url\n      (https://files.pythonhosted.org/fixture.whl)\n", false},
		{"error: Failed to build `fixture`\n  Caused by: HTTP status server error (503 Service Unavailable) for url (https://pypi.org/simple/fixture/)\n", false},
		{"error: Request failed after 3 retries\n", false},
		{"error: installer exited with status 1\n", false},
	} {
		if got := failedUVRegistryRequest([]byte(tc.output)); got != tc.wait {
			t.Errorf("registry wait = %t, want %t for %q", got, tc.wait, tc.output)
		}
	}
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
			_, _, err := runInstaller(t.Context(), req, true, root, map[string]string{"UV_CACHE_DIR": root},
				func(output *installerOutput, _ map[string]string) (contract.AttemptReading, error) {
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
	_, output, err := runInstaller(t.Context(), contract.EnvRequest{}, true, root, map[string]string{"UV_CACHE_DIR": root},
		func(output *installerOutput, _ map[string]string) (contract.AttemptReading, error) {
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
		_, _, err := runInstaller(t.Context(), contract.EnvRequest{}, true, root, map[string]string{"UV_CACHE_DIR": root},
			func(output *installerOutput, _ map[string]string) (contract.AttemptReading, error) {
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
