package env

import (
	"context"
	"fmt"
	"io"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
)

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
		"attempt": func(t *testing.T, c *Cache, req contract.EnvRequest) {
			m, err := c.installInAttempt(t.Context(), req, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			if leaked(activation(c.envDir(m.Key), m).Env) {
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
				_, _, err := runInstaller(t.Context(), contract.EnvRequest{}, true, map[string]string{},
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
				req.PrivateRoot = t.TempDir()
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
		req.PrivateRoot = t.TempDir()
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
			_, _, err := runInstaller(ctx, req, true, nil, func(output *installerOutput, _ map[string]string) (contract.AttemptReading, error) {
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
