package myce

import (
	"context"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestEnvironmentCPURecipes(t *testing.T) {
	dir := t.TempDir()
	for name, data := range map[string]string{
		"uv.lock": "locked-uv", "pyproject.toml": "[project]\nname='example'\n",
		"pixi.lock": "locked-pixi", "pixi.toml": "[workspace]\nchannels=['conda-forge']\nplatforms=['linux-64','osx-arm64']\n[dependencies]\npython='>=3.12,<3.13'\nuv='*'\nffmpeg='*'\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0700); err != nil {
			t.Fatal(err)
		}
	}
	catalogFile := filepath.Join(dir, "catalog.yaml")
	for _, recipe := range []string{
		"python: '3.12', lock_file: uv.lock", "backend: pixi, lock_file: pixi.lock",
	} {
		if err := os.WriteFile(catalogFile, []byte("environments:\n  tools:\n    cpu: {"+recipe+"}\n"), 0600); err != nil {
			t.Fatal(err)
		}
		catalog, err := ReadEnvironments(catalogFile)
		if err != nil {
			t.Fatalf("CPU recipe %s: %v", recipe, err)
		}
		q, _ := fixture(t)
		if err := q.ConfigureEnvironments(catalog); err != nil {
			t.Fatal(err)
		}
		s := cpuSpec(1, 1)
		s.Environment.Name = "tools"
		j := submit(t, q, s)
		for _, hostOS := range []string{"linux", "darwin"} {
			m := cpuMachine("host", "host", "cpu", 4, 8)
			m.CapabilityProfile.OS = hostOS
			m.FreeHostMemoryGB = 8
			m.EnvironmentBuilder = true
			if !(*Queue)(nil).fits(j, &m, 0) || environmentKey(j, &m) != catalog.Environments["tools"]["cpu"].Key {
				t.Fatalf("CPU recipe unavailable on %s: %s", hostOS, recipe)
			}
		}
		// Any still filters by the exact recipe; GPU work cannot borrow cpu.
		anyJob := *j
		anyJob.Spec = spec("experiment")
		anyJob.Spec.Environment.Name = "tools"
		gpu := cpuMachine("gpu", "gpu", "fake", 4, 8)
		gpu.FreeHostMemoryGB = 8
		gpu.EnvironmentBuilder = true
		if (*Queue)(nil).fits(&anyJob, &gpu, 8) {
			t.Fatal("any borrowed a CPU recipe for GPU work")
		}
		cpu := cpuMachineView(&gpu)
		gpuOnly := *j
		gpuOnly.EnvironmentRecipes = map[string]EnvironmentRecipe{"fake": binaryRecipe(t, "fake")}
		if (*Queue)(nil).fits(&gpuOnly, cpu, 0) {
			t.Fatal("CPU work borrowed a GPU recipe")
		}
	}
	q, _ := fixture(t)
	for _, platforms := range [][]string{{"cpu"}, {"cpu", "fake"}, nil} {
		r, err := q.resolveEnvironment(Environment{LockFile: filepath.Join(dir, "uv.lock"), Python: "3.12", Platforms: platforms})
		if err != nil || r["cpu"].Key == "" || r["cpu"].Platform != "cpu" {
			t.Fatalf("inline CPU resolution (%v): %v, %v", platforms, r, err)
		}
		if len(platforms) > 0 && len(r) != len(platforms) {
			t.Fatalf("inline platforms widened: %v", r)
		}
		if other, ok := r["fake"]; ok && other.Key == r["cpu"].Key {
			t.Fatal("CPU and GPU cache identities alias")
		}
	}
}

func TestEnvironmentCPUWorkerBuildAndExecute(t *testing.T) {
	builds := fakePixi(t) // Existing offline installer fixture, no package downloads.
	for _, kind := range []string{"inline-uv", "catalog-pixi", "inline-pixi"} {
		t.Run(kind, func(t *testing.T) {
			var buildsStart int64
			if info, err := os.Stat(builds); err == nil {
				buildsStart = info.Size()
			}
			q, _ := fixture(t)
			s := cpuSpec(1, .1)
			s.Run.Command = []string{"env-check"}
			if kind != "inline-uv" {
				r := pixiRecipe(t, "cpu-lock")
				catalogFile := filepath.Join(filepath.Dir(r.LockFile), "catalog.yaml")
				if err := os.WriteFile(catalogFile, []byte("environments:\n  tools:\n    cpu: {backend: pixi, lock_file: pixi.lock}\n"), 0600); err != nil {
					t.Fatal(err)
				}
				catalog, err := ReadEnvironments(catalogFile)
				if err != nil {
					t.Fatal(err)
				}
				if err := q.ConfigureEnvironments(catalog); err != nil {
					t.Fatal(err)
				}
				s.Environment.Name = "tools"
				if kind == "inline-pixi" {
					s.Environment = Environment{Backend: "pixi", LockFile: r.LockFile, Platforms: []string{"cpu"}}
				}
				s.Run.Command = []string{"sh", "-c", `test "${PATH%%:*}" = "$CONDA_PREFIX/bin" && test "$MYCE_PLATFORM" = cpu && tool`}
			} else {
				lock := filepath.Join(t.TempDir(), "requirements.txt")
				if err := os.WriteFile(lock, []byte("example==1.0\n"), 0600); err != nil {
					t.Fatal(err)
				}
				s.Environment = Environment{LockFile: lock, Python: "3.12", Platforms: []string{"cpu"}}
			}
			j := submit(t, q, s)
			if j.EnvironmentRecipes["cpu"].Key == "" {
				t.Fatal("CPU job lost its environment recipe")
			}
			ctx, cancel := context.WithCancel(context.Background())
			m := m3Machine() // GPU host serving CPU work through its CPU target.
			trace := &DevWorkerTrace{}
			server := httptest.NewServer(trace.wrap(API{Queue: q, Token: "test"}.Handler()))
			t.Cleanup(server.Close)
			var probeStarts, probeFinishes atomic.Uint64
			w := Worker{EnvironmentLimit: 1 << 30, StateDir: newTestStateRoot(t), Client: Client{URL: server.URL, Token: "test", devWorkerTrace: trace}, Machine: m, Interval: time.Millisecond,
				CPUIsolationProbe: func(context.Context) error { return nil },
				InventoryProbe: func(context.Context) ([]MachineDevice, error) {
					probeStarts.Add(1)
					defer probeFinishes.Add(1)
					return slices.Clone(m.Devices), nil
				},
			}
			if kind == "inline-uv" {
				w.environmentRun = func(_ context.Context, argv []string, dir string, _ []string, _, _ io.Writer) error {
					if data, err := os.ReadFile(filepath.Join(dir, "requirements.txt")); err != nil || string(data) != "example==1.0\n" {
						return fmt.Errorf("staged recipe bytes: %q, %v", data, err)
					}
					if argv[0] != "uv" || (argv[1] != "venv" && argv[1] != "pip") {
						return fmt.Errorf("unexpected builder: %v", argv)
					}
					bin := filepath.Join(dir, "venv", "bin")
					if err := os.MkdirAll(bin, 0700); err != nil {
						return err
					}
					return os.WriteFile(filepath.Join(bin, "env-check"), []byte("#!/bin/sh\nset -eu\ntest \"${PATH%%:*}\" = \"$VIRTUAL_ENV/bin\"\ntest \"$MYCE_PLATFORM\" = cpu\necho cpu-env-ok\n"), 0700)
				}
			}
			done := make(chan error, 1)
			go func() { done <- w.Run(ctx) }()
			defer func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}()
			defer func() {
				if !t.Failed() {
					return
				}
				t.Logf("probe starts=%d finishes=%d\nworker control spans:\n%s", probeStarts.Load(), probeFinishes.Load(), trace)
				logCPUEnvironmentFailure(t, q, j.ID, m.ID)
				buildLog := filepath.Join(w.StateDir, "environment-cache", j.EnvironmentRecipes["cpu"].Key+".build.log")
				t.Logf("worker build log tail: %q", readEnvironmentLogTail(buildLog, 0))
				if kind != "inline-uv" {
					t.Logf("fake Pixi install markers: %q", readEnvironmentLogTail(builds, buildsStart))
				}
			}()
			waitCtx, stopWait := context.WithTimeout(ctx, 10*time.Second)
			defer stopWait()
			got, err := w.Client.Wait(waitCtx, j.ID)
			if err != nil || got.State != "succeeded" || !got.ReleaseConfirmed || len(got.AllocatedDevices) != 0 {
				t.Fatalf("CPU environment job: %+v, %v", got, err)
			}
			logs, err := q.Logs(j.ID, 0)
			want := "cpu-env-ok"
			if kind != "inline-uv" {
				want = "activated:yes"
			}
			if err != nil || !strings.Contains(fmt.Sprint(logs), want) {
				t.Fatalf("environment command output: %v, %v", logs, err)
			}
		})
	}
}

func logCPUEnvironmentFailure(t *testing.T, q *Queue, jobID, machineID string) {
	t.Helper()
	q.mu.Lock()
	now := q.clock.Now()
	j := q.s.Jobs[jobID]
	state, reason, attempt := j.State, j.Reason, j.Attempt
	var inventory *InventoryObservation
	var reports []EnvironmentReport
	if machine := q.s.Machines[machineID]; machine != nil {
		inventory = safeInventoryObservation(machine.InventoryProbe)
		reports = slices.Clone(machine.EnvironmentReports)
	}
	q.mu.Unlock()
	t.Logf("queue time=%s state=%s reason=%q attempt=%d inventory=%+v fresh=%t environment reports=%+v",
		now, state, reason, attempt, inventory, inventoryObservationFresh(inventory, now), reports)
	ledger, err := q.JobLedger(jobID, 0, -1, 64)
	t.Logf("attempt ledger: %+v, error=%v", ledger, err)
}
