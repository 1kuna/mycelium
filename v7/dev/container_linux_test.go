package dev

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// A fake worker normally derives free RAM from attempt footprints, so it
// cannot see double counting. Take the container charge independently.
type containerProbe struct {
	contract.Prober
	file     string
	measured atomic.Uint64
}

func (p *containerProbe) Memory(ctx context.Context, attempts []contract.Process) (contract.Sample, error) {
	s, err := p.Prober.Memory(ctx, attempts)
	if err != nil {
		return s, err
	}
	id, _ := os.ReadFile(p.file)
	if len(strings.TrimSpace(string(id))) != 64 {
		return s, nil
	}
	data, _ := os.ReadFile("/sys/fs/cgroup/system.slice/docker-" + strings.TrimSpace(string(id)) + ".scope/memory.current")
	n, _ := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	if n > 0 {
		s.Pools[0].FreeBytes = s.Pools[0].CapacityBytes - min(n, s.Pools[0].CapacityBytes)
		p.measured.Store(n)
	}
	return s, nil
}
func (p *containerProbe) Sample(ctx context.Context, a []contract.Process, notify func(contract.Sample)) (contract.Sample, error) {
	s, err := p.Memory(ctx, a)
	if err == nil {
		notify(s)
	}
	return s, err
}

func TestContainerRoom(t *testing.T) {
	image := os.Getenv("MYCE_TEST_ENGINE_IMAGE")
	if image == "" {
		t.Skip("requires an isolated Docker engine with a busybox image and systemd cgroups")
	}
	for _, before := range []bool{true, false} {
		t.Run(fmt.Sprintf("before=%t", before), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			root := t.TempDir()
			p := &containerProbe{file: filepath.Join(root, "container")}
			const token = "fixture-container"
			session, err := startWithWorker(Options{Root: root, Clock: &Clock{}, Workers: 1, Cards: 1, MemoryGB: 192.0 / 1024, Token: token}, func(ctx context.Context, cfg WorkerConfig) error {
				p.Prober = cfg.Prober
				cfg.Prober = p
				return RunWorker(ctx, cfg)
			})
			if err != nil {
				t.Fatal(err)
			}
			defer session.Close()
			srv := httptest.NewServer(session.Handler)
			defer srv.Close()
			c, err := client.New(client.Config{Queue: srv.URL, Token: token})
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- session.Workers(ctx, srv.URL) }()
			defer func() {
				cancel()
				if err := <-done; err != nil {
					t.Error(err)
				}
			}()
			submit := func(key, script string, mb float64) contract.Job {
				j, err := c.Submit(ctx, contract.Spec{Project: "fixture", SubmissionKey: key, Name: key, Run: contract.RunSpec{Command: []string{"sh", "-ec", script}}, Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: mb / 1024, CPUCores: 1}}, "")
				if err != nil {
					t.Fatal(err)
				}
				return j
			}
			prefix := ""
			if before {
				prefix = "unset DOCKER_HOST; "
			}
			large := submit("large", prefix+fmt.Sprintf(`docker run --rm -d --shm-size=160m %q sh -c 'dd if=/dev/zero of=/dev/shm/payload bs=1M count=124; sleep 60' >%q; exec sleep 60`, image, p.file), 128)
			defer func() {
				b, _ := os.ReadFile(p.file)
				if id := strings.TrimSpace(string(b)); len(id) == 64 {
					exec.Command("docker", "rm", "-f", id).Run()
				}
			}()
			get := func(j contract.Job) contract.Job {
				v, err := c.Job(ctx, j.ID, "")
				if err != nil {
					t.Fatal(err)
				}
				if v.State == contract.StateFailed {
					t.Fatalf("%s failed: %s %+v", v.ID, v.Reason, v.ExecutionCause)
				}
				return v
			}
			for p.measured.Load() < 124<<20 {
				large = get(large)
				time.Sleep(50 * time.Millisecond)
			}
			time.Sleep(time.Second)
			when := time.Now()
			small := submit("small", "true", 32)
			for !small.State.Terminal() && (!before || time.Since(when) < 3*time.Second) {
				time.Sleep(50 * time.Millisecond)
				small = get(small)
			}
			large = get(large)
			t.Logf("container %d bytes; large %s %s; small %s after %s %s", p.measured.Load(), large.State, large.Reason, small.State, time.Since(when), small.Reason)
			if large.State != contract.StateRunning || before && small.State != contract.StateQueued || !before && small.State != contract.StateSucceeded {
				t.Fail()
			}
		})
	}
}
