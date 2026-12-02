package myce

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Fake kernel files make delegation and launch ordering laptop-testable.
type fakeMemoryFS struct{ osMemoryFS }

func (fakeMemoryFS) setOOMScore(int, int) error { return nil }

func (f fakeMemoryFS) ReadFile(p string) ([]byte, error) {
	// Worker memory sensors stay synthetic on every laptop platform.
	switch p {
	case "/proc/meminfo":
		return []byte("MemAvailable: 67108864 kB\nSwapTotal: 8388608 kB\nSwapFree: 8388608 kB\n"), nil
	case "/proc/vmstat":
		return []byte("oom_kill 0\npswpout 0\n"), nil
	case "/proc/pressure/memory":
		return []byte("some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"), nil
	}
	b, err := f.osMemoryFS.ReadFile(p)
	if errors.Is(err, os.ErrNotExist) && filepath.Base(p) == "memory.events.local" {
		return f.osMemoryFS.ReadFile(filepath.Join(filepath.Dir(p), "memory.events"))
	}
	return b, err
}

func (f fakeMemoryFS) Mkdir(p string) error {
	if err := os.Mkdir(p, 0700); err != nil {
		return err
	}
	for name, value := range map[string]string{"cgroup.procs": "", "cgroup.events": "populated 0\n", "memory.max": "max", "memory.swap.max": "max", "memory.oom.group": "0", "memory.events": "oom 0\noom_kill 0\n", "memory.pressure": "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n", "cgroup.kill": ""} {
		if err := os.WriteFile(filepath.Join(p, name), []byte(value), 0600); err != nil {
			return err
		}
	}
	return nil
}
func (f fakeMemoryFS) WriteFile(p string, b []byte) error {
	if filepath.Base(filepath.Dir(p)) == "worker" && filepath.Base(p) == "cgroup.procs" {
		if err := os.WriteFile(filepath.Join(filepath.Dir(filepath.Dir(p)), "cgroup.procs"), nil, 0600); err != nil {
			return err
		}
	}
	return f.osMemoryFS.WriteFile(p, b)
}
func (f fakeMemoryFS) Remove(p string) error {
	entries, err := os.ReadDir(p)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			if err := os.Remove(filepath.Join(p, entry.Name())); err != nil {
				return err
			}
		}
	}
	return os.Remove(p)
}
func fakeCeilings(t *testing.T) *memoryCeilings {
	t.Helper()
	root := t.TempDir()
	for name, value := range map[string]string{"cgroup.controllers": "memory cpu", "cgroup.subtree_control": "", "cgroup.procs": "42\n"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(value), 0600); err != nil {
			t.Fatal(err)
		}
	}
	c, err := delegateMemory(fakeMemoryFS{}, root, 42)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestMemoryCeilingWorkerOOMIsCommandFailure(t *testing.T) {
	w := recoveryWorker(t)
	w.memoryCeilings = fakeCeilings(t)
	w.memoryCeilings.fs = envelopePeakFS{oom: true}
	w.HostMemorySource = func(context.Context) (float64, error) { return 31, nil }
	s, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	j := recoveryJob(t, []string{"sh", "-c", "exit 137"})
	j.Spec.Resumable = false
	j.Spec.Needs.HostMemoryGB = 5
	j.Memory = &MemoryPools{RAM: memoryPoolEstimate{TypicalGB: 5, ChargeGB: 5}, LimitGB: 5, MeasuredRAM: true}
	limit := 5.0
	j.Spec.MemoryLimitGB = &limit
	w = workerWithPreparedCheckpoint(t, w, s, j)
	p, err := startAfterFixtureInputs(t, w, s, j)
	if err != nil {
		t.Fatal(err)
	}
	select {
	case f := <-p.done:
		if f.err != nil || f.result.Success || f.result.Interrupted || f.result.ReleasePending || f.result.Error != "exceeded its 5 GiB memory ceiling" {
			t.Fatalf("result %+v", f)
		}
		q, _ := fixture(t)
		m := machine("worker", "fake")
		m.HostMemoryMeasured = true
		m.HostAvailableMemoryGB = 31
		check(t, q, m, nil)
		submitted := submit(t, q, j.Spec)
		running := check(t, q, m, nil).Job
		r := f.result
		r.Machine = m.ID
		r.Session = m.Session
		r.Execution = Execution{ID: running.ID, Attempt: running.Attempt}
		if err = q.Complete(r); err != nil {
			t.Fatal(err)
		}
		got := job(t, q, submitted.ID)
		if got.State != "failed" || got.Losses != 0 {
			t.Fatalf("OOM treated as loss: %+v", got)
		}
		public, err := q.publicSnapshot()
		if err != nil {
			t.Fatal(err)
		}
		for _, got := range public.Jobs {
			if got.ID == submitted.ID && !strings.Contains(got.Reason, "explicit memory limit") {
				t.Fatal(got.Reason)
			}
		}
	case <-time.After(testWaitTimeout):
		t.Fatal("worker did not finish")
	}
}

func TestMemoryCeilingFinalLiveRAMGate(t *testing.T) {
	w := recoveryWorker(t)
	calls := 0
	w.HostMemorySource = func(context.Context) (float64, error) {
		calls++
		if calls == 1 {
			return 31, nil
		}
		return 0, nil
	}
	s, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	j := recoveryJob(t, []string{"true"})
	j.Spec.Resumable = false
	j.Spec.Needs.HostMemoryGB = 5
	j.Memory = &MemoryPools{RAM: memoryPoolEstimate{TypicalGB: 5, ChargeGB: 5}, MeasuredRAM: true}
	if p, err := startAfterFixtureInputs(t, w, s, j); err == nil || p != nil || !strings.Contains(err.Error(), memoryWaitReason) {
		t.Fatalf("preparation stale RAM admitted: %v %v", p, err)
	}
}

type deniedMemoryFS struct{ fakeMemoryFS }

func (f deniedMemoryFS) WriteFile(p string, b []byte) error {
	if filepath.Base(p) == "cgroup.procs" && strings.Contains(filepath.Base(filepath.Dir(p)), "attempt-") {
		return os.ErrPermission
	}
	return f.fakeMemoryFS.WriteFile(p, b)
}
func TestMemoryCeilingAttachFailureNeverRunsPayload(t *testing.T) {
	w := recoveryWorker(t)
	w.memoryCeilings = fakeCeilings(t)
	w.memoryCeilings.fs = deniedMemoryFS{}
	w.HostMemorySource = func(context.Context) (float64, error) { return 31, nil }
	s, err := w.openStore()
	if err != nil {
		t.Fatal(err)
	}
	defer s.close()
	j := recoveryJob(t, []string{"touch", "{work}/started"})
	marker := filepath.Join(s.dir, "job-files", j.ID, "1", "started")
	j.Spec.Resumable = false
	j.Spec.Needs.HostMemoryGB = 5
	j.Memory = &MemoryPools{RAM: memoryPoolEstimate{TypicalGB: 5, ChargeGB: 5}, MeasuredRAM: true}
	if p, err := startAfterFixtureInputs(t, w, s, j); err == nil || p != nil {
		t.Fatalf("attach refusal ignored: %v %v", p, err)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatal("payload escaped gate")
	}
}

func TestMemoryCeilingLinuxIntegration(t *testing.T) {
	root := os.Getenv("MYCE_TEST_MEMORY_CGROUP")
	if runtime.GOOS != "linux" || root == "" {
		t.Skip("requires Linux and explicit MYCE_TEST_MEMORY_CGROUP delegated parent; run tests from its worker leaf")
	}
	root = filepath.Clean(root)
	if !strings.HasPrefix(root, "/sys/fs/cgroup/") {
		t.Fatal("integration root must be a delegated cgroup v2 directory")
	}
	membership, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Fatal(err)
	}
	want := "0::" + strings.TrimPrefix(filepath.Join(root, "worker"), "/sys/fs/cgroup")
	if !strings.Contains(string(membership), want+"\n") {
		t.Skip("test runner must already belong to the supplied parent's worker leaf")
	}
	c, err := delegateMemory(osMemoryFS{}, root, os.Getpid())
	if err != nil {
		t.Skipf("delegation unavailable: %v", err)
	}
	a, err := c.create("attempt-integration-"+ID(), 32<<20, 0)
	if err != nil {
		t.Skipf("memory controller unavailable: %v", err)
	}
	defer func() {
		if err := a.cleanup(RealClock{}); err != nil {
			t.Error(err)
		}
	}()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	defer writer.Close()
	cmd := exec.Command("sh", "-c", `read gate || exit 125; exec "$@"`, "memory-test", os.Args[0], "-test.run=^TestMemoryCeilingAllocationHelper$")
	cmd.Stdin = reader
	for _, v := range os.Environ() {
		if !strings.HasPrefix(v, "MYCE_TOKEN=") {
			cmd.Env = append(cmd.Env, v)
		}
	}
	cmd.Env = append(cmd.Env, "MYCE_TEST_ALLOCATE_MEMORY=1")
	if err = cmd.Start(); err != nil {
		t.Fatal(err)
	}
	if err = a.attach(cmd.Process.Pid); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal(err)
	}
	if _, err = writer.Write([]byte("start\n")); err != nil {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		t.Fatal(err)
	}
	if err = cmd.Wait(); err == nil {
		t.Fatal("allocation did not hit the ceiling")
	}
	if err = a.failure(); err == nil || err.Error() != "exceeded its 0.03125 GiB memory ceiling" {
		t.Fatalf("real kernel OOM evidence: %v", err)
	}
	t.Run("joint victim order", func(t *testing.T) {
		productionScore := attemptOOMScore(Job{PriorityPolicy: PriorityMatch{Tier: "production", Index: 0}})
		// The fleet gate is itself a demoted attempt. Restore enough range
		// for this fixture to distinguish the production and lower tiers.
		// A systemd user manager may impose a privileged minimum above zero.
		const oomAdjust = "/proc/self/oom_score_adj"
		baseline, err := os.ReadFile(oomAdjust)
		if err != nil {
			t.Fatal(err)
		}
		score, err := strconv.Atoi(strings.TrimSpace(string(baseline)))
		if err != nil {
			t.Fatal(err)
		}
		if score > productionScore {
			if err := os.WriteFile(oomAdjust, []byte(strconv.Itoa(productionScore)), 0); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.WriteFile(oomAdjust, baseline, 0); err != nil {
					t.Error(err)
				}
			})
		}
		joint, err := c.create("joint-integration-"+ID(), 256<<20, 0)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := joint.cleanup(RealClock{}); err != nil {
				t.Error(err)
			}
		}()
		children, err := joint.children()
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		start := func(name string, score int) (*exec.Cmd, *os.File, *bufio.Reader, *memoryAttempt) {
			t.Helper()
			a, err := children.create(name, 224<<20, 0)
			if err != nil {
				t.Fatal(err)
			}
			a.oomScore = score
			r, w, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { r.Close(); w.Close() })
			cmd := exec.CommandContext(ctx, "sh", "-c", `read gate || exit 125; exec "$@"`, "memory-test", os.Args[0], "-test.run=^TestMemoryCeilingAllocationHelper$")
			cmd.Stdin = r
			cmd.Env = append(withoutMyceToken(os.Environ()), "MYCE_TEST_ALLOCATE_MEMORY=1", "MYCE_TEST_MEMORY_HOLD=1")
			out, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
			if err := a.attach(cmd.Process.Pid); err != nil {
				t.Fatal(err)
			}
			if _, err := w.WriteString("start\n"); err != nil {
				t.Fatal(err)
			}
			return cmd, w, bufio.NewReader(out), a
		}
		production, gate, ready, protected := start("production", attemptOOMScore(Job{PriorityPolicy: PriorityMatch{Tier: "experiment", Index: 2}}))
		if line, err := ready.ReadString('\n'); err != nil || line != "allocated\n" {
			t.Fatalf("production allocation: %q %v (exit: %v, member OOM: %v, joint OOM: %v)",
				line, err, production.Wait(), protected.failure(), joint.localLimitFailure())
		}
		// A loaded model can be promoted without being restarted. Verify that
		// the unprivileged owner can restore the production bias.
		if err := protected.updateOOMScore(productionScore); err != nil {
			t.Fatal(err)
		}
		lower, _, _, victim := start("experiment", attemptOOMScore(Job{PriorityPolicy: PriorityMatch{Tier: "experiment", Index: 2}}))
		if err := lower.Wait(); err == nil {
			t.Fatal("joint overflow did not kill lower tier")
		}
		if err := victim.failure(); err == nil {
			t.Fatal("lower tier has no kernel OOM victim evidence")
		}
		local, err := victim.fs.ReadFile(filepath.Join(victim.path, "memory.events.local"))
		if err != nil || memoryCounters(local)["oom"] != 0 {
			t.Fatalf("victim hit its own limit: %s %v", local, err)
		}
		events, err := joint.fs.ReadFile(filepath.Join(joint.path, "memory.events.local"))
		if err != nil || memoryCounters(events)["oom"] == 0 {
			t.Fatalf("joint limit did not trigger: %s %v", events, err)
		}
		if err := protected.failure(); err != nil {
			t.Fatal("production killed", err)
		}
		if _, err := gate.WriteString("finish\n"); err != nil {
			t.Fatal(err)
		}
		if err := production.Wait(); err != nil {
			t.Fatal("production did not survive", err)
		}
	})
}
func TestMemoryCeilingAllocationHelper(t *testing.T) {
	if os.Getenv("MYCE_TEST_ALLOCATE_MEMORY") != "1" {
		return
	}
	size := 128 << 20
	if os.Getenv("MYCE_TEST_MEMORY_HOLD") == "1" {
		size = 160 << 20
	}
	b := make([]byte, size)
	faultMemoryPages(b)
	if os.Getenv("MYCE_TEST_MEMORY_HOLD") == "1" {
		fmt.Println("allocated")
		_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
	}
	runtime.KeepAlive(b)
	os.Exit(0)
}

// Charge the requested physical pages without charging the race detector's
// shadow pages for this synthetic allocation.
//
//go:norace
func faultMemoryPages(b []byte) {
	for i := 0; i < len(b); i += os.Getpagesize() {
		b[i] = 1
	}
}
