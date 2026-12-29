package dev

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/probe"
	"mycelium/v7/store"
)

type ramProbeTestHost struct{ contract.Prober }

func (p ramProbeTestHost) Inventory(ctx context.Context) (contract.Inventory, error) {
	inv, err := p.Prober.Inventory(ctx)
	inv.Containment = "cgroup-v2"
	return inv, err
}

// This test uses a disposable delegated scope. The prober supplies a 1 GiB
// planning budget, but the supervisor, payloads and enforced limits are real.
func TestRAMProbeBesideService(t *testing.T) {
	if os.Getenv("MYCE_TEST_RAM_PROBE_SCOPE") != "1" {
		t.Skip("requires a disposable delegated Linux scope with no Intel GPU")
	}
	raw, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		t.Fatal(err)
	}
	group, ok := strings.CutPrefix(strings.TrimSpace(string(raw)), "0::/")
	if !ok || !strings.Contains(group, "myce-ram-probe-") || !strings.HasSuffix(group, ".scope") {
		t.Fatal("run this test as the only initial process in a disposable myce-ram-probe scope")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()

	root, clock := t.TempDir(), &Clock{}
	queueDir := filepath.Join(root, "queue")
	if err := os.Mkdir(queueDir, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(filepath.Join(queueDir, "queue.db"), clock)
	if err != nil {
		t.Fatal(err)
	}
	ended := clock.Now().Add(-time.Minute)
	started := ended.Add(-time.Second)
	// Fill the history window without launching hundreds of fixture processes.
	// The real seed below sets the highest peak used for the cap.
	_, seedErr := db.Write(func(tx *store.Tx) error {
		if err := tx.PutMachine(&store.Machine{ID: workerName(0)}); err != nil {
			return err
		}
		for i := range 256 {
			a := &store.Attempt{
				Ref:     contract.AttemptRef{Job: fmt.Sprintf("seed-%d", i), Attempt: 1},
				Machine: workerName(0), Target: contract.ExecutionTarget{Platform: "cpu"},
				StartedAt: &started, EndedAt: &ended, Released: true, Outcome: contract.OutcomeAccepted,
				MemorySources: map[string]contract.MemorySource{"ram": contract.MemoryGuess},
				PeakSamples:   map[string]uint64{"ram": 32 << 20},
			}
			if err := tx.PutAttempt(a); err != nil {
				return err
			}
		}
		return nil
	})
	if err := errors.Join(seedErr, db.Close()); err != nil {
		t.Fatal(err)
	}
	r, err := startWithWorker(Options{Root: root, Clock: clock, Token: "fixture", Workers: 1, MemoryGB: 1},
		func(ctx context.Context, cfg WorkerConfig) error {
			cfg.Node.Slice = filepath.Join("/sys/fs/cgroup", group)
			cfg.Prober = ramProbeTestHost{probe.Fake(8, 1, nil)}
			return RunWorker(ctx, cfg)
		})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	server := httptest.NewServer(r.Handler)
	defer server.Close()
	workers := make(chan error, 1)
	go func() { workers <- r.Workers(ctx, server.URL) }()
	defer func() { cancel(); <-workers }()
	c, err := client.New(client.Config{Queue: server.URL, Token: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	submit := func(class string, gib float64, command string) contract.Job {
		t.Helper()
		j, err := c.Submit(ctx, contract.Spec{Project: "fixture", Class: class,
			Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: gib},
			Run:   contract.RunSpec{Command: []string{"python3", "-c", command}},
		}, "")
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	waitFor := func(id string, ready func(contract.Job) bool) contract.Job {
		t.Helper()
		for {
			j, err := c.Job(ctx, id, "")
			if err != nil {
				t.Fatal(err)
			}
			if ready(j) {
				return j
			}
			if j.State.Terminal() {
				t.Fatalf("job ended early: %s, %+v", j.State, j.ExecutionCause)
			}
			select {
			case <-ctx.Done():
				t.Fatalf("last job state: %s, %+v", j.State, j.Hold)
			case <-time.After(250 * time.Millisecond):
			}
		}
	}
	jobWhen := func(id string, state contract.JobState) contract.Job {
		return waitFor(id, func(j contract.Job) bool { return j.State == state })
	}
	ram := func(mib int) string {
		return fmt.Sprintf("import time\nb=bytearray(%d * 1024 * 1024)\nb[::4096]=b'x' * (len(b)//4096)\n", mib)
	}

	seed := submit("test", 0, ram(96)+"time.sleep(2)")
	jobWhen(seed.ID, contract.StateSucceeded)
	service := submit("interactive", 0.5, ram(96)+
		"while True:\n assert b[0]==120 and b[-4096]==120\n print('service alive', flush=True)\n time.sleep(0.2)")
	jobWhen(service.ID, contract.StateRunning)
	holder := submit("test", 0.25, "import time\ntime.sleep(80)")
	jobWhen(holder.ID, contract.StateRunning)

	small := submit("test", 0, ram(16)+`import os
assert "MYCE_MEMORY_LIMIT_BYTES" not in os.environ
assert open("/proc/self/cgroup").read().strip() == "0::/"
assert open("/sys/fs/cgroup/memory.max").read().strip() == "max"
os.mkdir("/sys/fs/cgroup/nested")
time.sleep(0.3)
`)
	small = jobWhen(small.ID, contract.StateSucceeded)
	if len(small.MemoryAttempts) != 1 || small.MemoryAttempts[0].MemoryEnvelope == nil ||
		small.MemoryAttempts[0].MemoryEnvelope.Source != contract.MemoryRAMProbe {
		t.Fatalf("small attempt did not finish under the probe limit: %+v", small.MemoryAttempts)
	}

	large := submit("test", 0, `import os
with open("probe-marker", "x") as marker:
    marker.write("started")
with open(os.path.join(os.environ["TMPDIR"], "probe-marker"), "x") as marker:
    marker.write("started")
`+ram(192)+"time.sleep(0.3)")
	waiting := waitFor(large.ID, func(j contract.Job) bool {
		return j.State == contract.StateQueued && j.Hold != nil &&
			strings.Contains(j.Hold.Detail, "jobs of unknown size") && len(j.MemoryAttempts) == 1
	})
	if waiting.Starts != 1 {
		t.Fatalf("retry started before the growth guard had room: %d starts", waiting.Starts)
	}
	if _, err := c.CancelInProject(ctx, holder.ID, "fixture"); err != nil {
		t.Fatal(err)
	}
	large = jobWhen(large.ID, contract.StateSucceeded)
	if len(large.MemoryAttempts) != 2 || large.Starts != 2 || large.Losses != 0 {
		t.Fatalf("want one capped stop and one success: starts %d, attempts %+v", large.Starts, large.MemoryAttempts)
	}
	first, second := large.MemoryAttempts[0], large.MemoryAttempts[1]
	if first.MemoryEnvelope == nil || first.MemoryEnvelope.Source != contract.MemoryRAMProbe ||
		first.Stop == nil || first.Stop.Cause == nil || first.Stop.Cause.Code != "memory_killed" ||
		second.MemoryEnvelope == nil || second.MemoryEnvelope.Source != contract.MemoryGuess ||
		second.MemoryEnvelope.HostGB < first.MemoryEnvelope.HostGB {
		t.Fatalf("want a kernel cap stop and an uncapped retry: %+v, %+v", first, second)
	}
	var history contract.LedgerPage
	if err := c.Call(ctx, http.MethodGet, client.JobPath(large.ID, "/ledger"), nil, &history); err != nil {
		t.Fatal(err)
	}
	want := fmt.Sprintf("memory stop: it needed more than the %.3g GiB this try was limited to, so it runs again without that limit", first.MemoryEnvelope.HostGB)
	if !slices.ContainsFunc(history.Entries, func(e contract.LedgerEntry) bool {
		return e.Attempt == 1 && e.Reason == want
	}) {
		t.Fatalf("first attempt missing ledger note %q: %+v", want, history.Entries)
	}
	service = jobWhen(service.ID, contract.StateRunning)
	if service.Starts != 1 {
		t.Fatalf("service restarted: %d starts", service.Starts)
	}
	logs, err := c.Logs(ctx, service.ID, 0)
	if err != nil || len(logs) == 0 || !strings.Contains(logs[len(logs)-1].Text, "service alive") {
		t.Fatalf("service stopped reporting intact memory: %v, %+v", err, logs)
	}
	t.Logf("small job succeeded under %.3f GiB; large job retried without a cap; service kept its process and memory", first.MemoryEnvelope.HostGB)
}
