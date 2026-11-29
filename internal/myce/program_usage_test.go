package myce

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// The hermetic harness disables hardware probes. Supply clean attempt telemetry
// through the existing sampler seam; Usage alone must never authorize learning.
func programUsageMemoryProbe() *processMemoryProbe {
	return &processMemoryProbe{
		Resident: func(groups map[int]bool) (uint64, int, error) {
			return 512 << 20, len(groups), nil
		},
		Pressure: func(context.Context) (*gpuHostState, error) {
			return &gpuHostState{available: 64, level: 1}, nil
		},
	}
}

func TestProgramUsageRealRunnerLearnsWithoutHardware(t *testing.T) {
	q, _ := fixture(t)
	const worker = "fake-hypha"
	ready := make(chan struct{}, 1)
	api := API{Queue: q, Token: "throwaway"}.Handler()
	server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, req *http.Request) {
		api.ServeHTTP(rw, req)
		if req.URL.Path == "/api/workers/checkin" {
			q.mu.RLock()
			m := q.s.Machines[worker]
			negotiated := m != nil && m.MemoryShadow != nil && m.MemoryShadow.stopForecast
			q.mu.RUnlock()
			if negotiated {
				select {
				case ready <- struct{}{}:
				default:
				}
			}
		}
	}))
	t.Cleanup(server.Close)
	e := fakeExtension(t)
	root, shared := t.TempDir(), t.TempDir()
	installQualified(t, root, e, "")
	if err := q.AddExtension(e); err != nil {
		t.Fatal(err)
	}
	script := `test -z "$MYCE_TOKEN" || exit 99
printf '{"memory_gb":2,"host_memory_gb":0.5}' > "$MYCE_USAGE_FILE"
printf useful-result > output
`
	if err := os.WriteFile(filepath.Join(shared, "script"), []byte(script), 0600); err != nil {
		t.Fatal(err)
	}
	s := placementSpec(true)
	s.Inputs["script"] = "script"
	s.Outputs = map[string]string{"output": "results"}
	s.Run.Env = map[string]string{"MYCE_USAGE_FILE": "payload-must-not-choose-report"}
	ctx, cancel := context.WithCancel(context.Background())
	w := Worker{EnvironmentLimit: 1 << 30, Client: Client{URL: server.URL, Token: "throwaway"}, Machine: machine(worker, "fake"), ExtensionRoot: root, JobFileRoot: shared, StateDir: newTestStateRoot(t), Interval: 5 * time.Millisecond, devEnvironmentSizing: true}
	w.processMemory = programUsageMemoryProbe()
	// R5 learns the complete worker footprint, including on a hardware-free
	// dev worker. The script's self-reported 2 GiB is a separate diagnostic.
	w.processMemory.OwnedFootprint = func(roots map[int]string) (uint64, uint64, int, error) {
		return 512 << 20, 0, len(roots), nil
	}
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(testWaitTimeout):
			t.Error("worker did not exit")
		}
	})
	// The first check-in negotiates the sampled-memory protocol. A job
	// assigned on that check-in still uses legacy sizing for its attempt.
	select {
	case <-ready:
	case <-time.After(testWaitTimeout):
		t.Fatal("worker did not report negotiated memory telemetry")
	}
	j := submit(t, q, s)
	await(t, func() bool { return terminal(job(t, q, j.ID).State) })
	completed := job(t, q, j.ID)
	if completed.State != "succeeded" || completed.Memory == nil || !completed.Memory.RAM.Learned || completed.Memory.RAM.PeakGB < .5 {
		t.Fatal("real runner did not measure", completed)
	}
	if len(completed.MemoryAttempts) != 1 || completed.MemoryAttempts[0].LearningReason != "eligible" {
		t.Fatal("runner did not supply eligible memory telemetry", completed.MemoryAttempts)
	}
	q.mu.Lock()
	key := pooledEvidenceKey(completed, q.s.Machines[completed.Machine])
	estimate := q.memoryEvidence.expected(key, 0, 64, true, false)
	q.mu.Unlock()
	if estimate.Evidence.Level != "exact" || estimate.Evidence.Runs != 1 || estimate.ChargeGB != .5 {
		t.Fatal("worker measurement did not reach the evidence store", estimate, completed.MemoryAttempts[0].MemoryPeak.Learned)
	}
	data, err := os.ReadFile(filepath.Join(shared, completed.OutputFiles["output"]))
	if err != nil || string(data) != "useful-result" {
		t.Fatal("output mismatch", err)
	}
	// Persisted attempt result carries its observation through reconnect/replay.
	entries, err := filepath.Glob(filepath.Join(w.StateDir, "*.result.json"))
	if err != nil || len(entries) != 1 {
		t.Fatal("result spool missing", err)
	}
	data, err = os.ReadFile(entries[0])
	var r Result
	if err != nil || json.Unmarshal(data, &r) != nil || r.Usage == nil || r.Usage.MemoryGB != 2 {
		t.Fatal("observation not attempt-persistent", err)
	}
}

func TestProgramUsageRelativeStateNoNAS(t *testing.T) {
	q, _ := fixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 1<<20, true); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "throwaway"}.Handler())
	t.Cleanup(server.Close)
	c := Client{URL: server.URL, Token: "throwaway"}
	e := fakeExtension(t)
	root := t.TempDir()
	installQualified(t, root, e, "")
	if err := q.AddExtension(e); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(t.TempDir(), "script")
	script := `test -z "$MYCE_TOKEN" || exit 99
case "$MYCE_USAGE_FILE" in /*) ;; *) exit 97;; esac
case "$MYCE_CHECKPOINT_DIR" in /*) ;; *) exit 96;; esac
printf '{"memory_gb":2,"host_memory_gb":0.5}' > "$MYCE_USAGE_FILE"
printf useful-result > output
`
	if err := os.WriteFile(source, []byte(script), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(source)
	if err != nil {
		t.Fatal(err)
	}
	if err = c.UploadFile(context.Background(), source, ref); err != nil {
		t.Fatal(err)
	}
	spec := placementSpec(true)
	spec.Inputs = nil
	spec.Files = FileManifest{"script": ref}
	spec.Outputs = map[string]string{"output": "results"}
	j := submit(t, q, spec)
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	state, err := filepath.Rel(cwd, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	w := Worker{EnvironmentLimit: 1 << 30, Client: c, Machine: machine("relative-state", "fake"), ExtensionRoot: root, StateDir: state, Interval: 5 * time.Millisecond}
	w.processMemory = programUsageMemoryProbe()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(testWaitTimeout):
			t.Error("worker did not exit")
		}
	})
	await(t, func() bool { return terminal(job(t, q, j.ID).State) })
	completed := job(t, q, j.ID)
	if completed.State != "succeeded" || completed.Memory == nil || completed.Memory.RAM.PeakGB <= 0 {
		t.Fatalf("relative spool: state=%s reason=%s memory=%v", completed.State, completed.Reason, completed.Memory)
	}
	if len(completed.MemoryAttempts) != 1 || completed.MemoryAttempts[0].LearningReason != "eligible" {
		t.Fatal("runner did not supply eligible memory telemetry", completed.MemoryAttempts)
	}
	dest := filepath.Join(t.TempDir(), "output")
	if err = c.DownloadFile(context.Background(), completed.OutputRefs["output"], dest); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(dest)
	if err != nil || string(data) != "useful-result" {
		t.Fatal("output mismatch", err)
	}
}
