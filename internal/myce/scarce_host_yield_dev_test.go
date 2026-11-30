package myce

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// Real `myce dev` API/runner, simulated scarce GPU inventory, no native GPU or
// fleet qualification. File-store transport moves an atomic generation between
// two separate worker roots; the main process and a native sidecar must release.
func TestScarceHostYieldDev(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	const fixtureBudget = 45 * time.Second
	d, err := startTestDev(t, DevConfig{EnvironmentCacheLimit: 1 << 30, Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"), Checkpoints: filepath.Join(root, "checkpoints"), FileStore: filepath.Join(root, "files"), Token: "local-fixture", Workers: 1, Devices: 2, HostID: "scarce", CPUBudgetCores: 2, MemoryGB: 8, Interval: defaultWorkerInterval, configureWorker: func(w *Worker) {
		w.Machine.HostMemoryBudgetGB = 4
	}}, func(q *Queue) {
		// This journey tests yield, not loss; TestControlClockDeadWorkerDetection
		// covers loss. Keep scheduler jitter within the existing outer budget.
		if err := q.SetLossTimeouts(fixtureBudget, fixtureBudget, fixtureBudget); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), fixtureBudget)
	defer cancel()
	c := d.Client()
	get := func(id string) *Job {
		t.Helper()
		var j Job
		if e := c.Call(ctx, "GET", "/api/jobs/"+id, nil, &j); e != nil {
			t.Fatal(e)
		}
		return &j
	}
	target := ExecutionTarget{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: "cpu"}
	source := `import os, json, signal, sys, time
assert 'MYCE_TOKEN' not in os.environ
p=os.environ['MYCE_CHECKPOINT_DIR']
f=os.path.join(p,'save.json')
old=json.load(open(f)) if os.path.exists(f) else None
def save(g):
    temp=f+'.tmp'
    with open(temp,'w') as out:
        json.dump({'myce_checkpoint':{'generation':g},'value':{'step':g}},out)
        out.flush();os.fsync(out.fileno())
    os.replace(temp,f)
    fd=os.open(p,os.O_RDONLY);os.fsync(fd);os.close(fd)
if old:
    assert old['myce_checkpoint']['generation']>=2
    with open('answer.json','w') as out:json.dump({'job':os.environ['MYCE_JOB_ID'],'attempt':int(os.environ['MYCE_ATTEMPT']),'restored':old['value']['step']},out)
    sys.exit(0)
save(1)
def stop(sig,frame):
    save(2)
    sys.exit(0)
signal.signal(signal.SIGTERM,stop)
with open('main.pid','w') as out:out.write(str(os.getpid()))
while True:signal.pause()
`
	s := cpuSpec(2, .25)
	s.SubmissionKey = "dev-portable-counter"
	s.Resumable = true
	s.ResumeCompatibility = &ResumeCompatibility{CheckpointFormat: "counter-v1", ResultContract: "counter-result-v1", Targets: []ResumeTarget{{Target: target, Environment: "none", ResultCheck: "counter-resume-test"}}}
	sourceFile := filepath.Join(root, "counter.py")
	if err := os.WriteFile(sourceFile, []byte(source), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyFile(sourceFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.UploadFile(ctx, sourceFile, ref); err != nil {
		t.Fatal(err)
	}
	s.Files = FileManifest{"counter.py": ref}
	s.Run.Command = []string{python, "-u", "counter.py"}
	s.Run.MemoryGB = .125
	s.Run.Sidecars = []NativeSidecar{{Name: "helper", MemoryGB: .125, Command: []string{"sh", "-c", `echo $$ > helper.pid; trap 'exit 0' TERM; while :; do sleep 1; done`}}}
	s.Outputs = map[string]string{"answer.json": "results"}
	j, err := c.Submit(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	await(t, func() bool {
		j = get(j.ID)
		if j.StartedAt == nil || len(j.FileCheckpoints) == 0 {
			return false
		}
		// Both commands must publish readiness before demand can preempt them.
		for _, name := range []string{"main.pid", "helper.pid"} {
			if _, err := os.Stat(filepath.Join(root, "workers", "fake-1", "job-files", j.ID, "1", name)); err != nil {
				return false
			}
		}
		return true
	})
	first := *j
	if first.Machine != "scarce" || first.Attempt != 1 {
		t.Fatal("initial placement", first.Machine, first.Attempt)
	}
	oldPIDs := []int{}
	for _, name := range []string{"main.pid", "helper.pid"} {
		data, e := os.ReadFile(filepath.Join(root, "workers", "fake-1", "job-files", j.ID, "1", name))
		if e != nil {
			t.Fatal(e)
		}
		pid, e := strconv.Atoi(strings.TrimSpace(string(data)))
		if e != nil {
			t.Fatal(e)
		}
		oldPIDs = append(oldPIDs, pid)
	}
	// Start the alternative only after the portable work occupies scarce CPU.
	workerCtx, stopWorker := context.WithCancel(context.Background())
	done := make(chan error, 1)
	general := cpuMachine("general", "general", "cpu", 2, 8)
	general.Devices = []MachineDevice{}
	general.CapabilityProfile.OS = runtime.GOOS
	general.CapabilityProfile.Arch = runtime.GOARCH
	w := Worker{EnvironmentLimit: 1 << 20, sharedCPUDev: true, devEnvironmentSizing: true, CPUIsolationProbe: func(context.Context) error { return nil }, Machine: general, StateDir: filepath.Join(root, "general"), Client: c, ModelConfig: d.Queue.models, Clock: d.Queue.clock, Interval: defaultWorkerInterval, HostMemorySource: func(context.Context) (float64, error) { return 8, nil }}
	go func() { done <- w.Run(workerCtx) }()
	defer func() {
		stopWorker()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(testWaitTimeout):
			t.Error("alternative worker did not stop")
		}
	}()
	await(t, func() bool {
		d.Queue.mu.Lock()
		defer d.Queue.mu.Unlock()
		m := d.Queue.s.Machines[general.ID]
		return m != nil && !m.Gone
	})
	hard := cpuSpec(1, 0)
	hard.Needs.Memory = "auto"
	hard.Needs.MinHostMemoryGB = .125
	hard.AllowedMachines = []string{"scarce"}
	hard.RequirementReasons = map[string]string{"host": "fixture input exists only on the pinned host"}
	// Keep the pin active through final checkpoint transport and resume.
	// Once the demand completes, the source is eligible for the victim again.
	releaseDemand := filepath.Join(root, "release-demand")
	hard.Run.Command = []string{"sh", "-c", `while [ ! -f "$1" ]; do sleep .05; done`, "hard-demand", releaseDemand}
	demand, err := c.Submit(ctx, hard)
	if err != nil {
		t.Fatal(err)
	}
	await(t, func() bool {
		j = get(j.ID)
		h := get(demand.ID)
		if h.StartedAt != nil {
			if h.Machine != "scarce" || h.MemoryEnvelope == nil || h.MemoryEnvelope.HostGB < hard.Needs.MinHostMemoryGB {
				t.Fatal("hard demand launched without its pinned host or resolved RAM floor", h.Machine, h.MemoryEnvelope)
			}
			for _, pid := range oldPIDs {
				if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
					t.Fatalf("demand started before exact process/sidecar release: %d %v", pid, err)
				}
			}
		}
		return j.State == "succeeded" && h.StartedAt != nil
	})
	if j.Machine != "general" || j.Attempt != 2 || j.Spec.SubmissionKey != s.SubmissionKey || j.InfrastructureRetries != 0 || j.Losses != 0 || j.PreemptionCount != 1 || len(j.OutputRefs) != 1 {
		t.Fatalf("yield identity/result/accounting: machine=%s attempt=%d key=%s retries=%d losses=%d preemptions=%d outputs=%d",
			j.Machine, j.Attempt, j.Spec.SubmissionKey, j.InfrastructureRetries, j.Losses, j.PreemptionCount, len(j.OutputRefs))
	}
	if j.ScarceHostYield == nil || j.ScarceHostYield.Generation < 2 || len(j.FileCheckpoints) < 2 {
		t.Fatal("durable generations not preserved", j.ScarceHostYield, j.FileCheckpoints)
	}
	out := filepath.Join(root, "accepted.json")
	if err := c.DownloadFile(ctx, j.OutputRefs["answer.json"], out); err != nil {
		t.Fatal(err)
	}
	var answer struct {
		Job      string `json:"job"`
		Attempt  int    `json:"attempt"`
		Restored int    `json:"restored"`
	}
	bytes, err := os.ReadFile(out)
	if err != nil || json.Unmarshal(bytes, &answer) != nil || answer.Job != j.ID || answer.Attempt != 2 || answer.Restored != 2 {
		t.Fatal("accepted artifact does not prove resume", string(bytes), err)
	}
	if h := get(demand.ID); h.State != "running" {
		t.Fatal("hard demand did not stay active through resume", h.State, h.Reason)
	}
	if err := os.WriteFile(releaseDemand, nil, 0600); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool { return get(demand.ID).State == "succeeded" })
	replay, err := c.Submit(ctx, s)
	if err != nil || replay.ID != j.ID || replay.Attempt != 2 || replay.State != "succeeded" {
		t.Fatal("same-key identity changed", replay, err)
	}
}
