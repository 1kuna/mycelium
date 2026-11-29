package myce

import (
	"bufio"
	"os/exec"
	"syscall"
	"testing"
	"time"
)

func TestPayloadDiskPressureRequeuesWithFreshDiskFence(t *testing.T) {
	q, clock := fixture(t)
	m := cpuMachine("cpu", "host", "cpu", 8, 32)
	const total = 240 << 30
	const block = 4096
	volume := diskVolumeID(hostID(&m), "volume")
	update := func(free uint64) {
		m = reportDisk(t, m, clock, volume, []string{"data"}, total, free)
		m.DiskVolumes[0].AllocationUnit = block
		m.DiskVolumes[0].PayloadFloorBytes = cacheFreeFloor(total)
	}
	update(61 << 30)
	check(t, q, m, nil)
	s := cpuSpec(1, 80)
	s.Disk = &DiskNeeds{ScratchBytes: 90 << 30}
	first := startObservation(t, q, m, s)
	if first.Memory == nil || first.Memory.RAM.ChargeGB > 32 ||
		first.StorageEnvelope == nil || first.StorageEnvelope.Basis != "exploratory" ||
		*first.StorageEnvelope.ScratchChargeBytes != block {
		t.Fatalf("first run charged the declared hints: RAM %+v, disk %+v", first.Memory, first.StorageEnvelope)
	}
	clock.Advance(time.Second)
	floor := cacheFreeFloor(total)
	r := withPayloadDiskPressure(Result{Execution: Execution{ID: first.ID, Attempt: first.Attempt}, Machine: first.Machine, Session: first.Session,
		Interrupted: true, StoragePeak: &AttemptStoragePeak{ScratchBytes: 18 << 30, AllocationUnit: block}},
		&PayloadDiskPressure{Volume: volume, FreeBytes: floor - block, TotalBytes: total, AllocationUnit: block})
	server := workerTestServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	client := Client{URL: server.URL, Token: "test"}
	if err := client.Call(t.Context(), "POST", "/api/workers/complete", &r, nil); err != nil {
		t.Fatal(err)
	}
	if queued := job(t, q, first.ID); queued.State != "queued" || queued.InfrastructureRetries != 0 || queued.Losses != 0 || queued.PayloadDiskWait == nil {
		t.Fatalf("pressure result spent a failure budget or lost evidence: %+v", queued)
	}
	if got := check(t, q, m, nil).Job; got != nil {
		t.Fatalf("pre-stop telemetry was reused: %+v", got)
	}
	clock.Advance(time.Second)
	update(floor - block)
	if got := check(t, q, m, nil).Job; got != nil {
		t.Fatalf("below-floor host admitted: %+v", got)
	}
	clock.Advance(time.Second)
	update(floor + 18<<30)
	if got := check(t, q, m, nil).Job; got != nil {
		t.Fatalf("host admitted without room beyond its stopped peak: %+v", got)
	}
	clock.Advance(time.Second)
	update(floor + 19<<30)
	if got := check(t, q, m, nil).Job; got == nil || got.ID != first.ID || got.Attempt <= first.Attempt {
		t.Fatalf("job did not resume with real room: %+v", got)
	}
}

func TestPayloadDiskGuardDeliversStopOnlyOnMeasuredPressure(t *testing.T) {
	_, clock := fixture(t)
	ctx := t.Context()
	cmd := exec.CommandContext(ctx, "sh", "-c", `trap 'exit 0' TERM; echo ready; read unused`)
	cmd.SysProcAttr = commandProcessAttributes()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	defer func() {
		if !waited {
			_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			_ = cmd.Wait()
		}
	}()
	if line, err := bufio.NewReader(stdout).ReadString('\n'); err != nil || line != "ready\n" {
		t.Fatalf("worker command not ready: %q %v", line, err)
	}
	running := &process{clock: clock, job: Job{Spec: cpuSpec(0, 0)}, cmd: cmd, saveOutcome: func(memberOutcome) error { return nil }}
	w := Worker{Clock: clock, Machine: cpuMachine("worker", "host", "cpu", 8, 32)}
	disk := DiskReading{Volume: "local", TotalBytes: 240 << 30, FreeBytes: 41 << 30, BlockBytes: 4096}
	probe := func(string) (DiskReading, error) { return disk, nil }
	if e := w.stopForPayloadDisk(running, probe, "."); e != nil || running.stopped {
		t.Fatalf("healthy filesystem stopped a command: %+v", e)
	}
	disk.FreeBytes = 39 << 30
	clock.Advance(time.Second)
	e := w.stopForPayloadDisk(running, probe, ".")
	if !e.valid() || len(running.outcome.Signals) != 1 || !running.outcome.Signals[0].Shutdown {
		t.Fatalf("no delivered pressure stop: %+v %+v", e, running.outcome)
	}
	clock.Advance(time.Second)
	err = cmd.Wait()
	waited = true
	exit := running.exitObservation.observe(cmd, clock)
	facts := running.outcome
	facts.Exit = exit
	r := classifyAttemptOutcome(Result{Success: err == nil}, attemptCause{memberOutcome: facts})
	if r = withPayloadDiskPressure(r, e); !payloadDiskInterrupted(r) {
		t.Fatalf("delivered stop was not classified as a pressure interruption: %+v", r)
	}
}
