package myce

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
)

func TestCustodianRejectsUnprovedIdentity(t *testing.T) {
	j := Job{ID: ID(), Attempt: 2, Machine: "worker", Session: "session"}
	id, dir := ID(), t.TempDir()
	birth, err := processBirth(os.Getpid())
	if err != nil {
		t.Fatal(err)
	}
	base := custodianSnapshot{Protocol: custodianProtocol, ID: id, PID: os.Getpid(), Birth: birth, State: workerState{Job: &j, Session: j.Session}}
	for _, kind := range []string{"reused-pid", "wrong-attempt", "wrong-session", "wrong-manager", "wrong-result"} {
		t.Run(kind, func(t *testing.T) {
			v := base
			jcopy := j
			v.State.Job = &jcopy
			switch kind {
			case "reused-pid":
				v.Birth = "another-process-birth"
			case "wrong-attempt":
				jcopy.Attempt++
			case "wrong-session":
				v.State.Session = "other"
			case "wrong-result":
				v.Finished = true
				v.State.Result = &Result{Machine: j.Machine, Session: j.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt + 1}}
			}
			if err := saveWorkerJSON(dir, custodianName(id, "snapshot"), v); err != nil {
				t.Fatal(err)
			}
			g := &attemptCustodian{dir: dir, id: id}
			if err := g.read(j); err == nil || g.observed {
				t.Fatal("unproved custody adopted", kind)
			}
		})
	}
	// A finished exact result needs no live PID, so restart replay remains valid.
	base.Finished = true
	base.State.Result = &Result{Machine: j.Machine, Session: j.Session, Execution: Execution{ID: j.ID, Attempt: j.Attempt}}
	if err := saveWorkerJSON(dir, custodianName(id, "snapshot"), base); err != nil {
		t.Fatal(err)
	}
	g := &attemptCustodian{dir: dir, id: id}
	if err := g.read(j); err != nil {
		t.Fatal(err)
	}
}

func TestCustodianFinalGateRequiresExactRequest(t *testing.T) {
	dir := t.TempDir()
	g := &attemptCustodian{dir: dir, id: ID()}
	j := Job{ID: ID(), Attempt: 2, Machine: "worker", Session: "session"}
	launch := HostLaunch{Machine: j.Machine, Session: j.Session, Kind: "batch", Key: j.ID, Attempt: "2"}
	calls := 0
	w := Worker{batchAdmission: func(context.Context, HostLaunch) error { calls++; return errors.New("aggregate host memory capacity") }}
	// A stale receipt cannot authorize a later final gate; the aggregate ledger
	// evaluates the new nonce and returns the existing refusal to the custodian.
	old := custodianGateReceipt{Nonce: "old"}
	if err := saveWorkerJSON(dir, custodianName(g.id, "gate-receipt"), old); err != nil {
		t.Fatal(err)
	}
	request := custodianGate{Nonce: "new", Launch: launch}
	request.Launch.Session = "other"
	if err := saveWorkerJSON(dir, custodianName(g.id, "gate"), request); err != nil {
		t.Fatal(err)
	}
	w.serveCustodianGate(context.Background(), g, j)
	if calls != 0 {
		t.Fatal("wrong execution reached admission")
	}
	request.Launch = launch
	if err := saveWorkerJSON(dir, custodianName(g.id, "gate"), request); err != nil {
		t.Fatal(err)
	}
	w.serveCustodianGate(context.Background(), g, j)
	w.serveCustodianGate(context.Background(), g, j)
	var receipt custodianGateReceipt
	if err := readCustodianJSON(dir, custodianName(g.id, "gate-receipt"), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.Nonce != "new" || receipt.Error != "aggregate host memory capacity" || calls != 1 {
		t.Fatal("gate bypassed aggregate admission or replayed", receipt, calls)
	}
}

func TestCustodianWorkerReplacementDoesNotStopUnadoptedAttempt(t *testing.T) {
	migration := migrationFixture(t)
	for range 2 {
		if _, err := StageWorkerUnitMigration(t.Context(), migration.c, migration.command); err != nil {
			t.Fatal(err)
		}
	}
	dir, id := t.TempDir(), ID()
	if err := os.Mkdir(custodianDir(dir), 0700); err != nil {
		t.Fatal(err)
	}
	j := Job{ID: ID(), Attempt: 1, Machine: "worker", Session: "session"}
	s := &workerStore{dir: dir, state: workerState{Job: &j, Session: j.Session, Custodian: id}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, _ = (Worker{}).startCustodian(ctx, s, j)
	if _, err := os.Stat(filepath.Join(custodianDir(dir), custodianName(id, "control"))); !os.IsNotExist(err) {
		t.Fatal("worker context cancellation stopped detached work", err)
	}
}

func TestXPUStopDrainsWhenNoCooperativeSaveIsAvailable(t *testing.T) {
	// Exercise the worker's signal path with an owned CPU fixture process.
	cmd := exec.Command("sleep", "60")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	_, clock := fixture(t)
	p := &process{job: Job{ID: "attempt", Spec: spec("experiment")}, cmd: cmd, xpu: true, clock: clock}
	p.applyStop(clock.Now(), StopGrace, false, false, false, moveLeave)
	clock.Advance(StopGrace)
	p.enforceGrace(clock.Now())
	p.applyStop(clock.Now(), 0, true, true, false, moveCancel)
	if p.stopped || p.killed || p.stopAt != nil || len(p.outcome.Signals) != 0 {
		t.Fatal("XPU stop signalled a payload without a cooperative save contract")
	}
	if err := cmd.Process.Signal(syscall.Signal(0)); err != nil {
		t.Fatal("XPU payload lost custody", err)
	}
}
