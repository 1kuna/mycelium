package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestDeviceFaultRecoveredCustodianUsesPayloadCustody(t *testing.T) {
	now := time.Unix(100, 0)
	faultAt := now.Add(-2 * time.Second)
	job := Job{ID: ID(), Attempt: 1, Machine: "worker", Session: "session", AllocatedDevices: []string{"0"}}
	id := ID()
	state := workerState{Job: &job, Session: job.Session, Identity: ID(), Custodian: id}
	spool := filepath.Join(t.TempDir(), "spool")
	dir := custodianDir(spool)
	for _, path := range []string{spool, dir} {
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := custodianSnapshot{Protocol: custodianProtocol, ID: id, Started: true, State: state}
	if err := saveWorkerJSON(dir, custodianName(id, "snapshot"), snapshot); err != nil {
		t.Fatal(err)
	}
	outcome := memberOutcome{Exit: &memberExit{ObservedAt: now.Add(-time.Second)}}
	if err := saveWorkerJSON(spool, state.Identity+".outcome.json", outcome); err != nil {
		t.Fatal(err)
	}
	store := &workerStore{dir: spool, state: state}
	mark := recoveredCustodianTeardown(store, now)
	if len(mark.times) != 1 || len(faultOwners([]teardownMark{mark}, "0", faultAt, nil)) != 0 {
		t.Fatal("recovered authorization and teardown alone cannot prove device use")
	}
	spans := []deviceUseSpan{{Start: now.Add(-3 * time.Second), End: outcome.Exit.ObservedAt}}
	if err := saveWorkerJSON(dir, custodianName(id, "device-use"), spans); err != nil {
		t.Fatal(err)
	}
	mark = recoveredCustodianTeardown(store, now)
	owners := faultOwners([]teardownMark{mark}, "0", faultAt, nil)
	if len(owners) != 1 || owners[0].ID != job.ID || owners[0].Attempt != job.Attempt {
		t.Fatalf("recovered fault owner = %+v", owners)
	}
}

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

func TestCustodianReportsCompletedCheckpointPreparationFailure(t *testing.T) {
	j := Job{ID: ID(), Attempt: 2, Machine: "worker", Session: "session"}
	s := &workerStore{}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// A timed-out observation may still have a live writer and must retry.
	pending := s.checkpointPreparationError(errCheckpointIOPending, true)
	if r := custodianStartFailure(s, j, pending, cancel); r != nil || ctx.Err() != nil {
		t.Fatalf("pending checkpoint was finalized: %+v, %v", r, ctx.Err())
	}
	writer := &checkpointIOResult[string]{done: make(chan struct{})}
	s.nasPrepare.pending = writer
	failure := s.checkpointPreparationError(os.ErrPermission, true)
	if !errors.Is(failure, os.ErrPermission) {
		t.Fatalf("checkpoint failure lost its cause: %v", failure)
	}
	failure = &executionEvidenceError{failure, unstartedExecution(j.Attempt)}
	result := make(chan *Result, 1)
	go func() { result <- custodianStartFailure(s, j, failure, cancel) }()
	<-ctx.Done()
	select {
	case r := <-result:
		t.Fatalf("result escaped live checkpoint writer: %+v", r)
	default:
	}
	close(writer.done)
	r := <-result
	if !attemptRecordFor(&j, j.Machine).ownsResult(r) || r.ReleasePending || r.Interrupted ||
		r.ExecutionCause == nil || r.ExecutionCause.Operation != "checkpoint" ||
		r.ExecutionEvidence == nil || r.ExecutionEvidence.Main != executionNotStarted {
		t.Fatalf("completed checkpoint failure did not report exact releasable result: %+v", r)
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
