package scenario

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestLaunchFullCustodyDisk(t *testing.T) {
	t.Parallel()
	if _, err := os.Stat("/dev/full"); os.IsNotExist(err) {
		t.Skip("requires /dev/full to fail the first custody write with ENOSPC")
	}
	l := newLive(t)
	l.eventually("workers registered", 10*time.Second, func() bool {
		view, err := l.node.Queue.View(l.ctx)
		return err == nil && len(view.Machines) == 2
	})
	for range 3 {
		checkFullCustodyDisk(t, l)
	}
}

func checkFullCustodyDisk(t *testing.T, l *live) {
	t.Helper()
	const machine = "fake-1"
	// Hold the only route until its first journal write will hit a full disk.
	if _, err := l.node.Queue.SetHostOff(l.ctx, contract.HostOff{Machine: machine, Off: true, Reason: "setup"}); err != nil {
		t.Fatal(err)
	}
	j := l.submit(contract.Spec{
		Name: "custody", Project: "proj", AllowedMachines: []string{machine},
		Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}},
		Run:   contract.RunSpec{Command: []string{"true"}},
	})
	tmp := filepath.Join(l.workers[machine].node.StateRoot, "custody", j.ID+"-1.json.tmp")
	if err := os.Symlink("/dev/full", tmp); err != nil {
		t.Fatal(err)
	}
	if _, err := l.node.Queue.SetHostOff(l.ctx, contract.HostOff{Machine: machine}); err != nil {
		t.Fatal(err)
	}
	l.eventually("first custody write settles", 20*time.Second, func() bool {
		j = l.job(j.ID)
		return j.State.Terminal() || j.Attempt > 1 || j.Hold != nil && j.Hold.Kind == contract.ReasonDiskHeadroom && j.Hold.Scope == machine && j.ExecutionCause != nil
	})
	if j.State != contract.StateQueued || j.Attempt != 1 || j.Starts != 0 || j.Losses != 0 || j.InfrastructureRetries != 0 ||
		j.ExecutionCause == nil || j.ExecutionCause.Operation != "start" || j.ExecutionCause.Code != contract.CauseDiskHeadroom ||
		j.Hold == nil || j.Hold.Kind != contract.ReasonDiskHeadroom || j.Hold.Owner != contract.OwnerOperator || j.Hold.By != nil ||
		j.Hold.Detail != j.ExecutionCause.Reason {
		t.Fatalf("first write: %s, attempts %d, starts %d, losses %d, cause %+v, hold %+v", j.State, j.Attempt, j.Starts, j.Losses, j.ExecutionCause, j.Hold)
	}
	// Release can already be writing a new journal at the same path. The
	// failed write must have removed the symlink before reporting refusal.
	l.eventually("custody temporary file retired", 10*time.Second, func() bool {
		info, err := os.Lstat(tmp)
		if os.IsNotExist(err) {
			return true
		}
		if err != nil || !info.Mode().IsRegular() {
			t.Fatalf("failed custody write left %s: %v, %v", tmp, info, err)
		}
		return false
	})
}
