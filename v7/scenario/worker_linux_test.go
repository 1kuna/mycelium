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
	// A full disk is the machine's shortage, not the job's: it spends no
	// loss, and the worker is offered the job again after its next report.
	l.eventually("the refused launch retries", 20*time.Second, func() bool {
		j = l.job(j.ID)
		return j.State.Terminal() || j.Attempt > 1
	})
	if j.State == contract.StateFailed || j.State == contract.StateCancelled || j.Attempt < 2 || j.Losses != 0 || j.InfrastructureRetries != 0 {
		t.Fatalf("first write: %s %s, attempts %d, losses %d, cause %+v", j.State, j.DiagnosticCode, j.Attempt, j.Losses, j.ExecutionCause)
	}
	if _, err := os.Lstat(tmp); !os.IsNotExist(err) {
		t.Fatalf("failed custody write left %s: %v", tmp, err)
	}
}
