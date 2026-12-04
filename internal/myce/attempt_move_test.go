package myce

import (
	"errors"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"
)

func recordSaveTimeForTest(t testing.TB, q *Queue, j *Job, seconds float64) {
	t.Helper()
	if err := q.update(func() error {
		currentAttemptCopy(q.touchJob(j.ID)).CheckpointSaveSeconds = seconds
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestAttemptMoveReleaseAndRetry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		reason MoveReason
		grace  time.Duration
		state  string
		losses int
	}{
		{"production preemption", movePreemption, 4 * time.Second, "queued", 0},
		{"memory pressure", movePoolPressure, 4 * time.Second, "queued", 0},
		{"shared host yield", moveSharedPressure, 4 * time.Second, "queued", 0},
		{"leave", moveLeave, 4 * time.Second, "queued", 0},
		{"drain", moveMaintenance, 4 * time.Second, "queued", 0},
		{"critical upgrade", moveUpgradeDrain, 4 * time.Second, "queued", 0},
		{"device fault", moveDeviceFault, 4 * time.Second, "queued", 1},
		{"operator cancel", moveOperatorCancel, StopGrace, "cancelled", 0},
		{"startup device OOM", moveStartupOOM, 0, "queued", 0},
		{"worker loss", moveWorkerLoss, 0, "queued", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			m, _ := maintenanceMachines()
			if err := q.SetLossTimeouts(time.Hour, time.Hour, time.Hour); err != nil {
				t.Fatal(err)
			}
			j := maintenanceAssign(t, q, m, "production")
			if err := q.Started(result(j, false)); err != nil {
				t.Fatal(err)
			}
			recordSaveTimeForTest(t, q, j, 4)
			requestedAt := clock.Now()
			r := result(j, false)
			r.Interrupted = true
			switch tc.reason {
			case moveStartupOOM:
				r.ExecutionCause = &RuntimeCause{Operation: "command", Class: startupDeviceOOM, Predicate: cudaStartupOOM}
			case moveWorkerLoss:
				clock.Advance(time.Hour + time.Second)
				check(t, q, observer(), nil)
			default:
				if err := q.update(func() error {
					j := q.touchJob(j.ID)
					switch tc.reason {
					case moveOperatorCancel:
						q.cancelJob(j)
					case moveDeviceFault:
						m.Devices = []MachineDevice{{ID: "fixture-device", Identity: "fixture-card", Platform: "cuda",
							Reason: "device_fault_nvidia_xid"}}
						j.AllocatedDevices = []string{"fixture-device"}
						q.quarantineDeviceAttempts(&m)
					default:
						q.requestMove(j, moveRequest{reason: tc.reason, detail: tc.name})
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				got := storedTestJob(t, q, j.ID)
				if got.State != "stopping" || got.StopAt == nil || !got.StopAt.Equal(requestedAt.Add(tc.grace)) ||
					attemptMove(&got) != tc.reason {
					t.Fatalf("incorrect stop intent: state=%s grace=%v move=%s", got.State, got.StopAt, attemptMove(&got))
				}
				clock.Advance(tc.grace)
				if tc.reason != moveOperatorCancel {
					if err := q.Tick(); err != nil {
						t.Fatal(err)
					}
					r.ReleasePending = true
					if err := q.Complete(r); err != nil {
						t.Fatal(err)
					}
					stale := r
					stale.ReleasePending, stale.ReleaseOnly = false, true
					stale.Session = "other-session"
					if err := q.Complete(stale); err != nil && !errors.Is(err, ErrStale) {
						t.Fatal(err)
					}
					live := storedTestJob(t, q, j.ID)
					if live.State != "stopping" || live.ReleaseConfirmed || live.Losses != 0 {
						t.Fatalf("advanced without release: state=%s released=%t losses=%d", live.State, live.ReleaseConfirmed, live.Losses)
					}
					r.ReleasePending, r.ReleaseOnly = false, true
				}
			}
			if tc.reason != moveWorkerLoss {
				if err := q.Complete(r); err != nil {
					t.Fatal(err)
				}
			}
			got := storedTestJob(t, q, j.ID)
			if got.State != tc.state || got.Losses != tc.losses || got.InfrastructureRetries != tc.losses {
				t.Fatalf("state=%s, losses=%d, retries=%d", got.State, got.Losses, got.InfrastructureRetries)
			}
			if tc.reason == moveDeviceFault && (len(got.AttemptHistory) != 1 || got.AttemptHistory[0].DeviceFault == nil) {
				t.Fatal("device fault evidence did not survive requeue")
			}
		})
	}
}

func TestAttemptMoveXPUDoesNotEscalate(t *testing.T) {
	clock := &fakeClock{now: time.Unix(100, 0)}
	cmd := exec.Command("/bin/sleep", "30")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	})
	birth, err := processBirth(cmd.Process.Pid)
	if err != nil {
		t.Fatal(err)
	}
	p := &process{xpu: true, cmd: cmd, birth: birth, job: Job{ID: "execution"}}
	for _, reason := range []MoveReason{movePreemption, moveDeviceFault, movePoolPressure, moveLeave, moveOperatorCancel} {
		p.applyMove(clock.Now(), workerMove{reason: reason, kill: true, userCancel: reason == moveOperatorCancel})
		clock.Advance(StopGrace)
		p.enforceGrace(clock.Now())
		if p.killed || p.stopped || p.stopAt != nil || !p.stopRequested.IsZero() {
			t.Fatalf("%s signaled an XPU payload with no checkpoint contract", reason)
		}
	}
	custody := workerState{XPU: true, Groups: map[int]map[int]string{cmd.Process.Pid: {cmd.Process.Pid: birth}}}
	if err := cleanupAttemptGroups(custody, clock); !errors.Is(err, errWorkerReleasePending) {
		t.Fatalf("recovery must retain live XPU custody: %v", err)
	}
}

func TestAttemptMoveReleaseBeforeFinalCheckpoint(t *testing.T) {
	clock := &fakeClock{now: time.Unix(100, 0)}
	q, err := Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), clock,
		WithCheckpointAvailability(func() bool { return true }), WithFileStore(t.TempDir(), 128<<20, true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	j, _ := fileGenerationAssignment(t, q)
	if err = q.Started(result(&j, false)); err != nil {
		t.Fatal(err)
	}
	if err = q.Leave(j.Machine, false); err != nil {
		t.Fatal(err)
	}
	r := result(&j, false)
	r.ReleaseOnly, r.Interrupted = true, true
	if err = q.Complete(r); err != nil {
		t.Fatal(err)
	}
	m := machine(j.Machine, "fake")
	m.Session = j.Session
	m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
	check(t, q, m, nil) // Omitting a released attempt cannot finish its final save.
	if got := storedTestJob(t, q, j.ID); got.State != "stopping" || !got.ReleaseConfirmed {
		t.Fatalf("cleanup acknowledgement advanced checkpoint custody: state=%s released=%t", got.State, got.ReleaseConfirmed)
	}
	r.ReleaseOnly = false
	if err = q.Complete(r); err != nil {
		t.Fatal(err)
	}
	if got := storedTestJob(t, q, j.ID); got.State != "queued" || got.Losses != 0 {
		t.Fatalf("final result did not finish the planned move: state=%s losses=%d", got.State, got.Losses)
	}
}
