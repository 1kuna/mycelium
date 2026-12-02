package myce

import (
	"errors"
	"path/filepath"
	"testing"
	"time"
)

func powerCheckin(t *testing.T, q *Queue, m Machine, epoch workerPowerEpoch, reports ...AttemptReport) Reply {
	t.Helper()
	reply, err := q.CheckinKeyed(Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, period: time.Second, powerEpoch: epoch, Attempts: reports})
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

func TestWorkerSleepFencesAttemptsAndResumesAcceptedFiles(t *testing.T) {
	q, clock := fixture(t)
	if err := q.ConfigureFileStore(q.files.root, 100<<30, true); err != nil {
		t.Fatal(err)
	}
	first, _ := fileGenerationAssignment(t, q)
	if err := q.Started(result(&first, false)); err != nil {
		t.Fatal(err)
	}
	save := writeFileGeneration(t, first, 1)
	writer := localWorker(t, q, first)
	if generation, err := writer.publishFileCheckpoint(first, t.TempDir()); err != nil || generation != save.Generation {
		t.Fatalf("checkpoint acceptance: generation=%d err=%v", generation, err)
	}
	m := machine(first.Machine, "fake")
	m.Capabilities = append(m.Capabilities, localFilesProtocol)
	clock.Advance(time.Second) // Far inside the configured loss allowance.
	notification := workerSleepNotice{Machine: m.ID, Session: m.Session, Epoch: workerPowerEpoch{1, 1}}
	if err := q.workerSleeping(t.Context(), notification); err != nil {
		t.Fatal(err)
	}
	if err := q.workerSleeping(t.Context(), notification); err != nil {
		t.Fatal("duplicate notice must be safe", err)
	}
	got := job(t, q, first.ID)
	if got.State != "queued" || got.Machine != "" || got.Copies[0].Recoverable || got.Copies[0].ReleaseConfirmed || got.Copies[0].MoveReason != moveSleep ||
		got.Losses != 0 || len(got.AttemptHistory) != 1 || got.AttemptHistory[0].Reason != workerSleepingReason {
		t.Fatalf("sleep must immediately requeue the exact attempt and retain old cleanup custody: %+v", got)
	}
	if rate := q.s.HostInterruptions[hostID(&m)]; rate != (hostInterruptions{Seconds: 1, Count: 1}) {
		t.Fatalf("duplicate notice changed measured exposure: %+v", rate)
	}

	report := AttemptReport{Execution: result(&first, false).Execution, Session: first.Session, Started: true}
	late := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol, period: time.Second, powerEpoch: workerPowerEpoch{1, 0}, Attempts: []AttemptReport{report}}
	if _, err := q.CheckinKeyed(late); !errors.Is(err, ErrStale) {
		t.Fatalf("pre-sleep check-in accepted: %v", err)
	}
	second := machine("file-reader", "fake")
	second.Capabilities = append(second.Capabilities, localFilesProtocol)
	next := check(t, q, second, nil).Job
	if next == nil || next.ID != first.ID || next.Attempt != first.Attempt+1 || next.ResumeFiles == nil || next.ResumeFiles.Generation != save.Generation {
		t.Fatalf("alternate worker did not inherit the accepted save: %+v", next)
	}
	next.Checkpoint = filepath.Join(t.TempDir(), "resume")
	reader := localWorker(t, q, *next)
	restored, err := reader.prepareFileCheckpoint(t.Context(), *next, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for name, ref := range save.Files {
		if err := verifyFile(t.Context(), filepath.Join(restored, name), ref); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := writer.publishFileCheckpoint(first, t.TempDir()); !stale(err) {
		t.Fatalf("old checkpoint replay escaped the attempt fence: %v", err)
	}
	wake := powerCheckin(t, q, m, workerPowerEpoch{1, 2}, report)
	if len(wake.Attempts) != 1 || !wake.Attempts[0].Stop || !wake.Attempts[0].Kill || wake.Attempts[0].Execution != report.Execution || wake.Attempts[0].MoveReason != moveSleep {
		t.Fatalf("wake must kill the old attempt: %+v", wake.Attempts)
	}
	if _, err := q.CheckinKeyed(late); !errors.Is(err, ErrStale) {
		t.Fatalf("pre-sleep check-in accepted after wake: %v", err)
	}
	if err := q.workerSleeping(t.Context(), notification); !errors.Is(err, ErrStale) {
		t.Fatalf("old sleep notice accepted after wake: %v", err)
	}
	if err := q.Complete(result(&first, true)); !errors.Is(err, ErrStale) {
		t.Fatalf("stale completion escaped the attempt fence: %v", err)
	}
	if got := job(t, q, first.ID); got.Machine != second.ID || got.Attempt != next.Attempt || got.State != "running" {
		t.Fatalf("stale report touched the resumed attempt: %+v", got)
	}
}

func TestInterruptionAwarePlacement(t *testing.T) {
	for _, tc := range []struct {
		name      string
		measured  bool
		resumable bool
		stable    bool
	}{
		{name: "unmeasured"},
		{name: "long non-resumable", measured: true, stable: true},
		{name: "resumable", measured: true, resumable: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock := fixture(t)
			frequent, stable := valueMachine("a-frequent", "cpu", 16), valueMachine("z-stable", "cpu", 16)
			check(t, q, frequent, nil)
			check(t, q, stable, nil)
			if tc.measured {
				train := func(m Machine) *Job {
					t.Helper()
					s := cpuSpec(1, 1)
					s.AllowedMachines = []string{m.ID}
					submit(t, q, s)
					run := check(t, q, m, nil).Job
					if run == nil {
						t.Fatal("measurement fixture was not placed", m.ID)
					}
					if err := q.Started(result(run, false)); err != nil {
						t.Fatal(err)
					}
					clock.Advance(time.Second)
					return run
				}
				finish(t, q, train(stable), true)
				run := train(frequent)
				if err := q.workerSleeping(t.Context(), workerSleepNotice{frequent.ID, frequent.Session, workerPowerEpoch{1, 1}}); err != nil {
					t.Fatal(err)
				}
				if err := q.Cancel(run.ID); err != nil {
					t.Fatal(err)
				}
				release := result(run, false)
				release.ReleaseOnly = true
				if err := q.Complete(release); err != nil {
					t.Fatal(err)
				}
				powerCheckin(t, q, frequent, workerPowerEpoch{1, 2})
				if got := q.s.HostInterruptions[stable.HostID]; got != (hostInterruptions{Seconds: 1}) {
					t.Fatalf("stable exposure: %+v", got)
				}
			}
			check(t, q, stable, nil)
			s := cpuSpec(1, 1)
			s.Run.Command = []string{"echo", "separate workload"}
			s.ExpectedMinutes, s.Resumable = 60, tc.resumable
			wanted := submit(t, q, s)
			offers := powerCheckin(t, q, frequent, q.s.WorkerPowerEpochs[frequent.ID]).Attempts
			if tc.stable {
				if len(offers) != 0 {
					t.Fatalf("frequently interrupted host claimed long non-resumable work: %+v", offers)
				}
				if got := check(t, q, stable, nil).Job; got == nil || got.ID != wanted.ID {
					t.Fatalf("stable host did not get the job: %+v", got)
				}
			} else if len(offers) != 1 || offers[0].Job == nil || offers[0].ID != wanted.ID {
				t.Fatalf("legacy placement changed: %+v", offers)
			}
		})
	}
}
