package myce

import (
	"testing"
	"time"
)

func attemptDirective(r Reply, j *Job) *AttemptDirective {
	for i := range r.Attempts {
		if a := &r.Attempts[i]; a.ID == j.ID && a.Attempt == j.Attempt {
			return a
		}
	}
	return nil
}

// #2653: a local-files payload that ignores save-and-exit is stopped once its
// save deadline passes. Before the deadline, and for a payload that exits in
// time, the directive and outcome are main's.
func TestSaveAndExitDeadline(t *testing.T) {
	for _, mode := range []string{"ignores-save", "saves-in-time", "measured-save"} {
		t.Run(mode, func(t *testing.T) {
			q, clock := fixture(t)
			m := machine("one", "fake")
			m.Capabilities = append(m.Capabilities, localFilesProtocol, saveAndExitCapability)
			s := spec("experiment")
			s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
			submit(t, q, s)
			run := check(t, q, m, nil).Job
			if run == nil {
				t.Fatal("no assignment")
			}
			if err := q.Started(result(run, false)); err != nil {
				t.Fatal(err)
			}
			save := FileCheckpoint{Generation: 3, Files: FileManifest{generationMarker: {SHA256: "accepted", SizeBytes: 1}}}
			bound := StopGrace
			q.mu.Lock()
			live := q.s.Jobs[run.ID]
			live.FileCheckpoints = map[int]FileCheckpoint{run.Attempt: save}
			if mode == "measured-save" {
				// A measured save longer than StopGrace earns its own time plus one
				// control turn for the acknowledgement.
				c := currentAttemptCopy(live)
				c.CheckpointSaveSeconds = 300
				bound = 300*time.Second + workerEventPollWindow
			}
			q.mu.Unlock()

			demand := submit(t, q, spec("production"))
			d := attemptDirective(machineCheck(t, q, m, run), run)
			if d == nil || !d.Stop || !d.SaveAndExit || d.Kill {
				t.Fatalf("production did not ask for a cooperative save: %+v", d)
			}
			clock.Advance(bound - time.Second)
			if d = attemptDirective(machineCheck(t, q, m, run), run); d == nil || !d.SaveAndExit || d.Kill {
				t.Fatalf("save was cut short before its deadline: %+v", d)
			}
			if mode != "saves-in-time" {
				clock.Advance(time.Second)
				d = attemptDirective(machineCheck(t, q, m, run), run)
				if d == nil || !d.Stop || d.SaveAndExit || !d.Kill {
					t.Fatalf("ignored save-and-exit was not escalated at its deadline: %+v", d)
				}
				if got := job(t, q, run.ID); got.State != "stopping" || got.ReleaseConfirmed {
					t.Fatalf("escalation is a stop request, not release: %s", got.State)
				}
			}
			finishInterrupted(t, q, run)
			got := job(t, q, run.ID)
			if got.State != "queued" || got.InfrastructureRetries != 0 || got.Losses != 0 ||
				got.FileCheckpoints[run.Attempt].Generation != save.Generation {
				t.Fatalf("stopped save lost its accepted generation or was charged: state=%s retries=%d losses=%d saves=%+v",
					got.State, got.InfrastructureRetries, got.Losses, got.FileCheckpoints)
			}
			next := check(t, q, m, nil).Job
			if next == nil || next.ID != demand.ID {
				t.Fatal("waiting production did not start after the stop", next)
			}
		})
	}
}
