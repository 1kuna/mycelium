package core

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestPlainMaintenanceOwnersSurviveLostReplyAndRestart(t *testing.T) {
	t.Parallel()
	for _, device := range []string{"", "gpu0"} {
		t.Run(device, func(t *testing.T) {
			e := newEnv(t)
			e.checkin("worker", "session")
			change := func(r contract.HostOff) contract.HostState {
				t.Helper()
				r.Machine = "worker"
				st, err := e.q.SetHostOff(e.ctx, r)
				if err != nil {
					t.Fatal(err)
				}
				return st
			}
			// Import a pre-upgrade reason exactly as the old queue stored it.
			if err := func() error {
				e.q.mu.Lock()
				defer e.q.mu.Unlock()
				return e.q.tx(func(w *txn) error {
					m := w.machine("worker")
					if device == "" {
						m.Off = "pre-upgrade"
					} else {
						m.DevicesOff = map[string]string{device: "pre-upgrade"}
					}
					return nil
				})
			}(); err != nil {
				t.Fatal(err)
			}
			first := contract.HostOff{Device: device, Off: true, Owner: "agent-a", Reason: "prepare update"}
			original := change(first).Maintenance // discard the reply before retrying
			e.reopen()
			if got := change(first).Maintenance; !reflect.DeepEqual(got, original) || len(got) != 2 {
				t.Fatalf("retry changed the hold: %+v (was %+v)", got, original)
			}
			second := contract.HostOff{Device: device, Off: true, Owner: "agent-b", Reason: "measure hardware"}
			st := change(second)
			if got := st.Maintenance; len(got) != 3 || got[1] != original[1] || got[2].Owner != second.Owner || got[2].Reason != second.Reason ||
				!got[2].Since.Equal(e.clock.Now()) {
				t.Fatalf("second operator changed existing holds or lost its creation time: %+v", got)
			}
			if device == "" && st.Off != "3 maintenance holds" || device != "" && st.DevicesOff[device] != "3 maintenance holds" {
				t.Fatalf("summary hid concurrent holds: %+v", st)
			}
			// Previous-release on requests can still release their own hold.
			change(contract.HostOff{Device: device})
			if got := change(contract.HostOff{Device: device}).Maintenance; len(got) != 2 || got[0].Owner != first.Owner {
				t.Fatalf("old release cleared an owned hold: %+v", got)
			}
			change(contract.HostOff{Owner: first.Owner, Device: device})
			e.reopen()
			st = change(contract.HostOff{Owner: first.Owner, Device: device})
			if len(st.Maintenance) != 1 || st.Maintenance[0].Owner != second.Owner ||
				device == "" && st.Off != second.Reason || device != "" && st.DevicesOff[device] != second.Reason {
				t.Fatalf("second hold no longer blocks work: %+v", st)
			}
			lift := contract.HostOff{Action: "lift", Owner: "operator", Lift: st.Maintenance[0].ID}
			st = change(lift)
			if st.LiftedMaintenance == nil || st.LiftedMaintenance.ID != lift.Lift || st.LiftedMaintenance.Reason != second.Reason ||
				len(st.Maintenance) != 0 || st.Off != "" || len(st.DevicesOff) != 0 {
				t.Fatalf("explicit lift did not acknowledge and clear the hold: %+v", st)
			}
		})
	}
}

func TestExtendFanOutPauseSurvivesLostReplyAndRestart(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	parent := e.submit(fanOutSpec())
	pieces := parent.FanOut.Children
	pause := func(id string, request contract.PauseJobRequest) contract.Job {
		t.Helper()
		j, err := e.q.Pause(e.ctx, id, request)
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	first, later := t0.Add(time.Hour), t0.Add(2*time.Hour)
	pause(pieces[0], contract.PauseJobRequest{Reason: "piece check", Until: &first})
	direct := pause(pieces[1], contract.PauseJobRequest{Reason: "another piece check"})
	initialRevision := e.job(parent.ID).PauseRevision
	initial := contract.PauseJobRequest{Reason: "maintenance", Until: &first, IfRevision: &initialRevision}
	prior := pause(parent.ID, initial)
	e.clock.Advance(30 * time.Minute)
	extension := contract.PauseJobRequest{Reason: "maintenance extended", Until: &later, IfRevision: &prior.PauseRevision}
	saved := pause(parent.ID, extension) // discard the reply before retrying
	e.reopen()
	if j := pause(parent.ID, extension); j.PauseRevision != saved.PauseRevision || j.PauseRevision == prior.PauseRevision {
		t.Fatalf("pause revision after retry = %d, first pause %d, extension %d", j.PauseRevision, prior.PauseRevision, saved.PauseRevision)
	}
	if _, err := e.q.Pause(e.ctx, parent.ID, initial); code(err) != "job_pause_revision_conflict" {
		t.Fatalf("late retry replaced the newer pause: %v", err)
	}
	j, err := e.q.Resume(e.ctx, pieces[1], contract.ResumeJobRequest{IfRevision: direct.PauseRevision})
	if err != nil || j.State != contract.StatePaused || j.Pause.Parent != parent.ID || j.Hold == nil ||
		j.Hold.Detail != extension.Reason || j.Hold.ResumeJob != parent.ID || !strings.Contains(j.Hold.Next, parent.ID) {
		t.Fatalf("manually resumed piece: %+v, %v", j, err)
	}
	e.clock.Advance(30 * time.Minute)
	e.tick()
	for _, id := range append([]string{parent.ID}, pieces...) {
		if j := e.job(id); j.State != contract.StatePaused || j.Pause.Reason != extension.Reason || !j.Pause.Until.Equal(later) {
			t.Fatalf("%s escaped the extended pause: %+v", id, j)
		}
	}
	if d := find(e.checkin("worker", "session"), contract.ActStart); d != nil {
		t.Fatalf("piece %s started during the pause", d.Ref.Job)
	}
	if p := e.q.jobs[parent.ID].PausedAt; p == nil || !p.Equal(t0) {
		t.Fatalf("extension moved the start of the pause to %v", p)
	}
	e.clock.Advance(time.Hour)
	e.start("worker", "session")
}

func TestExtendParentUpdatesInheritedPause(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	parent := e.submit(fanOutSpec())
	inherited, direct := parent.FanOut.Children[0], parent.FanOut.Children[1]
	mustPause := func(id, reason string) {
		t.Helper()
		if _, err := e.q.Pause(e.ctx, id, contract.PauseJobRequest{Reason: reason}); err != nil {
			t.Fatal(err)
		}
	}
	mustPause(direct, "piece check")
	mustPause(parent.ID, "maintenance")
	mustPause(parent.ID, "extended maintenance")
	if j := e.job(inherited); j.Pause.Parent != parent.ID || j.Pause.Reason != "extended maintenance" {
		t.Fatalf("inherited pause was not updated: %+v", j.Pause)
	}
	if j := e.job(direct); j.Pause.Parent != "" || j.Pause.Reason != "piece check" {
		t.Fatalf("independent pause was changed: %+v", j.Pause)
	}
	j := e.job(parent.ID)
	if _, err := e.q.Resume(e.ctx, j.ID, contract.ResumeJobRequest{IfRevision: j.PauseRevision}); err != nil {
		t.Fatal(err)
	}
	if e.job(inherited).State != contract.StateQueued || e.job(direct).State != contract.StatePaused {
		t.Fatal("parent resume should release just the inherited pause")
	}
}
