package core

import (
	"errors"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// TestAttemptCustody runs the queue protocol across loss, recovery and
// replacement boundaries using the same clock for every transition.
func TestAttemptCustody(t *testing.T) {
	t.Parallel()
	t.Run("deploy gap", func(t *testing.T) {
		for _, phase := range []contract.AttemptPhase{"unsent", "offered", contract.PhasePreparing, contract.PhaseStaging, contract.PhaseRunning} {
			for _, restart := range []string{"queue first", "worker first"} {
				t.Run(string(phase)+"/"+restart, func(t *testing.T) {
					e := newEnv(t)
					j := e.submit(spec("deploy"))
					e.checkin("m1", "s1")
					e.tick()
					ref := contract.AttemptRef{Job: j.ID, Attempt: 1}
					var reports []contract.AttemptReport
					if phase != "unsent" && find(e.checkin("m1", "s1"), contract.ActStart) == nil {
						t.Fatal("initial grant was not offered")
					}
					switch phase {
					case contract.PhaseRunning:
						reports = append(reports, running(ref))
					case contract.PhasePreparing, contract.PhaseStaging:
						reports = append(reports, contract.AttemptReport{Ref: ref, Phase: phase})
					}
					if len(reports) != 0 {
						e.checkin("m1", "s1", reports...)
					}
					session := "s1"
					if restart == "worker first" {
						custodyCheckin(e, "m1", "s2", "s1", reports...)
						session = "s2"
					}
					e.reopen()
					e.clock.Advance(machineLossGrace) // listener setup can spend the old restart window
					e.q.StartServing()
					e.tick()
					if restart == "queue first" && phase != "unsent" {
						e.checkin("m1", "s1", reports...)
					}
					e.clock.Advance(50 * time.Second)
					e.checkin("m2", "t1")
					e.tick()
					if d := find(e.checkin("m2", "t1"), contract.ActStart); d != nil {
						t.Fatalf("deploy produced a replacement: %+v", d.Ref)
					}
					current := session + "-next"
					reply := custodyCheckin(e, "m1", current, session, reports...)
					if got := e.job(j.ID); got.Attempt != ref.Attempt || got.State != contract.StateRunning || got.Losses != 0 || got.Session != current || len(reply.Stale) != 0 {
						t.Fatalf("deploy changed custody: state %s attempt %d session %s losses %d, stale %v", got.State, got.Attempt, got.Session, got.Losses, reply.Stale)
					}
					if len(reports) == 0 {
						if d := find(reply, contract.ActStart); d == nil || d.Ref != ref {
							t.Fatalf("start did not replay the durable grant: %+v", d)
						}
					}
					if phase != contract.PhaseRunning && e.job(j.ID).Starts != 0 {
						t.Fatal("pre-start grant counted a command start")
					}
				})
			}
		}
	})

	t.Run("return order", func(t *testing.T) {
		for _, replacement := range []string{"none", "allocated", "offered", "offered then requeued"} {
			for _, proof := range []contract.AttemptPhase{contract.PhaseRecovering, contract.PhaseRunning, contract.PhaseExited} {
				t.Run(replacement+"/"+string(proof), func(t *testing.T) {
					e := newEnv(t)
					s := spec("restore")
					s.Class, s.Resumable, s.CheckpointPolicy = "production", true, "local_files"
					j := e.submit(s)
					original := e.start("m1", "s1")
					e.blobs.add(ref(1), ref(2))
					save := contract.CheckpointPublication{Ref: original, Machine: "m1", Session: "s1",
						Checkpoint: contract.FileCheckpoint{Generation: 3, Files: contract.FileManifest{"w": ref(1)}}, Marker: ref(2)}
					if ack, err := e.q.PublishCheckpoint(e.ctx, save); err != nil || !ack.Accepted {
						t.Fatalf("checkpoint: %+v %v", ack, err)
					}
					save.Checkpoint.Generation--
					if ack, err := e.q.PublishCheckpoint(e.ctx, save); err != nil || ack.Accepted || ack.Generation != 3 {
						t.Fatalf("older checkpoint: %+v %v", ack, err)
					}
					e.clock.Advance(machineLossGrace - time.Second)
					if replacement != "none" {
						e.checkin("m2", "t1")
					}
					e.tick()
					if a := e.job(j.ID); a.Attempt != 1 || a.State != contract.StateRunning {
						t.Fatalf("lost before deadline: attempt %d state %s", a.Attempt, a.State)
					}
					e.clock.Advance(time.Second)
					e.tick()
					save.Checkpoint.Generation = 4
					if _, err := e.q.PublishCheckpoint(e.ctx, save); code(err) != contract.CodeCustodyPending {
						t.Errorf("provisional expiry discarded a final checkpoint: %v", err)
					}
					if err := e.complete("m1", "s1", original, true, "", nil); code(err) != contract.CodeCustodyPending {
						t.Fatalf("expired attempt accepted or discarded its pending result: %v", err)
					}
					var offered *contract.Directive
					if replacement == "offered" || replacement == "offered then requeued" {
						offered = find(e.checkin("m2", "t1"), contract.ActStart)
						if offered == nil || offered.Ref.Attempt != 2 || offered.Launch.Resume == nil || offered.Launch.Resume.Generation != 3 {
							t.Fatalf("replacement missing accepted checkpoint: %+v", offered)
						}
					}
					if replacement == "offered then requeued" {
						e.checkin("m2", "t1", contract.AttemptReport{Ref: offered.Ref, Phase: contract.PhaseRefused})
						e.tick()
						if got := e.job(j.ID); got.Attempt != 3 {
							t.Fatalf("expected a later unsent grant, got %d", got.Attempt)
						}
					}
					e.reopen() // both a provisional loss and a final fence survive restart
					r := contract.AttemptReport{Ref: original, Phase: proof, LiveTree: proof == contract.PhaseRunning}
					r.StartedAt = &t0
					reply := custodyCheckin(e, "m1", "s2", "s1", r)
					save.Session = "s2"
					if offered != nil {
						want := 2
						if replacement == "offered then requeued" {
							want = 3
						}
						if got := e.job(j.ID); got.Attempt != want || got.Losses != 1 || got.InfrastructureRetries != 1 {
							t.Fatalf("a later grant lost its fence: attempt %d, losses %d, retries %d", got.Attempt, got.Losses, got.InfrastructureRetries)
						}
						if err := e.complete("m1", "s2", original, true, "", nil); !errors.Is(err, contract.ErrStale) {
							t.Fatalf("replacement has been offered, original result: %v", err)
						}
						if _, err := e.q.PublishCheckpoint(e.ctx, save); !errors.Is(err, contract.ErrStale) {
							t.Fatalf("replacement has been offered, original checkpoint: %v", err)
						}
						if proof == contract.PhaseRunning && !slices.Equal(reply.Stale, []contract.AttemptRef{original}) {
							t.Fatalf("duplicate was not directed to the stop path: %+v", reply)
						}
						if proof == contract.PhaseRecovering && len(reply.Stale) != 0 {
							t.Fatalf("unknown tree was treated as signalable: %+v", reply)
						}
						return
					}
					if proof == contract.PhaseRecovering {
						if err := e.complete("m1", "s2", original, true, "", nil); code(err) != contract.CodeCustodyPending {
							t.Fatalf("unverified report transferred authority: %v", err)
						}
						custodyCheckin(e, "m1", "s2", "", contract.AttemptReport{Ref: original, Phase: contract.PhaseRunning, LiveTree: true, StartedAt: &t0})
					}
					if got := e.job(j.ID); got.Attempt != original.Attempt || got.State != contract.StateRunning || got.Losses != 0 || got.InfrastructureRetries != 0 {
						t.Fatalf("original did not recover: attempt %d state %s losses %d retries %d", got.Attempt, got.State, got.Losses, got.InfrastructureRetries)
					}
					if ack, err := e.q.PublishCheckpoint(e.ctx, save); err != nil || !ack.Accepted || ack.Generation != 4 {
						t.Fatalf("recovered final checkpoint: %+v %v", ack, err)
					}
					if err := e.complete("m1", "s2", original, true, "", nil); err != nil {
						t.Fatal(err)
					}
					if err := e.complete("m1", "s2", original, true, "", nil); !errors.Is(err, contract.ErrStale) {
						t.Fatalf("accepted a second outcome: %v", err)
					}
					e.reopen()
					e.q.mu.Lock()
					obs, use := slices.Clone(e.q.obs), e.q.usage["p"]
					e.q.mu.Unlock()
					if len(obs) != 1 || obs[0].Outcome != contract.OutcomeAccepted || use.Seconds != 60 {
						t.Fatalf("recovery was double-accounted: observations %+v, usage %+v", obs, use)
					}
				})
			}
		}
	})

	t.Run("unrelated session and release", func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("lost"))
		original := e.start("m1", "s1")
		e.clock.Advance(machineLossGrace)
		e.checkin("m2", "t1")
		e.tick()
		next := find(e.checkin("m2", "t1"), contract.ActStart)
		if next == nil || next.Ref.Attempt != original.Attempt+1 {
			t.Fatal("host loss stranded the grant")
		}
		for _, reports := range [][]contract.AttemptReport{nil, {{Ref: original, Phase: contract.PhaseReleased}}} {
			custodyCheckin(e, "m1", "unrelated", "other-ledger", reports...)
			if !custodyHeld(e, original) {
				t.Fatal("unrelated session discarded the original reservation")
			}
		}
		v, err := e.q.View(e.ctx)
		if err != nil {
			t.Fatal(err)
		}
		m := slices.IndexFunc(v.Machines, func(m contract.MachineView) bool { return m.ID == "m1" })
		if m < 0 || len(v.Machines[m].Running) != 1 {
			t.Fatalf("old reservation missing from machine view: %+v", v.Machines)
		}
		a := v.Machines[m].Running[0]
		if a.Ref != original || !a.Inactive || !a.UnconfirmedCustody {
			t.Fatalf("unrelated session's old reservation was projected as %+v", a)
		}
		e.clock.Advance(2 * machineLossGrace) // the unrelated session has also gone silent
		reply := custodyCheckin(e, "m1", "s1", "", running(original))
		if !slices.Equal(reply.Stale, []contract.AttemptRef{original}) || !custodyHeld(e, original) {
			t.Fatalf("returning custodian could not stop its own tree: %+v", reply)
		}
		released := contract.AttemptReport{Ref: original, Phase: contract.PhaseReleased}
		for range 2 {
			reply := custodyCheckin(e, "m1", "s1", "", released)
			if !slices.Equal(reply.ReleaseAcks, []contract.AttemptRef{original}) {
				t.Fatalf("release acknowledgement was lost on replay: %+v", reply)
			}
		}
		e.reopen()
		if custodyHeld(e, original) {
			t.Fatal("exact release did not survive reload")
		}
		if got := e.job(j.ID); got.Attempt != next.Ref.Attempt || got.Losses != 1 {
			t.Fatalf("cleanup affected replacement: attempt %d losses %d", got.Attempt, got.Losses)
		}
	})

	t.Run("maintenance stops expired custody", func(t *testing.T) {
		e := newEnv(t)
		s := spec("maintenance")
		s.Resumable, s.CheckpointPolicy = true, "local_files"
		j := e.submit(s)
		original := e.start("m1", "s1")
		e.clock.Advance(machineLossGrace)
		e.tick()
		if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true, Stop: true}); err != nil {
			t.Fatal(err)
		}
		e.reopen()
		live := running(original)
		live.LiveTree = true
		reply := custodyCheckin(e, "m1", "s2", "s1", live)
		if stop := find(reply, contract.ActStop); stop == nil || stop.Cause != contract.StopOff || !stop.Save || len(reply.Stale) != 0 {
			t.Fatalf("return bypassed the durable maintenance stop: %+v", reply)
		}
		if err := e.complete("m1", "s2", original, false, contract.OutcomePlanned, nil); err != nil {
			t.Fatal(err)
		}
		if got := e.job(j.ID); got.State != contract.StateQueued || got.Losses != 0 || custodyHeld(e, original) {
			t.Fatalf("maintenance move did not release without loss: %+v", got)
		}
	})

	t.Run("released legacy rows", func(t *testing.T) {
		for _, disposition := range []string{
			"verified", "original only", "timeout held", "superseded", "worker restart", "restart unsent",
			"duplicate still held", "duplicate released", "duplicate unsent", "dropped", "refused", "accepted",
		} {
			t.Run(disposition, func(t *testing.T) {
				e := newEnv(t)
				j := e.submit(spec("older"))
				var original contract.AttemptRef
				switch disposition {
				case "duplicate unsent", "restart unsent", "refused":
					e.checkin("m1", "s1")
					e.tick()
					original = contract.AttemptRef{Job: j.ID, Attempt: 1}
					if disposition == "refused" && find(e.checkin("m1", "s1"), contract.ActStart) == nil {
						t.Fatal("no historical offer to refuse")
					}
				default:
					original = e.start("m1", "s1")
				}
				e.clock.Advance(20 * time.Second)
				// Write the historical shape into the temporary fixture.
				// Only exact releases carried the old verification bit.
				e.q.mu.Lock()
				err := e.q.tx(func(w *txn) error {
					a := w.attempt(store.AttemptID(original))
					a.Released = disposition != "duplicate still held" && disposition != "timeout held"
					cause := &contract.Cause{Operation: "machine", Class: "lost"}
					outcome := contract.OutcomeHostFault
					var result *contract.AttemptResult
					switch disposition {
					case "worker restart", "restart unsent":
						cause = &contract.Cause{Operation: "worker", Class: "restart"}
					case "dropped":
						cause = &contract.Cause{Operation: "worker", Class: "dropped"}
					case "duplicate still held", "duplicate released", "duplicate unsent":
						cause = &contract.Cause{Operation: "worker", Code: "duplicate_reconciled"}
						outcome = contract.OutcomePlanned
					case "refused":
						a.Phase, cause = contract.PhaseRefused, nil
					case "accepted":
						outcome, cause = contract.OutcomeAccepted, nil
						result = &contract.AttemptResult{Success: true, Released: true}
					}
					e.q.endAttempt(w, a, outcome, cause, result, nil)
					w.extra = append(w.extra, func(tx *store.Tx) error {
						if err := tx.Delete(store.Settings, custodyModelVersion); err != nil {
							return err
						}
						if disposition == "verified" {
							return tx.Put(store.Attempts, store.AttemptID(original), struct {
								*store.Attempt
								Verified bool `json:"loss_reconciled"`
							}{a, true}, j.ID, 0)
						}
						return nil
					})
					return nil
				})
				e.q.mu.Unlock()
				if err != nil {
					t.Fatal(err)
				}
				if disposition == "superseded" {
					e.checkin("m2", "t1")
					e.tick()
					if d := find(e.checkin("m2", "t1"), contract.ActStart); d == nil || d.Ref.Attempt != 2 {
						t.Fatalf("historical replacement: %+v", d)
					}
				}
				replica, journal, _ := migrateCommands(t, e)
				must(t, journal.Close())
				e.reopen()
				e.reopen() // migration keeps the reservation and is idempotent
				compareCustodyStartup(t, e, replica, original)
				canRecover := disposition == "original only" || disposition == "timeout held"
				wantHeld := canRecover || disposition == "superseded" || disposition == "worker restart" || disposition == "duplicate still held"
				if held := custodyHeld(e, original); held != wantHeld {
					t.Fatalf("historical release %s, held=%v", disposition, held)
				}
				if !wantHeld {
					return
				}
				r := running(original)
				r.LiveTree = true
				reply := custodyCheckin(e, "m1", "s2", "s1", r)
				if canRecover {
					if len(reply.Stale) != 0 {
						t.Fatalf("verified historical original was stopped: %+v", reply)
					}
					if err := e.complete("m1", "s2", original, true, "", nil); err != nil {
						t.Fatal(err)
					}
					if got := e.job(j.ID); got.State != contract.StateSucceeded || got.Losses != 0 {
						t.Fatalf("historical original did not recover: state %s losses %d", got.State, got.Losses)
					}
					e.q.mu.Lock()
					obs, use := slices.Clone(e.q.obs), e.q.usage["p"]
					e.q.mu.Unlock()
					if len(obs) != 1 || obs[0].Outcome != contract.OutcomeAccepted || use.Seconds != 60 {
						t.Fatalf("historical inference survived recovery: observations %+v, usage %+v", obs, use)
					}
				} else {
					if !slices.Equal(reply.Stale, []contract.AttemptRef{original}) || !custodyHeld(e, original) {
						t.Fatalf("historical duplicate lost its reservation: %+v", reply)
					}
					if err := e.complete("m1", "s2", original, true, "", nil); !errors.Is(err, contract.ErrStale) {
						t.Fatalf("historical replacement lost the fence: %v", err)
					}
					custodyCheckin(e, "m1", "s2", "", contract.AttemptReport{Ref: original, Phase: contract.PhaseReleased})
				}
				e.reopen()
				if custodyHeld(e, original) {
					t.Fatal("historical exact release was not permanent")
				}
			})
		}
	})

	t.Run("widespread silence is bounded", func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("fleet"))
		e.start("m1", "s1")
		e.checkin("m2", "t1")
		e.clock.Advance(2*machineLossGrace - time.Second)
		e.tick()
		if j := e.job(j.ID); j.State != contract.StateRunning || j.Attempt != 1 {
			t.Fatalf("widespread outage expired early: %s", j.State)
		}
		e.clock.Advance(time.Second)
		e.tick()
		if j := e.job(j.ID); j.State != contract.StateQueued || j.Attempt != 1 {
			t.Fatalf("widespread outage never expired: %s", j.State)
		}
	})

	t.Run("a machine that said goodbye can be forgotten at once", func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("moved"))
		original := e.start("m1", "s1")
		if err := e.q.Sleep(e.ctx, contract.SleepNotice{Machine: "m1", Session: "s1"}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.q.Leave(e.ctx, "m1", true); err != nil {
			t.Fatal(err)
		}
		if _, err := e.q.HostState(e.ctx, "m1"); code(err) != contract.CodeMachineUnknown || !custodyHeld(e, original) {
			t.Fatalf("leave did not forget just the machine: %v", err)
		}
		e.checkin("m2", "t1")
		e.tick()
		if next := find(e.checkin("m2", "t1"), contract.ActStart); next == nil || next.Ref.Job != j.ID || next.Ref.Attempt != 2 {
			t.Fatalf("its job did not move: %+v", next)
		}
	})

	t.Run("a cancel does not wait for a machine that is gone", func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("cancelled"))
		original := e.start("m1", "s1")
		if err := e.q.Sleep(e.ctx, contract.SleepNotice{Machine: "m1", Session: "s1", Gone: true}); err != nil {
			t.Fatal(err)
		}
		if _, err := e.q.Leave(e.ctx, "m1", true); err != nil {
			t.Fatal(err)
		}
		if got := e.job(j.ID); got.State != contract.StateQueued || custodyHeld(e, original) {
			t.Fatalf("its job is %s, reservation held: %t", got.State, custodyHeld(e, original))
		}
		if _, err := e.q.Cancel(e.ctx, j.ID); err != nil {
			t.Fatal(err)
		}
		if got := e.job(j.ID); got.State != contract.StateCancelled {
			t.Fatalf("cancelled job is %s", got.State)
		}
	})

	t.Run("a machine returns at once for work its first reading opens", func(t *testing.T) {
		e := newEnv(t)
		send := func(cpus float64) time.Duration {
			t.Helper()
			r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "s1", Inventory: &inventory,
				Sample: contract.Sample{At: e.clock.Now(), FreeCPUs: cpus}})
			if err != nil {
				t.Fatal(err)
			}
			return r.Period
		}
		send(0)
		if got := send(0); got != idlePeriod {
			t.Fatalf("still without a reading: %v", got)
		}
		if got := send(8); got != busyPeriod {
			t.Fatalf("first reading: %v", got)
		}
		if got := send(8); got != idlePeriod {
			t.Fatalf("nothing new: %v", got)
		}
	})

	t.Run("machines that left earlier are no outage", func(t *testing.T) {
		e := newEnv(t)
		e.checkin("gone1", "g1")
		e.checkin("gone2", "g2")
		e.clock.Advance(2 * machineLossGrace)
		e.tick()
		j := e.submit(spec("later"))
		e.start("m1", "s1")
		e.checkin("m2", "t1")
		e.clock.Advance(machineLossGrace - time.Second)
		e.checkin("m2", "t1")
		e.clock.Advance(time.Second)
		e.tick()
		if j := e.job(j.ID); j.Attempt != 2 {
			t.Fatalf("a lost machine's job waited an outage's window: attempt %d", j.Attempt)
		}
	})

	t.Run("result verification crosses an offer", func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("blocked result"))
		original := e.start("m1", "s1")
		e.blobs.add(ref(1))
		e.blobs.mu.Lock()
		block, entered := make(chan struct{}), make(chan struct{})
		e.blobs.block, e.blobs.statEntered = block, entered
		e.blobs.mu.Unlock()
		done := make(chan error, 1)
		go func() { done <- e.complete("m1", "s1", original, true, "", contract.FileManifest{"o": ref(1)}) }()
		defer func() {
			if block != nil {
				close(block)
			}
		}()
		select {
		case <-entered:
		case err := <-done:
			t.Fatalf("result returned before output verification: %v", err)
		}
		e.clock.Advance(machineLossGrace)
		e.checkin("m2", "t1")
		e.tick()
		next := find(e.checkin("m2", "t1"), contract.ActStart)
		if next == nil {
			t.Fatal("blocked result held queue custody")
		}
		close(block)
		block = nil
		if err := <-done; !errors.Is(err, contract.ErrStale) {
			t.Fatalf("post-verification fence: %v", err)
		}
		if err := e.complete("m2", "t1", next.Ref, true, "", nil); err != nil {
			t.Fatal(err)
		}
		if got := e.job(j.ID); got.State != contract.StateSucceeded || got.Attempt != next.Ref.Attempt {
			t.Fatalf("outcome was not accepted from the replacement: %s attempt %d", got.State, got.Attempt)
		}
	})
}

func TestCustodyRejectsLedgerlessReinstall(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("reinstall"))
	original := e.start("m1", "s1")
	e.clock.Advance(machineLossGrace)
	e.tick()
	inv := inventory
	_, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: "m1", Session: "new", Inventory: &inv})
	if code(err) != "machine_custody_missing" || !custodyHeld(e, original) {
		t.Fatalf("same-ID reinstall: %v, reservation held: %t", err, custodyHeld(e, original))
	}
	if _, err := e.q.Leave(e.ctx, "m1", true); err != nil {
		t.Fatal(err)
	}
	if _, err := e.q.HostState(e.ctx, "m1"); err != nil {
		t.Fatalf("leave forgot the old ID before a replacement offer: %v", err)
	}
	e.checkin("new-machine", "new")
	e.tick()
	next := find(e.checkin("new-machine", "new"), contract.ActStart)
	if next == nil || next.Ref != (contract.AttemptRef{Job: j.ID, Attempt: 2}) {
		t.Fatalf("fresh machine identity cannot take the retry: %+v", next)
	}
	if err := e.complete("new-machine", "new", next.Ref, true, "", nil); err != nil {
		t.Fatal(err)
	}
	e.reopen() // the peer offer is durable even after its attempt completed
	e.clock.Advance(machineLossGrace)
	e.checkin("new-machine", "new")
	e.tick()
	if _, err := e.q.Leave(e.ctx, "m1", true); err != nil {
		t.Fatal(err)
	}
	if _, err := e.q.HostState(e.ctx, "m1"); code(err) != contract.CodeMachineUnknown || !custodyHeld(e, original) {
		t.Fatalf("leave did not forget just the old ID: %v, reservation held: %t", err, custodyHeld(e, original))
	}
}

func TestRejectedReplacementLedgerDoesNotDelayFailover(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	inv := inventory
	c := contract.Checkin{Machine: "m1", Session: "s1", Ledger: "original", LedgerComplete: true, Inventory: &inv}
	send := func() (contract.CheckinReply, error) {
		c.Sample = contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}
		return e.q.Checkin(e.ctx, c)
	}
	j := e.submit(spec("failover"))
	if _, err := send(); err != nil {
		t.Fatal(err)
	}
	e.tick()
	r, err := send()
	original := find(r, contract.ActStart)
	if err != nil || original == nil {
		t.Fatalf("missing original offer: %+v, %v", r, err)
	}
	c.Attempts = []contract.AttemptReport{running(original.Ref)}
	if _, err := send(); err != nil {
		t.Fatal(err)
	}
	c.Session, c.PreviousSession, c.Ledger = "new", "s1", "replacement"
	c.Attempts = nil
	for range 3 {
		e.clock.Advance(machineLossGrace / 2)
		if _, err := send(); code(err) != contract.CodeMachineCustodyMissing {
			t.Fatalf("a replaced ledger was accepted: %v", err)
		}
		e.checkin("m2", "s2")
		e.tick()
	}
	next := find(e.checkin("m2", "s2"), contract.ActStart)
	if next == nil || next.Ref != (contract.AttemptRef{Job: j.ID, Attempt: original.Ref.Attempt + 1}) || !custodyHeld(e, original.Ref) {
		t.Fatalf("peer offer/custody after rejected heartbeats: next=%+v original held=%v", next, custodyHeld(e, original.Ref))
	}
}

func TestCustodyWaitsForTheBoundSession(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("one session"))
	original := e.start("m1", "s1")
	e.clock.Advance(machineLossGrace)
	e.tick()
	custodyCheckin(e, "m1", "bound", "other-ledger")
	exit := contract.AttemptReport{Ref: original, Phase: contract.PhaseExited, StartedAt: &t0}
	inv := inventory
	_, err := e.q.Checkin(e.ctx, contract.Checkin{
		Machine: "m1", Session: "s2", PreviousSession: "s1", Inventory: &inv, Attempts: []contract.AttemptReport{exit},
	})
	var refusal *contract.APIError
	if !errors.As(err, &refusal) || refusal.Code != "machine_session_conflict" || refusal.RetryAfter != machineLossGrace {
		t.Fatalf("the old custodian did not get the bound session's retry time: %v", err)
	}
	if err := e.complete("m1", "s2", original, true, "", nil); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("a second session could publish: %v", err)
	}
	e.clock.Advance(machineLossGrace)
	reply := custodyCheckin(e, "m1", "s2", "s1", exit)
	if release := find(reply, contract.ActRelease); release == nil || release.Ref != original {
		t.Fatalf("ordinary rebind after expiry did not reconcile the old exit: %+v", reply)
	}
	if got := e.job(j.ID); got.State != contract.StateQueued || got.Losses != 1 {
		t.Fatalf("late exit changed the retry: state %s, losses %d", got.State, got.Losses)
	}
}

func TestCustodyWithdrawsUnofferedMaintenanceGrant(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("maintenance on a peer"))
	original := e.start("m1", "s1")
	e.clock.Advance(machineLossGrace)
	e.checkin("m2", "t1")
	e.tick()
	next := contract.AttemptRef{Job: j.ID, Attempt: 2}
	if !custodyHeld(e, next) {
		t.Fatal("the peer was never granted a replacement")
	}
	if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m2", Off: true, Stop: true}); err != nil {
		t.Fatal(err)
	}
	// Let the original return before the maintenance peer checks in.
	exit := contract.AttemptReport{Ref: original, Phase: contract.PhaseExited, StartedAt: &t0}
	custodyCheckin(e, "m1", "s2", "s1", exit)
	if custodyHeld(e, next) {
		t.Fatal("maintenance retained a grant that was never offered")
	}
	if err := e.complete("m1", "s2", original, true, "", nil); err != nil {
		t.Fatalf("withdrawal fenced the original: %v", err)
	}
	if got := e.job(j.ID); got.State != contract.StateSucceeded || got.Losses != 0 {
		t.Fatalf("withdrawal changed accounting: state %s, losses %d", got.State, got.Losses)
	}
}

func TestCustodyPublicationPendingEnds(t *testing.T) {
	t.Parallel()
	for _, trigger := range []string{"publication", "tick", "check-in", "cancel", "maintenance", "leave"} {
		t.Run(trigger, func(t *testing.T) {
			e := newEnv(t)
			s := spec("pending publication")
			s.Class = "production"
			j := e.submit(s)
			original := e.start("m1", "s1")
			e.clock.Advance(machineLossGrace)
			e.tick()
			save := contract.CheckpointPublication{Ref: original, Machine: "m1", Session: "s1"}
			if _, err := e.q.PublishCheckpoint(e.ctx, save); code(err) != contract.CodeCustodyPending {
				t.Fatalf("initial publication should wait for proof: %v", err)
			}
			switch trigger {
			case "maintenance":
				if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true, Stop: true}); err != nil {
					t.Fatal(err)
				}
			case "leave":
				if waiting, err := e.q.Leave(e.ctx, "m1", true); err != nil || waiting {
					t.Fatalf("leave --now: waiting %t, error %v", waiting, err)
				}
				e.reopen()
			}
			if trigger != "cancel" {
				e.clock.Advance(machineLossGrace - time.Second)
				if err := e.complete("m1", "s1", original, true, "", nil); code(err) != contract.CodeCustodyPending {
					t.Fatalf("publication ended before its deadline: %v", err)
				}
				e.clock.Advance(time.Second)
			}
			switch trigger {
			case "tick", "maintenance", "leave":
				e.tick()
			case "check-in":
				custodyCheckin(e, "m1", "s1", "", contract.AttemptReport{Ref: original, Phase: contract.PhaseExited, StartedAt: &t0})
			case "cancel":
				ack, err := e.q.Cancel(e.ctx, j.ID)
				if err != nil || !ack.WillNotRun || ack.Release == nil || *ack.Release != "pending" {
					t.Fatalf("cancel: %+v %v", ack, err)
				}
			}
			if _, err := e.q.PublishCheckpoint(e.ctx, save); !errors.Is(err, contract.ErrStale) {
				t.Fatalf("publication did not receive a definitive answer: %v", err)
			}
			if err := e.complete("m1", "s1", original, true, "", nil); !errors.Is(err, contract.ErrStale) {
				t.Fatalf("result did not receive a definitive answer: %v", err)
			}
			e.reopen()
			wantLosses := 1
			if trigger == "cancel" || trigger == "maintenance" || trigger == "leave" {
				wantLosses = 0
			}
			if got := e.job(j.ID); got.Losses != wantLosses || got.InfrastructureRetries != wantLosses || !custodyHeld(e, original) {
				t.Fatalf("losses %d, infrastructure retries %d, reservation held: %t", got.Losses, got.InfrastructureRetries, custodyHeld(e, original))
			}
		})
	}
}

func TestLeaveDuringExpiryHonorsSavingPolicyOnReturn(t *testing.T) {
	t.Parallel()
	for _, resumable := range []bool{false, true} {
		e := newEnv(t)
		s := spec("return")
		if resumable {
			s.Resumable, s.CheckpointPolicy = true, "local_files"
		}
		j := e.submit(s)
		original := e.start("m1", "s1")
		e.clock.Advance(machineLossGrace)
		e.tick()
		waiting, err := e.q.Leave(e.ctx, "m1", false)
		if err != nil || waiting != !resumable {
			t.Fatalf("resumable %t: waiting %t, error %v", resumable, waiting, err)
		}
		e.reopen()
		report := running(original)
		report.LiveTree = true
		reply := e.checkin("m1", "s1", report)
		stop := find(reply, contract.ActStop)
		if (stop != nil) != resumable || stop != nil && (stop.Cause != contract.StopLeave || !stop.Save) {
			t.Fatalf("resumable %t: unexpected stop %+v", resumable, stop)
		}
		if got := e.job(j.ID); got.Losses != 0 || got.Attempt != original.Attempt || !custodyHeld(e, original) {
			t.Fatalf("unexpected recovery: losses %d, attempt %d", got.Losses, got.Attempt)
		}
	}
}

func TestCustodyLeaveForgetsStoppedMachineAfterReplacement(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	j := e.submit(spec("leaving"))
	original := e.start("m1", "s1")
	if _, err := e.q.Leave(e.ctx, "m1", true); err != nil {
		t.Fatal(err)
	}
	e.clock.Advance(machineLossGrace)
	e.checkin("m2", "t1")
	e.tick()
	next := find(e.checkin("m2", "t1"), contract.ActStart)
	if next == nil || next.Ref.Attempt != original.Attempt+1 {
		t.Fatalf("no replacement for the stopped attempt: %+v", next)
	}
	if err := e.complete("m2", "t1", next.Ref, true, "", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := e.q.Leave(e.ctx, "m1", true); err != nil {
		t.Fatal(err)
	}
	e.reopen()
	if _, err := e.q.HostState(e.ctx, "m1"); code(err) != contract.CodeMachineUnknown {
		t.Fatalf("retired machine is still registered: %v", err)
	}
	if got := e.job(j.ID); got.State != contract.StateSucceeded || got.Losses != 0 || !custodyHeld(e, original) {
		t.Fatalf("leave changed the result or dropped the reservation: state %s, losses %d, held %t", got.State, got.Losses, custodyHeld(e, original))
	}

	// The old machine returns, but crashes after the queue commits the
	// rebind and before the worker saves s2. Its next process still names s1.
	recovering := contract.AttemptReport{Ref: original, Phase: contract.PhaseRecovering}
	custodyCheckin(e, "m1", "s2", "s1", recovering)
	e.reopen()
	reply := custodyCheckin(e, "m1", "s3", "s1", recovering)
	if len(reply.Stale) != 0 || !custodyHeld(e, original) {
		t.Fatalf("interrupted rebind lost custody: %+v", reply)
	}
	if err := e.complete("m1", "s3", original, true, "", nil); !errors.Is(err, contract.ErrStale) {
		t.Fatalf("cleanup reactivated the original offer: %v", err)
	}
	release := contract.AttemptReport{Ref: original, Phase: contract.PhaseReleased}
	reply = custodyCheckin(e, "m1", "s3", "", release)
	if !slices.Equal(reply.ReleaseAcks, []contract.AttemptRef{original}) {
		t.Fatalf("missing cleanup acknowledgement: %+v", reply)
	}
	e.reopen()
	if got := e.job(j.ID); got.Attempt != next.Ref.Attempt || got.State != contract.StateSucceeded || custodyHeld(e, original) {
		t.Fatalf("cleanup changed the result or stranded the reservation: attempt %d, state %s, held %t", got.Attempt, got.State, custodyHeld(e, original))
	}
}

func TestSettledReleaseByLedger(t *testing.T) {
	t.Parallel()
	for _, legacy := range []bool{false, true} {
		name := "recorded inventory"
		if legacy {
			name = "verified legacy release"
		}
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			inv := inventory
			inv.Containment = "cgroup-v2"
			c := contract.Checkin{Machine: "m1", Session: "s1", Ledger: "original", LedgerComplete: true, Inventory: &inv}
			if legacy {
				c.Ledger = ""
			}
			send := func() contract.CheckinReply {
				t.Helper()
				c.Sample = contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}
				reply, err := e.q.Checkin(e.ctx, c)
				if err != nil {
					t.Fatal(err)
				}
				return reply
			}
			e.submit(spec("inventory"))
			send()
			e.tick()
			offer := find(send(), contract.ActStart)
			if offer == nil {
				t.Fatal("no start offer")
			}
			ref := offer.Ref
			c.Attempts = []contract.AttemptReport{running(ref)}
			send()
			e.clock.Advance(machineLossGrace)
			e.checkin("m2", "s2")
			e.tick()
			if find(e.checkin("m2", "s2"), contract.ActStart) == nil {
				t.Fatal("no replacement offer to settle the original")
			}
			c.Session, c.PreviousSession, c.Ledger = "successor", "intervening", "original"
			c.Attempts = nil
			if legacy {
				c.PreviousSession = "s1"
				send()
				if !custodyHeld(e, ref) {
					t.Fatal("successor omission dropped legacy custody without a receipt")
				}
				c.LegacyReleases = []contract.LegacyRelease{{Ref: ref, Session: "wrong"}}
				send()
				if !custodyHeld(e, ref) {
					t.Fatal("legacy session mismatch dropped custody")
				}
				c.LegacyReleases[0].Session = "s1"
				// An explicit report can rebind the attempt. Test the probe
				// withholding a receipt with an omitted attempt instead.
			} else {
				c.Attempts = []contract.AttemptReport{{Ref: ref, Phase: contract.PhaseRecovering}}
				send()
				if !custodyHeld(e, ref) {
					t.Fatal("a reported unresolved attempt lost custody")
				}
			}
			e.reopen()
			c.Attempts = nil
			c.LedgerComplete = false
			send()
			if !custodyHeld(e, ref) {
				t.Fatal("an incomplete ledger dropped the reservation")
			}
			if e.job(ref.Job).ReleasedAttempts[ref.Attempt] != "" {
				t.Fatal("a superseded hold appeared as released")
			}
			c.LedgerComplete = true
			reset := c
			reset.Ledger = "reinstalled"
			if _, err := e.q.Checkin(e.ctx, reset); code(err) != contract.CodeMachineCustodyMissing {
				t.Fatalf("ledgerless reinstall reused the old machine ID: %v", err)
			}
			foreign := c
			foreign.Machine = "another-machine"
			if _, err := e.q.Checkin(e.ctx, foreign); err != nil || !custodyHeld(e, ref) {
				t.Fatalf("another machine changed custody: %v", err)
			}
			send()
			e.reopen()
			if custodyHeld(e, ref) {
				t.Fatal("the original ledger did not durably release the settled attempt")
			}
			if e.job(ref.Job).ReleasedAttempts[ref.Attempt] != c.Machine {
				t.Fatal("the job has no exact release for the superseded attempt")
			}
			if err := e.complete("m1", "successor", ref, true, "", nil); !errors.Is(err, contract.ErrStale) {
				t.Fatalf("release changed the result fence: %v", err)
			}
		})
	}
}

func TestEphemeralGrantLostBeforeStaging(t *testing.T) {
	t.Parallel()
	for _, delivery := range []string{"unsent", "lost offer reply", "lost offer returns before settlement", "reported staging"} {
		t.Run(delivery, func(t *testing.T) {
			e := newEnv(t)
			s := spec("ephemeral loss")
			s.Advanced = &contract.Advanced{WorkerData: contract.WorkerDataEphemeral}
			j := e.submit(s)
			c := contract.Checkin{Machine: "m1", Session: "s1", Ledger: "original", LedgerComplete: true}
			send := func() contract.CheckinReply {
				t.Helper()
				c.Inventory = &inventory
				c.Sample = contract.Sample{At: e.clock.Now(), FreeCPUs: 8,
					Pools: []contract.Pool{{Name: "ram", CapacityBytes: inventory.RAMBytes, FreeBytes: 30 << 30}}}
				reply, err := e.q.Checkin(e.ctx, c)
				must(t, err)
				return reply
			}
			send()
			e.tick()
			ref := contract.AttemptRef{Job: j.ID, Attempt: 1}
			if !custodyHeld(e, ref) {
				t.Fatal("no initial grant")
			}
			if delivery != "unsent" {
				if d := find(send(), contract.ActStart); d == nil || d.Ref != ref {
					t.Fatalf("no initial offer: %+v", d)
				}
			}
			if delivery == "reported staging" {
				c.Attempts = []contract.AttemptReport{{Ref: ref, Phase: contract.PhaseStaging, PrivateData: true}}
				send()
				c.Attempts = nil
			}
			e.clock.Advance(machineLossGrace)
			e.tick()
			settled := delivery != "lost offer returns before settlement"
			if settled {
				e.clock.Advance(machineLossGrace)
				e.tick()
			}
			if delivery != "unsent" {
				c.LedgerComplete = false
				send()
				job := e.job(j.ID)
				if !custodyHeld(e, ref) || job.WorkerDataDeletions[1].Verified || settled && job.WorkerDataPending[1] != c.Machine {
					t.Fatal("incomplete inventory resolved an outstanding offer")
				}
				c.LedgerComplete = true
				send()
			}
			e.reopen()
			got := e.job(j.ID)
			if custodyHeld(e, ref) {
				t.Fatal("attempt still holds resources after release")
			}
			if delivery == "reported staging" {
				if got.WorkerDataPending[1] != c.Machine || got.WorkerDataDeletions[1].Verified {
					t.Fatalf("staged attempt lost its deletion obligation: %+v", got.WorkerDataDeletions)
				}
				return
			}
			receipt := got.WorkerDataDeletions[1]
			if !receipt.Verified || !receipt.NothingHeld || receipt.Machine != c.Machine || len(receipt.Removed) != 0 || len(got.WorkerDataPending) != 0 {
				t.Fatalf("receipt %+v, pending %v", receipt, got.WorkerDataPending)
			}
		})
	}
}

func TestIncompleteLedgerWithholdsStartAndAcceptsRelease(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	inv := inventory
	c := contract.Checkin{Machine: "m1", Session: "s1", Ledger: "original", LedgerComplete: true, Inventory: &inv}
	send := func() contract.CheckinReply {
		t.Helper()
		c.Sample = contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}
		r, err := e.q.Checkin(e.ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	e.submit(spec("first"))
	send()
	e.tick()
	first := find(send(), contract.ActStart)
	if first == nil {
		t.Fatal("missing initial start")
	}
	e.submit(spec("second"))
	e.tick()
	c.LedgerComplete = false
	c.Attempts = []contract.AttemptReport{{Ref: first.Ref, Phase: contract.PhaseReleased}}
	if got := send(); find(got, contract.ActStart) != nil || custodyHeld(e, first.Ref) {
		t.Fatalf("incomplete check-in withheld release or sent a new start: %+v", got)
	}
	e.checkin("m2", "s2")
	e.tick()
	if second := find(e.checkin("m2", "s2"), contract.ActStart); second == nil || second.Ref == first.Ref {
		t.Fatalf("the incomplete worker stranded a job with a healthy peer available: %+v", second)
	}
	e.submit(spec("after recovery"))
	c.Attempts = nil
	c.LedgerComplete = true
	e.tick()
	if second := find(send(), contract.ActStart); second == nil || second.Ref == first.Ref {
		t.Fatalf("ledger recovery did not let the second job start: %+v", second)
	}
}

func custodyCheckin(e *env, machine, session, previous string, reports ...contract.AttemptReport) contract.CheckinReply {
	e.t.Helper()
	inv := inventory
	r, err := e.q.Checkin(e.ctx, contract.Checkin{Machine: machine, Session: session, PreviousSession: previous, Inventory: &inv, Attempts: reports,
		Sample: contract.Sample{At: e.clock.Now(), Pools: []contract.Pool{{Name: "ram", CapacityBytes: inv.RAMBytes, FreeBytes: 30 << 30}}, FreeCPUs: 8}})
	if err != nil {
		e.t.Fatal(err)
	}
	return r
}

func custodyHeld(e *env, ref contract.AttemptRef) bool {
	e.q.mu.Lock()
	defer e.q.mu.Unlock()
	a := e.q.attempts[store.AttemptID(ref)]
	return a != nil && a.Live()
}
