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
			custodyCheckin(e, "m1", "unrelated", "", reports...)
			if !custodyHeld(e, original) {
				t.Fatal("unrelated session discarded the original reservation")
			}
		}
		reply := custodyCheckin(e, "m1", "s1", "", running(original))
		if !reply.CleanupOnly || !slices.Equal(reply.Stale, []contract.AttemptRef{original}) || !custodyHeld(e, original) {
			t.Fatalf("displaced worker could not stop its own tree: %+v", reply)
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

	t.Run("displaced recovery awaits proof", func(t *testing.T) {
		e := newEnv(t)
		s := spec("displaced recovery")
		s.WorkerData = contract.WorkerDataEphemeral
		j := e.submit(s)
		original := e.start("m1", "s1")
		e.clock.Advance(machineLossGrace)
		e.tick()
		custodyCheckin(e, "m1", "unrelated", "")

		recovering := contract.AttemptReport{Ref: original, Phase: contract.PhaseRecovering}
		reply := custodyCheckin(e, "m1", "s1", "", recovering)
		if !reply.CleanupOnly || len(reply.Stale) != 0 || !custodyHeld(e, original) {
			t.Fatalf("displaced worker without proof: %+v", reply)
		}
		if err := e.complete("m1", "s1", original, true, "", nil); code(err) != contract.CodeCustodyPending {
			t.Fatalf("unverified cleanup report settled the loss: %v", err)
		}
		exit := contract.AttemptReport{Ref: original, Phase: contract.PhaseExited, StartedAt: &t0}
		reply = custodyCheckin(e, "m1", "s1", "", exit)
		if !reply.CleanupOnly || len(reply.Directives) != 0 || len(reply.Stale) != 0 {
			t.Fatalf("displaced custodian's exit was discarded: %+v", reply)
		}
		if err := e.complete("m1", "s1", original, true, "", nil); err != nil {
			t.Fatal(err)
		}
		if got := e.job(j.ID); got.State != contract.StateSucceeded || got.Losses != 0 {
			t.Fatalf("recovered job state %s, losses %d", got.State, got.Losses)
		}
		// Replay a lost completion reply, then verify that only the exact
		// displaced custodian can confirm deletion of the private data.
		exit.PrivateData = true
		reply = custodyCheckin(e, "m1", "s1", "", exit)
		if d := find(reply, contract.ActRelease); d == nil || !d.ResultAccepted {
			t.Fatalf("the displaced custodian lost its result acknowledgement: %+v", reply)
		}
		receipt := contract.AttemptReport{Ref: original, Phase: contract.PhaseReleased, PrivateData: true,
			Deletion: &contract.DeletionReceipt{Machine: "m1", At: e.clock.Now(), Removed: []string{"attempt_tree", "custody_payload"}, Verified: true}}
		if reply := custodyCheckin(e, "m1", "stranger", "", receipt); len(reply.DeletionAcks) != 0 {
			t.Fatalf("an unrelated session was allowed to confirm deletion: %+v", reply)
		}
		if reply := custodyCheckin(e, "m1", "s1", "", receipt); !slices.Equal(reply.DeletionAcks, []contract.AttemptRef{original}) {
			t.Fatalf("the exact displaced custodian could not confirm deletion: %+v", reply)
		}
	})

	t.Run("displaced live recovery has its own contact window", func(t *testing.T) {
		e := newEnv(t)
		j := e.submit(spec("displaced live recovery"))
		original := e.start("m1", "s1")
		e.clock.Advance(machineLossGrace)
		e.tick()
		custodyCheckin(e, "m1", "unrelated", "")
		live := running(original)
		live.LiveTree = true
		reply := custodyCheckin(e, "m1", "s1", "", live)
		if !reply.CleanupOnly || !slices.Equal(reply.Held, []contract.AttemptRef{original}) || len(reply.Stale) != 0 {
			t.Fatalf("displaced custodian's live proof was discarded: %+v", reply)
		}
		// Re-exec twice without persisting the first custody transfer, as
		// happens when the queue commits a check-in but its reply is lost.
		live.CustodySession = "s1"
		for _, successor := range []string{"s2", "s3"} {
			reply = custodyCheckin(e, "m1", successor, "s1", live)
			if !reply.CleanupOnly || !slices.Equal(reply.Held, []contract.AttemptRef{original}) {
				t.Fatalf("displaced successor lost its grant: %+v", reply)
			}
		}
		e.reopen()
		e.q.StartServing()
		e.clock.Advance(machineLossGrace - time.Second)
		custodyCheckin(e, "m1", "unrelated", "")
		e.tick()
		if got := e.job(j.ID); got.State != contract.StateRunning || got.Session != "s3" {
			t.Fatalf("displaced grant lost before its deadline: %+v", got)
		}
		e.clock.Advance(time.Second)
		e.tick()
		if got := e.job(j.ID); got.State != contract.StateQueued || !custodyHeld(e, original) {
			t.Fatalf("the bound worker's contact renewed someone else's grant: %+v", got)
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

	t.Run("reimaged host reclaims stranded reservation", func(t *testing.T) {
		e := newEnv(t)
		e.planner.mu.Lock()
		e.planner.devices = []string{"gpu0", "gpu1"}
		e.planner.mu.Unlock()
		e.submit(spec("reimage"))
		original := e.start("m1", "s1")
		e.clock.Advance(machineLossGrace)
		e.tick()
		if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1", Off: true}); err != nil {
			t.Fatal(err)
		}
		custodyCheckin(e, "m1", "reimaged", "")
		if !custodyHeld(e, original) {
			t.Fatal("empty report released the old reservation")
		}
		st, err := e.q.HostState(e.ctx, "m1")
		if err != nil || st.Quiescent || len(st.ReimageCandidates) != 1 || st.ReimageCandidates[0].Ref != original {
			t.Fatalf("reimage candidate: %+v, %v", st, err)
		}
		r := contract.HostRelease{Machine: "m1", Ref: original, Revision: st.ReimageCandidates[0].Revision, TreeGone: true,
			ClearedDevices: []string{"gpu1", "gpu0"}}
		for _, bad := range []contract.HostRelease{
			{Machine: "m1", Ref: original, Revision: r.Revision, ClearedDevices: r.ClearedDevices},
			{Machine: "m1", Ref: original, Revision: r.Revision, TreeGone: true, ClearedDevices: []string{"gpu0", "gpu0"}},
			{Machine: "m1", Ref: original, Revision: "obsolete", TreeGone: true, ClearedDevices: r.ClearedDevices},
		} {
			if _, err := e.q.ReleaseHostReservation(e.ctx, bad); err == nil || !custodyHeld(e, original) {
				t.Fatalf("incomplete or outdated evidence released custody: %+v, %v", bad, err)
			}
		}
		e.reopen()
		if _, err := e.q.ReleaseHostReservation(e.ctx, r); code(err) != "reimage_report_required" || !custodyHeld(e, original) {
			t.Fatalf("release did not require a fresh report: %v", err)
		}
		custodyCheckin(e, "m1", "reimaged", "")
		if st, err := e.q.ReleaseHostReservation(e.ctx, r); err != nil || !st.Quiescent {
			t.Fatalf("verified release: %+v, %v", st, err)
		}
		e.reopen()
		if custodyHeld(e, original) {
			t.Fatal("verified reimage could not release the reservation")
		}
		if _, err := e.q.ReleaseHostReservation(e.ctx, r); err != nil {
			t.Fatalf("committed evidence could not be replayed: %v", err)
		}
		if err := e.complete("m1", "s1", original, true, "", nil); !errors.Is(err, contract.ErrStale) {
			t.Fatalf("release reopened result authority: %v", err)
		}
		if _, err := e.q.SetHostOff(e.ctx, contract.HostOff{Machine: "m1"}); err != nil {
			t.Fatal(err)
		}
		if next := e.start("m1", "reimaged"); next.Job != original.Job || next.Attempt != original.Attempt+1 {
			t.Fatalf("released slots did not reach placement: %+v", next)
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
					e.q.endAttempt(w, a, outcome, cause, result)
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
				e.reopen()
				e.reopen() // migration keeps the reservation and is idempotent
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
