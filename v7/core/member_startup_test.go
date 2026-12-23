package core

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func TestReturnedMemberPlacementWake(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newEnv(t)
	open, generation := returnedMemberFixture(t, e.cfg)
	m, _ := open()
	report := workerRound(1)
	report.SetupPermits = 1
	report.TerminalGeneration, report.ControlBytes = generation.Generation, contract.ControlBytes
	checkin := func() contract.CheckinReply {
		t.Helper()
		report.Sample.At, report.Sample.Sequence = e.clock.Now(), report.Round
		reply, err := m.Checkin(ctx, report)
		must(t, err)
		report.Inventory = nil
		report.Round++
		return reply
	}
	checkin()
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	turns := &observedDecisions{memberOwner: m.memberOwner}
	m.memberOwner = turns
	tick := func(want int) {
		t.Helper()
		must(t, m.Tick(ctx))
		if len(turns.plans) != want {
			t.Fatalf("got %d plans, want %d", len(turns.plans), want)
		}
	}
	turns.beforePlan = func(context.Context) error {
		e.clock.Advance(time.Second)
		return nil
	}
	tick(1)
	turns.beforePlan = nil
	for _, name := range []string{"first", "second"} {
		s := spec(name)
		s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
		_, err := m.Submit(ctx, contract.SubmitRequest{Spec: s})
		must(t, err)
	}
	tick(1) // leave a writer turn after the slow plan
	e.clock.Advance(time.Second)
	tick(2) // both submissions coalesce
	reply := checkin()
	if len(reply.Offers) != 1 {
		t.Fatalf("one setup permit, got %+v", reply.Offers)
	}
	report.Staged = reply.Offers
	start := find(checkin(), contract.ActStart)
	if start == nil || start.Permit == nil {
		t.Fatal("missing first permit")
	}
	report.Staged = nil
	tick(2) // staging and heartbeats leave the permit occupied
	live := running(start.Ref)
	live.StartedAt = tptr(e.clock.Now())
	report.Attempts = []contract.AttemptReport{live}
	checkin()
	tick(3)
	if offers := checkin().Offers; len(offers) != 1 || offers[0].Ref.Job == start.Ref.Job {
		view, err := m.View(ctx)
		must(t, err)
		t.Fatalf("freed permit did not admit the second job: %+v, reasons %+v", offers, view.Plan.Reasons)
	}
	tick(3)
	e.clock.Advance(memberPlanEvery)
	tick(4)
}

func TestReturnedMemberRetriesTransientLaunch(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"sole route", "eligible peer", "lost after refusal", "policy changes before retry"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			e := newEnv(t)
			open, generation := returnedMemberFixture(t, e.cfg)
			m, _ := open()
			const version = "same-release"
			report := workerRound(1)
			report.ControlBytes, report.Version, report.TerminalGeneration = contract.ControlBytes, version, generation.Generation
			report.Sample.Sequence = report.Round

			send := func(c contract.Checkin) contract.CheckinReply {
				t.Helper()
				reply, err := m.Checkin(ctx, c)
				must(t, err)
				if reply.Binding == nil || reply.Binding.Generation != generation.Generation {
					t.Fatalf("missing returned binding: %+v", reply)
				}
				return reply
			}
			next := func(c *contract.Checkin, attempts ...contract.AttemptReport) contract.CheckinReply {
				t.Helper()
				c.Round++
				c.Sample.At, c.Sample.Sequence = e.clock.Now(), c.Round
				c.Attempts = attempts
				return send(*c)
			}
			// Complete the real startup projection synchronously, then let
			// the normal member tick order each plan.
			send(report)
			report.Inventory = nil
			must(t, m.memberOwner.(*terminalOwner).restoreProjections())
			must(t, m.Tick(ctx))
			s := spec("train")
			if scenario == "policy changes before retry" {
				s.Class = "deadline"
				s.Needs.CPUCores, s.Needs.MemoryGB = 1, 1
				s.SharedInputs = map[string]contract.SharedInput{"data": {SHA256: ref(1).SHA256, SizeBytes: ref(1).SizeBytes}}
				e.blobs.add(ref(1))
			}
			job, err := m.Submit(ctx, contract.SubmitRequest{Spec: s})
			must(t, err)
			jobID := job.ID
			start := func(c *contract.Checkin, attempts ...contract.AttemptReport) contract.AttemptRef {
				t.Helper()
				offer := next(c, attempts...)
				if len(offer.Offers) != 1 {
					view, err := m.View(ctx)
					must(t, err)
					t.Fatalf("expected one launch offer on %s: %+v (plan: %+v)", c.Machine, offer, view.Plan.Reasons[jobID])
				}
				var body bytes.Buffer
				must(t, m.FetchLaunch(ctx, contract.LaunchRequest{Machine: c.Machine, Session: c.Session, Ledger: c.Ledger, Version: offer.Offers[0]}, &body))
				if contract.VersionOf(body.Bytes()) != (contract.WorkerVersion{Digest: offer.Offers[0].Digest, Bytes: offer.Offers[0].Bytes}) {
					t.Fatal("launch bytes do not match the staged offer")
				}
				c.Staged = offer.Offers
				d := find(next(c, attempts...), contract.ActStart)
				c.Staged = nil
				if d == nil || d.Permit == nil {
					t.Fatal("missing bound start permit")
				}
				return d.Ref
			}
			must(t, m.Tick(ctx))
			first := start(&report)
			peer := workerRound(1)
			peer.TerminalGeneration, peer.Version, peer.ControlBytes = generation.Generation, version, contract.ControlBytes
			peer.Machine, peer.Session, peer.Ledger, peer.Sample.At = "peer", "peer-session", "peer-ledger", e.clock.Now()
			peer.Sample.Sequence = peer.Round
			if scenario != "sole route" {
				send(peer)
				peer.Inventory = nil
			}
			if scenario == "policy changes before retry" {
				_, err := m.SetPolicy(ctx, []byte(classMachinePolicy), 0)
				must(t, err)
			}
			cause := &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseLaunchBusy, Reason: "the worker could not acquire a file or process resource during launch: too many open files"}
			exited := contract.AttemptReport{Ref: first, Phase: contract.PhaseExited}
			next(&report, exited)
			must(t, m.Complete(ctx, contract.AttemptResult{Ref: first, Machine: report.Machine, Session: report.Session,
				Outcome: contract.OutcomeHostFault, Cause: cause}))
			must(t, m.Tick(ctx))
			pending := next(&report, exited)
			if scenario == "policy changes before retry" && pending.Prefetch != "" {
				t.Fatalf("excluded custodian received prefetch %q", pending.Prefetch)
			}
			if len(pending.Offers) != 0 || find(pending, contract.ActStart) != nil {
				t.Fatal("replacement offered before proving exact release")
			}
			if scenario != "sole route" {
				if reply := next(&peer); len(reply.Offers) != 0 || find(reply, contract.ActStart) != nil {
					t.Fatal("peer offered a replacement before exact release")
				}
			}
			if scenario == "lost after refusal" {
				// The failed launch never ran. After formal machine loss a
				// peer can retry, but the original ledger still owes cleanup.
				e.clock.Advance(machineLossGrace)
				next(&peer)
				must(t, m.Tick(ctx))
				if retry := start(&peer); retry.Job != jobID || retry.Attempt != 2 {
					t.Fatalf("peer retry after loss: %+v", retry)
				}
				for _, a := range m.exec.planner().attempts {
					if a.Ref == first && a.Live() && !a.Executable() {
						return
					}
				}
				t.Fatal("lost worker's original reservation was released without proof")
			}
			released := contract.AttemptReport{Ref: first, Phase: contract.PhaseReleased}
			ack := next(&report, released)
			retry := report
			retry.Retry = true
			replayed := send(retry)
			if !slices.Equal(ack.ReleaseAcks, []contract.AttemptRef{first}) ||
				!slices.Equal(replayed.ReleaseAcks, ack.ReleaseAcks) || !replayed.Binding.Replayed ||
				len(replayed.Offers) != 0 || find(replayed, contract.ActStart) != nil {
				t.Fatalf("lost release reply changed custody: original %+v, replay %+v", ack, replayed)
			}
			// The release frees the retry even when the periodic plan
			// is still a full interval away.
			must(t, m.Tick(ctx))
			candidate := &report
			if scenario == "eligible peer" || scenario == "policy changes before retry" {
				candidate = &peer
				if reply := next(&report); len(reply.Offers) != 0 || find(reply, contract.ActStart) != nil {
					t.Fatal("returned queue preferred the worker that refused")
				}
			}
			second := start(candidate)
			if second.Job != jobID || second.Attempt != first.Attempt+1 {
				t.Fatalf("unexpected retry on %s: %+v", candidate.Machine, second)
			}
			finished := e.clock.Now()
			must(t, m.Complete(ctx, contract.AttemptResult{Ref: second, Machine: candidate.Machine, Session: candidate.Session,
				Success: true, Outcome: contract.OutcomeAccepted, Released: true, StartedAt: &finished}))
			// The next heartbeat can overtake the HTTP response to Complete.
			ack = next(candidate, contract.AttemptReport{Ref: second, Phase: contract.PhaseExited})
			if d := find(ack, contract.ActRelease); d == nil || d.Ref != second || !d.ResultAccepted || len(ack.Stale) != 0 {
				t.Fatalf("lost result acknowledgement for the retry: %+v", ack)
			}
			job, err = m.Job(ctx, jobID)
			must(t, err)
			if job.State != contract.StateSucceeded || job.Starts != 1 || job.InfrastructureRetries != 0 {
				t.Fatalf("unexpected completion: %+v", job)
			}
			history, err := m.CapacityHistory(t0, e.clock.Now())
			must(t, err)
			count := 0
			for _, row := range history {
				if row.Machine == report.Machine && row.Job == jobID && row.Cause == contract.CauseLaunchBusy && row.Refusal == cause.Reason {
					count++
				}
			}
			if count != 1 {
				t.Fatalf("expected one worker launch diagnosis, got %d", count)
			}
		})
	}
}

func returnedMemberFixture(t *testing.T, cfg Config) (func() (*Member, func()), contract.TerminalGeneration) {
	t.Helper()
	ctx := t.Context()
	dir := t.TempDir()
	cluster := [16]byte{42}
	limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: time.Minute}
	seed, err := paged.Open(dir, cluster, limits)
	must(t, err)
	must(t, seed.Update(ctx, seed.Current(), paged.Position{Index: 1, Term: 1}, func(*paged.Batch) error { return nil }))
	root := seed.Current()
	must(t, seed.RetireWriter(ctx, root))
	must(t, seed.Close())
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	must(t, err)
	profile := contract.QueueCluster{Cluster: hex.EncodeToString(cluster[:]), SealKey: pub}
	generation := contract.TerminalGeneration{Cluster: profile.Cluster, Generation: "returned-fixture", Term: root.Term, Index: root.Index, Sequence: root.Sequence, Root: root.Digest}
	seal := contract.TerminalSeal{TerminalGeneration: generation, Signature: ed25519.Sign(key, generation.SigningBytes())}
	open := func() (*Member, func()) {
		t.Helper()
		m, data, err := OpenReturnedMember(ctx, store.ReplicaID{Member: 1}, root, seal, profile, dir, t.TempDir(), limits, cfg, api.Alerts,
			func(_ command.Op, _ []byte, _ command.Facts, _ func(string, any) (bool, error)) (string, any, json.RawMessage, error) {
				return "", nil, nil, nil
			})
		must(t, err)
		closeMember := sync.OnceFunc(func() {
			t.Helper()
			must(t, m.Close())
			must(t, data.Close())
		})
		t.Cleanup(closeMember)
		return m, closeMember
	}
	return open, generation
}

func TestReturnedMemberListenerRecoveryGrace(t *testing.T) {
	t.Parallel()
	for _, scenario := range []string{"adoption", "silent worker"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			e := newEnv(t)
			open, generation := returnedMemberFixture(t, e.cfg)
			m, closeMember := open()
			send := func(c contract.Checkin) contract.CheckinReply {
				t.Helper()
				reply, err := m.Checkin(ctx, c)
				must(t, err)
				if reply.Binding == nil || reply.Binding.Generation != generation.Generation {
					t.Fatalf("missing returned binding: %+v", reply)
				}
				return reply
			}
			next := func(c *contract.Checkin) contract.CheckinReply {
				t.Helper()
				c.Round++
				c.Sample.At, c.Sample.Sequence = e.clock.Now(), c.Round
				return send(*c)
			}
			newReport := func(machine, session, ledger string) contract.Checkin {
				c := workerRound(0)
				c.Machine, c.Session, c.Ledger = machine, session, ledger
				c.ControlBytes, c.TerminalGeneration = contract.ControlBytes, generation.Generation
				return c
			}
			start := func(c *contract.Checkin, offer contract.CheckinReply) contract.AttemptRef {
				t.Helper()
				if len(offer.Offers) != 1 {
					t.Fatalf("expected one launch offer for %s, got %+v", c.Machine, offer)
				}
				var body bytes.Buffer
				must(t, m.FetchLaunch(ctx, contract.LaunchRequest{Machine: c.Machine, Session: c.Session, Ledger: c.Ledger, Version: offer.Offers[0]}, &body))
				c.Staged = offer.Offers
				d := find(next(c), contract.ActStart)
				c.Staged = nil
				if d == nil || d.Permit == nil {
					t.Fatal("missing bound start permit")
				}
				return d.Ref
			}

			original := newReport("original", "old-session", "original-ledger")
			next(&original)
			original.Inventory = nil
			must(t, m.memberOwner.(*terminalOwner).restoreProjections())
			job, err := m.Submit(ctx, contract.SubmitRequest{Spec: spec("train")})
			must(t, err)
			must(t, m.Tick(ctx))
			first := start(&original, next(&original))
			if first != (contract.AttemptRef{Job: job.ID, Attempt: 1}) {
				t.Fatalf("initial permit: %+v", first)
			}
			proof := running(first)
			proof.LiveTree = true
			original.Attempts = []contract.AttemptReport{proof}
			next(&original)

			closeMember()
			m, _ = open()
			e.clock.Advance(machineLossGrace) // no check-ins while the listener opens
			m.StartServing()
			// The first tick can place work once the startup projection is live.
			deadline := time.NewTimer(5 * time.Second)
			defer deadline.Stop()
			ready := time.NewTicker(time.Millisecond)
			defer ready.Stop()
			for m.exec.planner() == nil {
				select {
				case <-ready.C:
				case <-deadline.C:
					t.Fatal("returned member did not rebuild its startup projection")
				}
			}

			e.clock.Advance(machineLossGrace - memberPlanEvery)
			peer := newReport("peer", "peer-session", "peer-ledger")
			next(&peer)
			peer.Inventory = nil
			must(t, m.Tick(ctx))
			reply := next(&peer)
			if len(reply.Offers) != 0 {
				t.Fatalf("peer received a start permit before the listener's grace elapsed: %+v", start(&peer, reply))
			}
			if d := find(reply, contract.ActStart); d != nil {
				t.Fatalf("peer received a start directive before the listener's grace elapsed: %+v", d.Ref)
			}

			if scenario == "silent worker" {
				m.StartServing() // repeated calls must leave the first deadline intact
				e.clock.Advance(memberPlanEvery)
				must(t, m.Tick(ctx))
				if second := start(&peer, next(&peer)); second.Job != job.ID || second.Attempt != 2 {
					t.Fatalf("expected replacement at the end of grace, got %+v", second)
				}
				return
			}

			adopted := newReport(original.Machine, "new-session", original.Ledger)
			adopted.PreviousSession, adopted.Attempts = original.Session, original.Attempts
			accepted := next(&adopted)
			adopted.Retry = true
			replayed := send(adopted)
			for i, reply := range []contract.CheckinReply{accepted, replayed} {
				if reply.Binding.Replayed != (i == 1) || len(reply.Stale) != 0 || len(reply.Offers) != 0 || find(reply, contract.ActStart) != nil || find(reply, contract.ActStop) != nil {
					t.Fatalf("adoption check-in changed custody: %+v", reply)
				}
			}
			got, err := m.Job(ctx, job.ID)
			must(t, err)
			if got.State != contract.StateRunning || got.Attempt != first.Attempt || got.Starts != 1 || got.Losses != 0 || got.Session != adopted.Session {
				t.Fatalf("adoption did not preserve the original start: %+v", got)
			}
		})
	}
}

func TestReturnedMemberServesBeforeReadingHistory(t *testing.T) {
	t.Parallel()
	for _, retained := range []int{1, latencyRetainedJobs} {
		t.Run(fmt.Sprint(retained), func(t *testing.T) {
			ctx := t.Context()
			dir := t.TempDir()
			cluster := [16]byte{42}
			limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: time.Minute}
			seed, err := paged.Open(dir, cluster, limits)
			must(t, err)
			must(t, seed.Update(ctx, seed.Current(), paged.Position{Index: 1, Term: 1}, func(*paged.Batch) error { return nil }))
			root := seed.Current()
			must(t, seed.RetireWriter(ctx, root))
			must(t, seed.Close())
			writer, err := store.OpenPagedStandalone(ctx, dir, limits, root, paged.Format)
			must(t, err)
			must(t, writer.Write(ctx, t0.UnixNano(), func(tx *store.PagedTx) error {
				for i := range retained {
					id := fmt.Sprintf("work%06d", i)
					s := spec("python", "train.py")
					s.Files = contract.FileManifest{"data.csv": ref(i + 1)}
					job := store.PagedJob{Job: store.Job{ID: id, Spec: s, State: contract.StateSucceeded, Queued: t0, FinishedAt: &t0, Attempt: 1, Revision: 1}}
					if err := tx.PutJob(&job); err != nil {
						return err
					}
					attempt := store.PagedAttempt{Attempt: store.Attempt{Ref: contract.AttemptRef{Job: id, Attempt: 1}, Machine: "former-worker", Session: "finished", EndedAt: &t0, Released: true}}
					if err := tx.PutAttempt(&attempt); err != nil {
						return err
					}
					o := contract.Observation{Job: id, At: t0, Run: time.Minute, Outcome: contract.OutcomeAccepted}
					raw, err := json.Marshal(o)
					if err != nil {
						return err
					}
					if _, err := tx.Append(store.Observations, int64(len(raw)), bytes.NewReader(raw), t0.UnixNano()); err != nil {
						return err
					}
				}
				return nil
			}))
			must(t, writer.Close())
			indexed, err := paged.OpenWriter(dir, limits, root)
			must(t, err)
			must(t, indexed.PrepareIndex(ctx))
			must(t, indexed.Close())
			pub, key, err := ed25519.GenerateKey(rand.Reader)
			must(t, err)
			profile := contract.QueueCluster{Cluster: hex.EncodeToString(cluster[:]), SealKey: pub}
			generation := contract.TerminalGeneration{Cluster: profile.Cluster, Generation: "restart-fixture", Term: root.Term, Index: root.Index, Sequence: root.Sequence, Root: root.Digest}
			seal := contract.TerminalSeal{TerminalGeneration: generation, Signature: ed25519.Sign(key, generation.SigningBytes())}
			env := newEnv(t)
			var opening paged.ReadMeter
			start := time.Now()
			m, data, err := OpenReturnedMember(opening.Context(ctx), store.ReplicaID{Member: 1}, root, seal, profile, dir, t.TempDir(), limits, env.cfg, api.Alerts, func(_ command.Op, _ []byte, _ command.Facts, _ func(string, any) (bool, error)) (string, any, json.RawMessage, error) {
				return "", nil, nil, nil
			})
			must(t, err)
			defer func() { must(t, m.Close()); must(t, data.Close()) }()
			server := httptest.NewServer(api.Handler(m, env.blobs, api.Options{Token: "fixture"}))
			defer server.Close()
			t.Logf("listener open after %v, %d pages and %d records read before listen with %d retained jobs", time.Since(start), opening.Pages.Load(), opening.Records.Load(), retained)
			if m.exec.planner() != nil || opening.Records.Load() > 4 || opening.Pages.Load() > 1 {
				t.Fatal("queue read retained history before opening its listener")
			}
			c, err := client.New(client.Config{Queue: server.URL, Token: "fixture", HTTP: server.Client()})
			must(t, err)
			report := workerRound(1)
			report.TerminalGeneration = generation.Generation
			_, err = c.Checkin(ctx, report)
			must(t, err)
			job, err := c.Submit(ctx, spec("python", "new.py"), "")
			must(t, err)
			if job.State != contract.StateQueued {
				t.Fatalf("submitted job state = %s", job.State)
			}
			owner := m.memberOwner.(*terminalOwner)
			projection, err := owner.loadProjections()
			must(t, err)
			later, err := c.Submit(ctx, spec("python", "concurrent.py"), "")
			must(t, err)
			must(t, owner.publishPlanner(projection))
			state := m.exec.planner()
			if state.index != data.Current().Index || state.byID[job.ID] == nil || state.byID[later.ID] == nil || len(state.hosts) != 1 || len(state.obs) != retained {
				t.Fatalf("startup catch-up lost an accepted change or retained observation")
			}
		})
	}
}

// Device observations must survive the compact custody write and restart.
// The same work can then use the second card instead of packing the first.
func TestReturnedMemberLearnsDeviceOverlap(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	ctx := t.Context()
	open, generation := returnedMemberFixture(t, e.cfg)
	m, closeMember := open()
	report := workerRound(1)
	report.TerminalGeneration, report.ControlBytes = generation.Generation, contract.ControlBytes
	report.Inventory.Kind.Platforms = []string{"cpu", "cuda"}
	report.Inventory.Kind.MemoryLayout = "discrete"
	for _, id := range []string{"cuda:0", "cuda:1"} {
		report.Inventory.Devices = append(report.Inventory.Devices, contract.Device{ID: id, Platform: "cuda", Fingerprint: "same-model", MemoryBytes: 16 << 30})
		report.Sample.Pools = append(report.Sample.Pools, contract.Pool{Name: id, CapacityBytes: 16 << 30, FreeBytes: 16 << 30})
	}
	check := func() contract.CheckinReply {
		t.Helper()
		report.Sample.At, report.Sample.Sequence = e.clock.Now(), report.Round
		reply, err := m.Checkin(ctx, report)
		must(t, err)
		report.Round++
		return reply
	}
	check()
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	s := spec("projection")
	s.Needs.Platform.Required = []string{"cuda"}
	s.Needs.CPUCores, s.Needs.MemoryGB, s.Needs.HostMemoryGB = 1, 4, 1
	submit := func() {
		t.Helper()
		_, err := m.Submit(ctx, contract.SubmitRequest{Spec: s})
		must(t, err)
	}
	var lastJob string
	for i := range 8 {
		submit()
		e.clock.Advance(time.Second)
		must(t, m.Tick(ctx))
		report.Staged = check().Offers
		start := find(check(), contract.ActStart)
		report.Staged = nil
		if start == nil {
			t.Fatalf("missing start on round %d", i)
		}
		overlap, duration := time.Duration(0), 8*time.Second
		if i%2 == 1 {
			overlap, duration = 30*time.Second, 32*time.Second
		}
		exit := 0
		lastJob = start.Ref.Job
		began := e.clock.Now()
		must(t, m.Complete(ctx, contract.AttemptResult{
			StartedAt: &began,
			Ref:       start.Ref, Machine: report.Machine, Session: report.Session, Released: true,
			Success: true, Outcome: contract.OutcomeAccepted, ExitCode: &exit, Run: duration, DeviceOverlap: &overlap,
			Setup: 1500 * time.Millisecond, Staging: time.Second, StagedBytes: 42,
			Disk: &contract.DiskUse{ReadBytes: 7, WriteBytes: 9}, Beside: &contract.Load{Cores: 3},
		}))
	}
	closeMember()
	m, _ = open()
	job, err := m.Job(ctx, lastJob)
	must(t, err)
	if job.WorkerStartedAt == nil || !job.WorkerStartedAt.Equal(e.clock.Now()) {
		t.Fatalf("result-only start after member reopen: %v", job.WorkerStartedAt)
	}
	want := contract.WorkerSetup{StagingSeconds: 1, PreparationSeconds: 0.5, StagedBytes: 42}
	if got := job.WorkerSetup; got == nil || *got != want {
		t.Fatalf("returned worker setup after restart: %+v, want %+v", got, want)
	}
	if job.Disk.Bytes() != 16 || job.Beside == nil || job.Beside.Cores != 3 {
		t.Fatalf("lost contention evidence after restart: %+v, %+v", job.Disk, job.Beside)
	}
	check()
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	submit()
	submit()
	e.clock.Advance(time.Second)
	must(t, m.Tick(ctx))
	view, err := m.View(ctx)
	must(t, err)
	starts := view.Plan.Starts
	if len(starts) != 2 || len(starts[0].Devices) != 1 || len(starts[1].Devices) != 1 || starts[0].Devices[0] == starts[1].Devices[0] {
		t.Fatalf("lost device evidence after restart: %+v", starts)
	}
}

// Price the producer's accepted cache receipt before either worker sends
// another inventory. A cold tie would select the alphabetically first peer.
func TestReturnedMemberProducerLocality(t *testing.T) {
	t.Parallel()
	t.Run("scalar", func(t *testing.T) { testReturnedProducer(t, false) })
	t.Run("gather", func(t *testing.T) { testReturnedProducer(t, true) })
}

func testReturnedProducer(t *testing.T, gather bool) {
	e := newEnv(t)
	ctx := t.Context()
	open, generation := returnedMemberFixture(t, e.cfg)
	m, _ := open()
	report := workerRound(1)
	report.TerminalGeneration, report.ControlBytes = generation.Generation, contract.ControlBytes
	peer := report
	peer.Machine, peer.Ledger = "alternate", "peer"
	_, err := m.Checkin(ctx, peer)
	must(t, err)
	check := func() contract.CheckinReply {
		t.Helper()
		report.Sample.At, report.Sample.Sequence = e.clock.Now(), report.Round
		r, err := m.Checkin(ctx, report)
		must(t, err)
		report.Round++
		return r
	}
	check()
	must(t, m.memberOwner.(*terminalOwner).restoreProjections())
	produce := spec("produce")
	produce.AllowedMachines = []string{report.Machine}
	produce.Outputs = map[string]string{"out": "out"}
	source := "out"
	if gather {
		produce.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "part"}}}
		source = "part/out"
	}
	parent, err := m.Submit(ctx, contract.SubmitRequest{Spec: produce})
	must(t, err)
	consume := spec("consume")
	consume.After = &contract.PieceDependency{Job: parent.ID, Outputs: map[string]string{"in": source}}
	child, err := m.Submit(ctx, contract.SubmitRequest{Spec: consume})
	must(t, err)
	e.clock.Advance(time.Second)
	must(t, m.Tick(ctx))
	report.Staged = check().Offers
	start := find(check(), contract.ActStart)
	producerID := parent.ID
	if gather {
		producerID = parent.FanOut.Children[0]
	}
	if start == nil || start.Ref.Job != producerID {
		t.Fatal("missing producer")
	}
	output := ref(123)
	e.blobs.add(output)
	code := 0
	must(t, m.Complete(ctx, contract.AttemptResult{
		Ref: start.Ref, Machine: report.Machine, Session: report.Session, Released: true,
		Success: true, Outcome: contract.OutcomeAccepted, ExitCode: &code,
		Outputs: contract.FileManifest{"out": output}, OutputsCached: true,
	}))
	e.clock.Advance(time.Second)
	must(t, m.Tick(ctx))
	v, err := m.View(ctx)
	must(t, err)
	if len(v.Plan.Starts) != 1 || v.Plan.Starts[0].Job != child.ID || v.Plan.Starts[0].Machine != report.Machine {
		t.Fatalf("expected child on producer before inventory: %+v reasons %+v", v.Plan.Starts, v.Plan.Reasons)
	}
}
