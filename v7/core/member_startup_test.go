package core

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func TestReturnedMemberRetriesTransientLaunch(t *testing.T) {
	for _, scenario := range []string{"sole route", "eligible peer", "legacy hold"} {
		t.Run(scenario, func(t *testing.T) {
			ctx := t.Context()
			e := newEnv(t)
			dir := t.TempDir()
			clusterID := [16]byte{42}
			limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: time.Minute}
			seed, err := paged.Open(dir, clusterID, limits)
			must(t, err)
			must(t, seed.Update(ctx, seed.Current(), paged.Position{Index: 1, Term: 1}, func(*paged.Batch) error { return nil }))
			root := seed.Current()
			must(t, seed.RetireWriter(ctx, root))
			must(t, seed.Close())
			const version = "same-release"
			report := workerRound(1)
			report.ControlBytes, report.Version, report.TerminalGeneration = contract.ControlBytes, version, "returned-launch-fixture"
			report.Sample.Sequence = report.Round
			var jobID string
			if scenario == "legacy hold" {
				jobID = "legacy-launch"
				s := spec("train")
				variants, err := environment.Variants(s, nil)
				must(t, err)
				key := contract.VariantKeyOn(variants[0], inventory.KindFor(variants[0].Target))
				writer, err := store.OpenPagedStandalone(ctx, dir, limits, root, paged.Format)
				must(t, err)
				must(t, writer.Write(ctx, t0.UnixNano(), func(tx *store.PagedTx) error {
					return tx.PutJob(&store.PagedJob{Job: store.Job{ID: jobID, Spec: s, State: contract.StateQueued, Queued: t0, Revision: 1, Attempt: 1,
						LaunchFailures: map[string]map[string]contract.LaunchFailure{report.Machine: {key: {
							Session: report.Session, Version: version, Fingerprint: report.Inventory.Fingerprint,
							Detail: contract.LaunchBusyReason + ". Last completed step: requested the process launch",
						}}},
					}})
				}))
				must(t, writer.Close())
			}
			pub, key, err := ed25519.GenerateKey(rand.Reader)
			must(t, err)
			profile := contract.QueueCluster{Cluster: hex.EncodeToString(clusterID[:]), SealKey: pub}
			generation := contract.TerminalGeneration{Cluster: profile.Cluster, Generation: report.TerminalGeneration, Term: root.Term, Index: root.Index, Sequence: root.Sequence, Root: root.Digest}
			seal := contract.TerminalSeal{TerminalGeneration: generation, Signature: ed25519.Sign(key, generation.SigningBytes())}
			m, data, err := OpenReturnedMember(ctx, store.ReplicaID{Member: 1}, root, seal, profile, dir, t.TempDir(), limits, e.cfg, api.Alerts,
				func(_ command.Op, _ []byte, _ command.Facts, _ func(string, any) (bool, error)) (string, any, json.RawMessage, error) {
					return "", nil, nil, nil
				})
			must(t, err)
			defer func() { must(t, m.Close()); must(t, data.Close()) }()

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
			planNext := func() {
				t.Helper()
				e.clock.Advance(memberPlanEvery)
				must(t, m.Tick(ctx))
			}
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
			if jobID == "" {
				job, err := m.Submit(ctx, contract.SubmitRequest{Spec: spec("train")})
				must(t, err)
				jobID = job.ID
			}
			must(t, m.Tick(ctx))
			if scenario == "legacy hold" {
				ref := start(&report)
				if ref.Job != jobID || ref.Attempt != 2 {
					t.Fatalf("old busy hold kept the sole route blocked: %+v", ref)
				}
				next(&report, running(ref))
				must(t, m.read(ctx, func(v *paged.View) error {
					job, err := loadControl(v, jobID)
					if err == nil && len(job.LaunchFailures) != 0 {
						t.Fatalf("successful launch left the old transient hold: %+v", job.LaunchFailures)
					}
					return err
				}))
				return
			}
			first := start(&report)
			peer := workerRound(1)
			peer.TerminalGeneration, peer.Version, peer.ControlBytes = generation.Generation, version, contract.ControlBytes
			peer.Machine, peer.Session, peer.Ledger, peer.Sample.At = "peer", "peer-session", "peer-ledger", e.clock.Now()
			peer.Sample.Sequence = peer.Round
			if scenario == "eligible peer" {
				send(peer)
				peer.Inventory = nil
			}
			cause := &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseLaunchBusy, Reason: contract.LaunchBusyReason + ": too many open files"}
			exited := contract.AttemptReport{Ref: first, Phase: contract.PhaseExited}
			next(&report, exited)
			must(t, m.Complete(ctx, contract.AttemptResult{Ref: first, Machine: report.Machine, Session: report.Session,
				Outcome: contract.OutcomeHostFault, Cause: cause}))
			planNext()
			pending := next(&report, exited)
			if len(pending.Offers) != 0 || find(pending, contract.ActStart) != nil {
				t.Fatal("replacement offered before proving exact release")
			}
			if scenario == "eligible peer" {
				if reply := next(&peer); len(reply.Offers) != 0 || find(reply, contract.ActStart) != nil {
					t.Fatal("peer offered a replacement before exact release")
				}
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
			planNext()
			candidate := &report
			if scenario == "eligible peer" {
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
			job, err := m.Job(ctx, jobID)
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

func TestReturnedMemberServesBeforeReadingHistory(t *testing.T) {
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
