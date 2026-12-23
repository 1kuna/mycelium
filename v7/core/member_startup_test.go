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

func returnedMemberFixture(t *testing.T, cfg Config) (func() (*Member, func()), contract.TerminalGeneration) {
	t.Helper()
	ctx := context.WithoutCancel(t.Context()) // cleanups still use the queue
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
