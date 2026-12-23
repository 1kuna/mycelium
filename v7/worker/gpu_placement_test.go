package worker

import (
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

func TestGPUPlacementThroughCheckins(t *testing.T) {
	for _, authority := range []string{"standalone", "returned"} {
		t.Run(authority, func(t *testing.T) {
			testGPUPlacement(t, authority == "returned")
		})
	}
}

func testGPUPlacement(t *testing.T, returned bool) {
	for _, memory := range []struct {
		name    string
		source  contract.MemorySource
		charge  uint64
		overlap int
	}{
		{"declared", contract.MemoryDeclared, 10, 4},
		{"measured", contract.MemoryLearned, 10, 4},
		{"unknown cold", contract.MemoryCapacity, 24, 2},
	} {
		t.Run(memory.name, func(t *testing.T) {
			const gib = 1 << 30
			h := makeHarness(t)
			// The fake runner stamps process starts with wall time.
			h.clock.Advance(time.Since(h.clock.Now()))
			inv := contract.Inventory{
				Kind:        contract.MachineKind{OS: "linux", Arch: "amd64", Platforms: []string{"cpu", "cuda"}, MemoryLayout: "discrete"},
				LogicalCPUs: 16, RAMBytes: 64 * gib, Chassis: "server", Fingerprint: "two-card-worker",
				Devices: []contract.Device{
					{ID: "cuda:0", Platform: "cuda", Selector: "0", MemoryBytes: 24 * gib},
					{ID: "cuda:1", Platform: "cuda", Selector: "1", MemoryBytes: 24 * gib},
				},
			}
			h.prober.inv = &inv
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			blobs, err := files.OpenStore(t.TempDir(), 0)
			must(err)
			queueConfig := core.Config{
				DB: filepath.Join(t.TempDir(), "queue.db"), Clock: h.clock, Planner: plan.New(), Learn: learn.Build, Blobs: blobs,
				Variants: env.Variants, Register: env.Register, LegacyFingerprint: func(contract.Spec) string { return "" },
			}
			cfg := h.config()
			var staging *gatedSetup
			if memory.source == contract.MemoryDeclared {
				staging = &gatedSetup{entered: make(chan contract.AttemptRef, memory.overlap+1), release: make(chan struct{})}
				cfg.Stager = staging
			}
			const token = "gpu-placement-fixture"
			options := api.Options{Token: token}
			var q contract.Queue
			if returned {
				member := openReturnedGPUQueue(t, queueConfig, &cfg)
				q, options.WorkerTransfer = member, member
				options.Cluster = &contract.QueueCluster{Cluster: cfg.Cluster, SealKey: cfg.SealKey}
			} else {
				standalone, err := core.Open(queueConfig)
				must(err)
				t.Cleanup(func() { must(standalone.Close()) })
				q = standalone
			}
			var holdCompletion atomic.Bool
			deliver := make(chan struct{})
			releaseCompletion := func() {
				if holdCompletion.Swap(false) {
					close(deliver)
				}
			}
			defer releaseCompletion()
			handler := api.Handler(q, blobs, options)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/workers/complete" && holdCompletion.Load() {
					select {
					case <-deliver:
					case <-r.Context().Done():
						return
					}
				}
				handler.ServeHTTP(w, r)
			}))
			t.Cleanup(server.Close)
			c, err := client.New(client.Config{Queue: server.URL, Token: token, HTTP: server.Client()})
			must(err)
			cfg.API = c
			if returned {
				cfg.FetchLaunch, cfg.PublishEvidence, cfg.FetchDetails = c.FetchLaunch, c.PublishEvidence, c.FetchDetails
				cfg.FetchDemand, cfg.ConfirmDemand = c.FetchDemand, c.ConfirmDemand
			}
			h.bootWith(cfg)
			w := h.w
			// Report actual fixture footprints against the devices the worker
			// launched. The sampler sees no memory from an exited tree.
			step := func() {
				t.Helper()
				h.clock.Advance(time.Second)
				w.mu.Lock()
				sample := contract.Sample{FreeCPUs: 16,
					Pools: []contract.Pool{{Name: "ram", CapacityBytes: 64 * gib, FreeBytes: 64 * gib},
						{Name: "cuda:0", CapacityBytes: 24 * gib, FreeBytes: 24 * gib},
						{Name: "cuda:1", CapacityBytes: 24 * gib, FreeBytes: 24 * gib}},
					Disk: []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true, LentBytes: 100 * gib, RoomBytes: 100 * gib}},
				}
				for _, a := range w.attempts {
					if a.phase != contract.PhaseRunning {
						continue
					}
					if len(a.launch.Devices) != 1 {
						w.mu.Unlock()
						t.Fatalf("single-device job got devices %v", a.launch.Devices)
					}
					foot := map[string]uint64{"ram": 4 * gib, a.launch.Devices[0]: 10 * gib}
					sample.FreeCPUs -= 2
					for i := range sample.Pools {
						pool := &sample.Pools[i]
						pool.FreeBytes -= min(pool.FreeBytes, foot[pool.Name])
					}
					sample.Attempts = append(sample.Attempts, contract.AttemptReading{Ref: a.ref, Footprint: foot, HighWater: foot, Clean: true})
				}
				w.mu.Unlock()
				h.prober.set(func(s *contract.Sample) { *s = sample })
				h.cycle()
				must(q.Tick(h.ctx))
			}
			until := func(reason string, ready func() bool) {
				t.Helper()
				for range 150 {
					if ready() {
						return
					}
					step()
					time.Sleep(time.Millisecond)
				}
				view, err := q.View(h.ctx)
				must(err)
				t.Fatalf("%s: %d worker starts, plan reasons %+v", reason, h.runner.count(), view.Plan.Reasons)
			}
			submit := func(spec contract.Spec) contract.AttemptRef {
				t.Helper()
				h.clock.Advance(time.Millisecond)
				j, err := c.Submit(h.ctx, spec, "")
				must(err)
				return contract.AttemptRef{Job: j.ID, Attempt: 1}
			}
			job := func(ref contract.AttemptRef) contract.Job {
				t.Helper()
				j, err := c.Job(h.ctx, ref.Job, "")
				must(err)
				return j
			}
			exit := func(ref contract.AttemptRef) {
				t.Helper()
				for i := range h.runner.count() {
					if proc := h.runner.proc(i); proc.Ref() == ref {
						proc.exit(contract.Exit{Code: 0})
						return
					}
				}
				t.Fatalf("missing process %v", ref)
			}
			released := func(ref contract.AttemptRef) {
				t.Helper()
				until("worker result and exact release", func() bool {
					j := job(ref)
					return j.State == contract.StateSucceeded && j.ReleaseConfirmed
				})
			}
			end := func(ref contract.AttemptRef) {
				t.Helper()
				exit(ref)
				released(ref)
			}
			launch := func(ref contract.AttemptRef) contract.Launch {
				t.Helper()
				w.mu.Lock()
				defer w.mu.Unlock()
				a := w.attempts[ref]
				if a == nil || a.phase != contract.PhaseRunning || len(a.launch.Devices) != 1 {
					t.Fatalf("attempt %v was not running on one card", ref)
				}
				return a.launch
			}

			step()
			if w.cfg.Node.SetupPermits != 0 {
				t.Fatal("test must use an unconfigured setup limit")
			}
			specs := make([]contract.Spec, memory.overlap+1)
			for i := range specs {
				name := fmt.Sprintf("work-%d", i)
				specs[i] = contract.Spec{Name: name, Project: "fixture", Run: contract.RunSpec{Command: []string{"compute", name}},
					Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}, HostMemoryGB: 4, CPUCores: 2}}
				switch memory.source {
				case contract.MemoryDeclared:
					specs[i].Needs.MemoryGB = 10
				case contract.MemoryLearned:
					// Deliberately higher than the measured peak so a
					// grant sourced from this declaration cannot pass.
					specs[i].Needs.MemoryGB = 14
					training := submit(specs[i])
					until("measurement run starts", h.phase(training, contract.PhaseRunning))
					step()
					end(training)
					j := job(training)
					if len(j.MemoryAttempts) != 1 || j.MemoryAttempts[0].MemoryPeak == nil || j.MemoryAttempts[0].MemoryPeak.DeviceGB != 10 {
						t.Fatalf("training attempt %v did not record its 10 GiB device peak: %+v", training, j.MemoryAttempts)
					}
				}
			}

			refs := make([]contract.AttemptRef, len(specs))
			for i, spec := range specs {
				refs[i] = submit(spec)
			}
			waiting := refs[memory.overlap]
			if staging != nil {
				until("all fitting jobs hold a setup permit during staging", func() bool {
					return len(staging.entered) == memory.overlap
				})
				if h.runner.count() != 0 || !h.gone(waiting)() {
					t.Fatal("the staging gate opened early or the non-fitting job received a grant")
				}
				t.Logf("%d queue grants staging together before the first start", len(staging.entered))
				close(staging.release)
			}
			until("all fitting jobs running before the last waits", func() bool {
				for _, ref := range refs[:memory.overlap] {
					if !h.phase(ref, contract.PhaseRunning)() || job(ref).Starts != 1 {
						return false
					}
				}
				j := job(waiting)
				return j.State == contract.StateQueued && j.Hold != nil && j.Hold.Kind == contract.ReasonWaitingForRoom
			})
			checkGrant := func(ref contract.AttemptRef) string {
				t.Helper()
				got := launch(ref)
				pool := got.Devices[0]
				j := job(ref)
				if len(j.MemoryAttempts) != 1 {
					t.Fatalf("%v: expected one memory attempt, got %d", ref, len(j.MemoryAttempts))
				}
				envelope := j.MemoryAttempts[0].MemoryEnvelope
				if got.WholeDevices || got.Expected[pool] != memory.charge*gib || envelope == nil || envelope.Pools[pool].Source != memory.source {
					t.Fatalf("%v: launch charge %+v, memory envelope %+v, whole %t", ref, got.Expected, envelope, got.WholeDevices)
				}
				starts := 0
				for i := range h.runner.count() {
					process := h.runner.spec(i)
					if process.Ref != ref {
						continue
					}
					starts++
					if len(process.Devices) != 1 || process.Devices[0].ID != pool {
						t.Fatalf("%v: process devices %v differ from grant %v", ref, process.Devices, got.Devices)
					}
				}
				if starts != 1 {
					t.Fatalf("%v: expected exactly one process start, got %d", ref, starts)
				}
				return pool
			}
			counts := map[string]int{}
			for _, ref := range refs[:memory.overlap] {
				counts[checkGrant(ref)]++
			}
			if counts["cuda:0"] != memory.overlap/2 || counts["cuda:1"] != memory.overlap/2 || job(waiting).Starts != 0 || !h.gone(waiting)() {
				t.Fatalf("card occupancy %v, waiting job %+v", counts, job(waiting))
			}
			freed := launch(refs[0]).Devices[0]
			holdCompletion.Store(true)
			exit(refs[0])
			until("waiting job uses the released slot before the result is accepted", func() bool {
				return h.phase(waiting, contract.PhaseRunning)() && job(waiting).Starts == 1
			})
			if j := job(refs[0]); j.State.Terminal() || j.ReleaseConfirmed {
				t.Fatalf("refill waited for settlement: %+v", j)
			}
			releaseCompletion()
			released(refs[0])
			if got := checkGrant(waiting); got != freed {
				t.Fatalf("replacement on %s, freed %s", got, freed)
			}
			for _, ref := range refs[1:memory.overlap] {
				launch(ref)
				if j := job(ref); j.State != contract.StateRunning || j.Starts != 1 || j.Attempt != 1 {
					t.Fatalf("peer lost its original run: %+v", j)
				}
			}
			for _, ref := range refs[1:] {
				end(ref)
			}
		})
	}
}

func openReturnedGPUQueue(t *testing.T, config core.Config, worker *Config) *core.Member {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx := t.Context()
	dir := t.TempDir()
	cluster := [16]byte{42}
	limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 128 << 20, Lifetime: time.Minute}
	seed, err := paged.Open(dir, cluster, limits)
	must(err)
	must(seed.Update(ctx, seed.Current(), paged.Position{Index: 1, Term: 1}, func(*paged.Batch) error { return nil }))
	root := seed.Current()
	must(seed.RetireWriter(ctx, root))
	must(seed.Close())
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	must(err)
	profile := contract.QueueCluster{Cluster: hex.EncodeToString(cluster[:]), SealKey: pub}
	generation := contract.TerminalGeneration{
		Cluster: profile.Cluster, Generation: "returned-gpu-placement", Term: root.Term, Index: root.Index,
		Sequence: root.Sequence, Root: root.Digest,
	}
	seal := contract.TerminalSeal{TerminalGeneration: generation, Signature: ed25519.Sign(priv, generation.SigningBytes())}
	member, data, err := core.OpenReturnedMember(ctx, store.ReplicaID{Member: 1}, root, seal, profile, dir, t.TempDir(), limits, config, api.Alerts,
		func(command.Op, []byte, command.Facts, func(string, any) (bool, error)) (string, any, json.RawMessage, error) {
			return "", nil, nil, nil
		})
	must(err)
	t.Cleanup(func() { must(member.Close()); must(data.Close()) })
	member.StartServing()
	worker.Cluster, worker.SealKey = profile.Cluster, profile.SealKey
	return member
}
