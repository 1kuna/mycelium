package core

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

func planCopy(t *testing.T, r *executor) *executor {
	t.Helper()
	dir := t.TempDir()
	_, err := r.data.Save(t.Context(), dir)
	must(t, err)
	file, err := os.Open(filepath.Join(dir, "snapshot.bin"))
	must(t, err)
	defer file.Close()
	other := testExecutor(t, t.TempDir(), false)
	must(t, other.data.Install(t.Context(), file))
	return other
}

func replayPlan(t *testing.T, r *executor, term uint64) contract.Plan {
	t.Helper()
	return replayPlanVersion(t, r, term, command.PlanExecutor)
}

func replayPlanVersion(t *testing.T, r *executor, term uint64, version uint16) contract.Plan {
	t.Helper()
	other := planCopy(t, r)
	in, err := (command.Event{Op: command.Plan}).Input()
	must(t, err)
	f := workerChoices(r, term, 1)
	f.Executor = version
	x, _, err := r.begin(t.Context(), in, bytes.NewReader(nil), f, false)
	must(t, err)
	committed := finishCommand(t, x)
	checkDecision(t, in, nil, committed)
	must(t, x.publish(t.Context(), in, committed))
	replay, _, err := other.begin(t.Context(), in, bytes.NewReader(nil), committed, true)
	must(t, err)
	// Restart mid-apply with only the snapshot, private edits and input.
	_, done, err := replay.step(t.Context())
	must(t, err)
	if done || other.data.Current() != replay.binding.Base {
		t.Fatal("early plan publication")
	}
	dir := other.scratch
	must(t, other.data.Close())
	other = testExecutor(t, dir, true)
	replay, _, err = other.begin(t.Context(), in, bytes.NewReader(nil), committed, true)
	must(t, err)
	finishCommand(t, replay)
	must(t, replay.publish(t.Context(), in, committed))
	if other.data.Current() != r.data.Current() {
		t.Fatal("replayed different root")
	}
	var h planHistory
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		var err error
		h, err = readPlan(v, term)
		return err
	}))
	return h.Plan
}

func TestCommandPlanning(t *testing.T) {
	for _, count := range []int{1, 3} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			e := demandOracle(t)
			e.q.cfg.Planner = plan.New()
			e.q.cfg.Learn = learn.Build
			for i := range count {
				s := demandSpec(0, i+1, 0)
				s.Class = "production"
				s.Needs.CPUCores = 4
				e.blobs.add(refs(s.Files)...)
				e.submit(s)
			}
			r, j, _ := migrateCommands(t, e)
			must(t, j.Close())
			c := workerRound(1)
			c.Sample.Sequence = 17
			c.SetupPermits = 1
			f := workerChoices(r, 2, 1)
			c.Sample.At = time.Unix(0, f.Arrival).UTC()
			e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
			_, err := e.q.Checkin(e.ctx, c)
			must(t, err)
			checkinCommand(t, r, c, 2, 1)
			f = workerChoices(r, 2, 1)
			e.clock.Advance(time.Unix(0, f.Clock).Sub(e.clock.Now()))
			must(t, e.q.planPass())
			got := replayPlan(t, r, 2)
			want := e.q.plan
			comparePlans(t, got, want)
			if len(got.Starts) != 1 {
				t.Fatalf("expected one setup permit, got %d starts", len(got.Starts))
			}
			must(t, r.data.Read(t.Context(), func(v *paged.View) error {
				live, err := r.planDemand(v, f.Clock)
				if err != nil {
					return err
				}
				if !maps.Equal(live, e.q.neededKeys(false)) {
					t.Fatalf("live %v", live)
				}
				for id, job := range e.q.jobs {
					row, err := loadControl(v, id)
					if err != nil {
						return err
					}
					if row.State != job.State || fmt.Sprint(row.StartWait) != fmt.Sprint(job.StartWait) {
						t.Fatalf("job %s states %v %v waits %v %v", id, row.State, job.State, row.StartWait, job.StartWait)
					}
					if job.Attempt == 0 {
						continue
					}
					ref := contract.AttemptRef{Job: id, Attempt: job.Attempt}
					var grant store.PagedAttempt
					ok, err := readWorkerRow(v, store.Attempts, store.AttemptID(ref), &grant)
					if err != nil {
						return err
					}
					if !ok || grant.PlannedOn != (contract.PlanSample{Session: c.Session, Sequence: 17}) {
						t.Fatalf("grant %+v", grant)
					}
				}
				return nil
			}))
			if next := replayPlan(t, r, 3); len(next.Starts) != 0 {
				t.Fatal("prior term sample placed work")
			}
			must(t, r.data.Read(t.Context(), func(v *paged.View) error {
				for _, start := range got.Starts {
					a, ok, err := readCustodyAttempt(v, contract.AttemptRef{Job: start.Job, Attempt: 1})
					if err != nil {
						return err
					}
					if !ok || a.PlannedOn.Sequence != 17 || a.PlannedOn.Session != c.Session {
						t.Fatal("term change lost grant fence")
					}
				}
				return nil
			}))
		})
	}
}

func TestCommandImmediateReplicas(t *testing.T) {
	e := demandOracle(t)
	e.q.cfg.Planner = plan.New()
	e.q.cfg.Learn = learn.Build
	r, journal, _ := migrateCommands(t, e)
	must(t, journal.Close())
	for i, name := range []string{"worker", "second"} {
		c := workerRound(1)
		c.Machine = name
		c.Sample.Sequence = uint64(33 + i)
		c.Sample.At = time.Unix(0, workerChoices(r, 2, 1).Arrival).UTC()
		e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
		_, err := e.q.Checkin(e.ctx, c)
		must(t, err)
		checkinCommand(t, r, c, 2, 1)
	}
	s := demandSpec(2, 2, 0)
	e.blobs.add(refs(s.Files)...)
	s.Class = "interactive"
	s.Preemptible = true
	s.SubmissionKey = "replicas"
	s.Needs.CPUCores = 2
	choices := workerChoices(r, 2, 1)
	choices.Clock -= int64(900 * time.Millisecond)
	choices.Arrival = choices.Clock
	e.clock.Advance(time.Unix(0, choices.Clock).Sub(e.clock.Now()))
	a := foldSubmission(contract.SubmitRequest{Spec: s, Replicas: true})
	must(t, e.q.prepareSubmission(e.ctx, a))
	// The planner breaks ties by ID. Freeze the same IDs in both inputs.
	a.jobs = prepareJobsWithIDs(a.spec, a.fp, "", func(i int) string { return derivedID(choices.Seed, "job", uint64(i)) })
	e.q.refreshEstimator()
	e.q.mu.Lock()
	_, err := e.q.local().admit(a, nil)
	e.q.mu.Unlock()
	must(t, err)
	other := planCopy(t, r)
	req := command.Request{Op: command.Replicas}
	receipt, facts := jobCommandAt(t, r, req, s, choices)
	in, raw := captureAdmin(t, req, s)
	x, _, err := other.begin(t.Context(), in, bytes.NewReader(raw), facts, true)
	must(t, err)
	finishCommand(t, x)
	must(t, x.publish(t.Context(), in, facts))
	if r.data.Current() != other.data.Current() {
		t.Fatal("partial replica replay")
	}
	var id string
	must(t, json.Unmarshal(receipt.Result, &id))
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		parent, err := loadJob(v, id)
		if err != nil {
			return err
		}
		if len(parent.Children) != 2 || !replicaSet(&parent.Job) {
			t.Fatal("missing replica set")
		}
		for _, child := range parent.Children {
			row, err := loadJob(v, child)
			if err != nil {
				return err
			}
			if row.State != contract.StateRunning {
				t.Fatalf("replica %s", row.State)
			}
			a, ok, err := readCustodyAttempt(v, contract.AttemptRef{Job: child, Attempt: 1})
			if err != nil {
				return err
			}
			want := e.q.attempts[store.AttemptID(a.Ref)]
			if !ok || want == nil || a.PlannedOn != (contract.PlanSample{Session: want.Session, Sequence: e.q.machines[want.Machine].sample.Sequence}) {
				t.Fatal("lost fence")
			}
			a.PlannedOn = contract.PlanSample{}
			gotJSON, err := json.Marshal(a.Attempt)
			if err != nil {
				return err
			}
			wantJSON, err := json.Marshal(want)
			if err != nil {
				return err
			}
			if !bytes.Equal(gotJSON, wantJSON) {
				t.Fatalf("grant %s want %s", gotJSON, wantJSON)
			}
		}
		return nil
	}))
	before := r.data.Current()
	s.SubmissionKey = "no-room"
	s.Needs.CPUCores = 8
	if _, err := e.q.Submit(e.ctx, contract.SubmitRequest{Spec: s, Replicas: true}); err == nil {
		t.Fatal("standalone unexpectedly admitted second set")
	}
	if _, _, err := workerCommand(t, r, command.Replicas, s, 2, 1); err == nil || r.data.Current() != before {
		t.Fatal("partial admission")
	}
}

func TestCommandPreparationDemand(t *testing.T) {
	e := demandOracle(t)
	_, err := e.q.AddExtension(t.Context(), demandBundle(1))
	must(t, err)
	key := e.q.exts[e.q.latestExt["shared"]].Variants[0].Environments["one"].Key
	s := spec()
	s.Extension = "shared"
	job := e.submit(s)
	r, journal, _ := migrateCommands(t, e)
	must(t, journal.Close())
	for i, state := range []string{contract.EnvironmentBuilding, contract.EnvironmentFailed, contract.EnvironmentBuilding, contract.EnvironmentFailed} {
		if i == 2 {
			_, err = e.q.Cancel(e.ctx, job.ID)
			must(t, err)
			jobCommandAt(t, r, command.Request{Op: command.Cancel, First: job.ID}, nil, workerChoices(r, 2, 1))
		}
		c := workerRound(uint64(i + 1))
		c.Environments = map[string]contract.EnvironmentPreparation{key: {State: state, PrepareID: "receipt"}}
		if i == 2 {
			// The previous executor never issued preparation releases. Replaying
			// this same round under its recorded version must keep that result.
			old := planCopy(t, r)
			f := workerChoices(old, 2, 1)
			f.Executor = command.WorkerExecutor
			receipt, _ := jobCommandAt(t, old, command.Request{Op: command.Checkin}, c, f)
			root := old.data.Current()
			must(t, old.data.Read(t.Context(), func(v *paged.View) error {
				reply, err := receipt.checkinReply(v, contract.CheckinBinding{Cluster: "test", Term: 2}, &root)
				if len(reply.ReleasePreparations) > 0 {
					t.Fatal("v2 delivered new release")
				}
				return err
			}))
		}
		local, err := e.q.Checkin(e.ctx, c)
		must(t, err)
		replicated := checkinCommand(t, r, c, 2, 1)
		if local.Needed[key] != "production" || !maps.Equal(local.ReleasePreparations, replicated.ReleasePreparations) || (local.ReleasePreparations[key] == "receipt") != (i >= 2) {
			t.Fatalf("round %d live %v standalone %v replicated %v", i, e.q.neededKeys(false), local.ReleasePreparations, replicated.ReleasePreparations)
		}
	}
}

func TestCommandPlanActiveHistory(t *testing.T) {
	for _, history := range []int{0, 1, 2} {
		t.Run(fmt.Sprint(history), func(t *testing.T) {
			e := demandOracle(t)
			e.q.cfg.Planner = plan.New()
			e.q.cfg.Learn = learn.Build
			round := uint64(0)
			sample := func(reports ...contract.AttemptReport) contract.Checkin {
				round++
				c := workerRound(round)
				c.Sample.Sequence = round
				c.Attempts = reports
				return c
			}
			check := func(c contract.Checkin) contract.CheckinReply {
				reply, err := e.q.Checkin(e.ctx, c)
				must(t, err)
				return reply
			}
			run := func() contract.AttemptRef {
				s := spec("background")
				s.Class = "experiment"
				s.Needs.CPUCores = 8
				s.Preemptible = true
				e.submit(s)
				check(sample())
				must(t, e.q.planPass())
				start := find(check(sample()), contract.ActStart)
				if start == nil {
					t.Fatal("no background grant")
				}
				check(sample(running(start.Ref)))
				return start.Ref
			}
			for range history {
				ref := run()
				must(t, e.complete("worker", "first", ref, true, contract.OutcomeAccepted, nil))
			}
			ref := run()
			s := spec("head")
			s.Class = "production"
			s.Needs.CPUCores = 8
			version := uint16(command.PlanExecutor)
			if history == 1 {
				// The same-tier holder cannot be stopped for age alone.
				s.Class = "experiment"
				version = command.OpeningExecutor
				e.q.cfg.protectOpenings = true
			}
			head := e.submit(s)
			r, j, _ := migrateCommands(t, e)
			must(t, j.Close())
			e.cfg = e.q.cfg
			e.reopen()
			e.q.mu.Lock()
			e.q.planning = true
			e.q.mu.Unlock()
			peer := workerRound(1)
			peer.Machine = "peer"
			peer.Inventory.LogicalCPUs, peer.Sample.FreeCPUs = 1, 1
			if version == command.OpeningExecutor {
				peer.Sample.At = time.Unix(0, workerChoices(r, 2, 1).Arrival).UTC()
				e.clock.Advance(peer.Sample.At.Sub(e.clock.Now()))
				check(peer)
				checkinCommand(t, r, peer, 2, 1)
			}
			c := sample(running(ref))
			c.Sample.At = time.Unix(0, workerChoices(r, 2, 1).Arrival).UTC()
			e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
			check(c)
			checkinCommand(t, r, c, 2, 1)
			e.clock.Advance(time.Unix(0, workerChoices(r, 2, 1).Clock).Sub(e.clock.Now()))
			must(t, e.q.planPass())
			got := replayPlanVersion(t, r, 2, version)
			comparePlans(t, got, e.q.plan)
			if version == command.OpeningExecutor {
				o := got.Openings[head.ID]
				if len(got.Stops) != 0 || o == nil || !slices.Equal(o.Releases, []contract.AttemptRef{ref}) {
					t.Fatalf("missing opening after replay: %+v", got)
				}
				must(t, r.data.Read(t.Context(), func(v *paged.View) error {
					row, err := loadControl(v, head.ID)
					if err == nil && (row.Opening == nil || !slices.Equal(row.Opening.Releases, o.Releases)) {
						t.Fatal("missing durable release set")
					}
					return err
				}))
				// Check in the other worker after publication. Its custody
				// image needs the remote holder, even with no local grants.
				peer.Round++
				f := workerChoices(r, 2, 1)
				f.Executor = version
				peer.Sample.At = time.Unix(0, f.Arrival).UTC()
				in, raw := captureAdmin(t, command.Request{Op: command.Checkin}, peer)
				x, _, err := r.begin(t.Context(), in, bytes.NewReader(raw), f, false)
				must(t, err)
				committed := finishCommand(t, x)
				checkDecision(t, in, raw, committed)
				must(t, x.publish(t.Context(), in, committed))
				if got := replayPlanVersion(t, r, 2, version); got.Openings[head.ID] == nil {
					t.Fatal("remote custody check lost protected opening")
				}
				return
			}
			if len(got.Stops) != 1 || got.Stops[0].Ref != ref || got.Stops[0].For != head.ID {
				t.Fatalf("expected preemption: %+v", got)
			}
			successor := planCopy(t, r)
			reply := checkinCommand(t, successor, sample(running(ref)), 3, 1)
			if stop := find(reply, contract.ActStop); stop == nil || stop.Ref != ref {
				t.Fatal("lost committed stop")
			}
		})
	}
}

func comparePlans(t *testing.T, got, want contract.Plan) {
	t.Helper()
	a, err := json.Marshal(got)
	must(t, err)
	b, err := json.Marshal(want)
	must(t, err)
	for i, stop := range got.Stops {
		if i >= len(want.Stops) || want.Stops[i].Replacement != stop.Replacement {
			t.Fatal("wrong replacement stop")
		}
	}
	if !maps.Equal(got.ReplicaReasons, want.ReplicaReasons) || !bytes.Equal(a, b) {
		t.Fatalf("got %s want %s", a, b)
	}
}

func TestCommandPlanningDevices(t *testing.T) {
	for _, cards := range []int{1, 2} {
		t.Run(fmt.Sprint(cards), func(t *testing.T) {
			e := demandOracle(t)
			e.q.cfg.Planner = plan.New()
			e.q.cfg.Learn = learn.Build
			s := spec("gpu")
			s.Needs.Platform.Required = []string{"cuda"}
			s.Needs.MemoryGB = 4
			e.submit(s)
			r, j, _ := migrateCommands(t, e)
			must(t, j.Close())
			for i, platform := range []string{"xpu", "xpu", "cuda"} {
				c := workerRound(uint64(i + 1))
				c.Sample.Sequence = uint64(100 + i)
				c.Inventory.Kind.Platforms = []string{"cpu", platform}
				c.Inventory.Kind.MemoryLayout = "discrete"
				for d := range cards {
					id := fmt.Sprintf("%s:%d", platform, d)
					c.Inventory.Devices = append(c.Inventory.Devices, contract.Device{ID: id, Platform: platform, MemoryBytes: 24 << 30})
					c.Sample.Pools = append(c.Sample.Pools, contract.Pool{Name: id, CapacityBytes: 24 << 30, FreeBytes: 24 << 30})
				}
				c.Sample.At = time.Unix(0, workerChoices(r, 2, 1).Arrival).UTC()
				e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
				_, err := e.q.Checkin(e.ctx, c)
				must(t, err)
				checkinCommand(t, r, c, 2, 1)
				e.clock.Advance(time.Unix(0, workerChoices(r, 2, 1).Clock).Sub(e.clock.Now()))
				must(t, e.q.planPass())
				got := replayPlan(t, r, 2)
				comparePlans(t, got, e.q.plan)
				if i < 2 && len(e.q.capacitySpells) != cards+1 || i == 2 && len(got.Starts) != 1 {
					t.Fatalf("missing capacity transition %+v", got)
				}
				must(t, r.data.Read(t.Context(), func(v *paged.View) error {
					h, err := readPlan(v, 2)
					if err != nil {
						return err
					}
					if len(h.Spells) != len(e.q.capacitySpells) {
						t.Fatal("spell count")
					}
					for _, m := range h.Spells {
						if m.Since != e.q.capacitySpells[projectSlot{capacitySlot{m.Machine, m.Slot}, m.Project}] {
							t.Fatal("spell start")
						}
					}
					return nil
				}))
			}
		})
	}
}

// A production prewarm can displace a lower-priority builder even when
// cache protection advertises its registered recipe as production.
func TestCommandPrewarmPriority(t *testing.T) {
	for _, class := range []string{"", "experiment", "production"} {
		t.Run("active="+class, func(t *testing.T) {
			e := demandOracle(t)
			e.q.cfg.Planner = plan.New()
			e.q.cfg.Learn = learn.Build
			register := func(n int) string {
				bundle := demandBundle(n)
				bundle.Files["extension.yaml"] = bytes.ReplaceAll(bundle.Files["extension.yaml"], []byte("platform: cpu"), []byte("platform: cuda"))
				_, err := e.q.AddExtension(t.Context(), bundle)
				must(t, err)
				return e.q.exts[e.q.latestExt["shared"]].Variants[0].Environments["one"].Key
			}
			target := register(2)
			active := register(1)
			s := spec()
			s.Extension = "shared@2"
			s.Class = "production"
			e.submit(s)
			if class == "" {
				small := spec("small")
				small.Needs.MemoryGB = 1
				small.Needs.HostMemoryGB = 1
				e.submit(small)
			} else {
				s.Extension = "shared@1"
				s.Class = class
				e.submit(s)
			}
			r, j, _ := migrateCommands(t, e)
			must(t, j.Close())
			c := workerRound(1)
			c.Prewarm, c.PrewarmReceipts = true, true
			c.Inventory.Sandbox = []string{"bwrap"}
			c.SupportsSharedHost = true
			c.Inventory.Kind.Platforms = []string{"cpu", "cuda"}
			c.Inventory.Kind.MemoryLayout = "discrete"
			c.Inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 24 << 30}}
			c.Sample.Pools = append(c.Sample.Pools, contract.Pool{Name: "cuda:0", CapacityBytes: 24 << 30, FreeBytes: 24 << 30})
			c.Sample.Disk = []contract.DiskVolume{{ID: "root", TotalBytes: 100 << 30, FreeBytes: 90 << 30, FloorBytes: 40 << 30}}
			c.Environments = map[string]contract.EnvironmentPreparation{active: {State: contract.EnvironmentBuilding, PrepareID: "active"}}
			c.BuildStaging = map[string]uint64{target: 1 << 30}
			// Keep the inline path for older workers. On the competing
			// grant path, retain unrelated history across snapshot install
			// and recheck the same tree when offering the replacement.
			var root *contract.WorkerVersion
			if class == "" {
				for i := range contract.StagingLeaf + 1 {
					c.BuildStaging[fmt.Sprintf("old-%d", i)] = uint64(i + 1)
				}
				version, err := contract.PublishStaging(c.BuildStaging, stagingUploader(t, r))
				must(t, err)
				root = &version
			}
			check := func() (contract.CheckinReply, contract.CheckinReply) {
				wire := c
				if c.Round == 1 || root != nil {
					bulk := wire.DetachEvidence()
					if root != nil {
						bulk.BuildStaging = nil
						bulk.StagingRoot = root
					}
					body, err := json.Marshal(bulk)
					must(t, err)
					version := contract.VersionOf(body)
					_, _, err = workerCommand(t, r, command.WorkerInventory, bulk, 2, 1)
					must(t, err)
					wire.Evidence = &version
				}
				c.Sample.At = time.Unix(0, workerChoices(r, 2, 1).Arrival).UTC()
				e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
				local, err := e.q.Checkin(e.ctx, c)
				must(t, err)
				wire.Sample = c.Sample
				return local, checkinCommand(t, r, wire, 2, 1)
			}
			local, _ := check()
			if local.Needed[active] != "production" {
				t.Fatal("registration missing")
			}
			clock := workerChoices(r, 2, 1).Clock
			e.clock.Advance(time.Unix(0, clock).Sub(e.clock.Now()))
			must(t, r.data.ReadControl(t.Context(), func(v *paged.View) error {
				live, err := r.planDemand(v, clock)
				if err != nil {
					return err
				}
				if !maps.Equal(live, e.q.neededKeys(false)) || live[active] != class {
					t.Fatalf("live %v", live)
				}
				return nil
			}))
			must(t, e.q.planPass())
			got := replayPlan(t, r, 2)
			comparePlans(t, got, e.q.plan)
			if class == "" {
				if len(got.Starts) != 1 || got.Starts[0].Expected["ram"] == 0 {
					t.Fatalf("missing competing grant: %+v", got.Reasons)
				}
				// A fresh reading now leaves just enough for the smaller
				// grant alone. Its first offer would starve the builder.
				c.Sample.Pools = slices.Clone(c.Sample.Pools)
				c.Sample.Pools[0].FreeBytes = got.Starts[0].Expected["ram"]
			}
			c.Round++
			local, remote := check()
			if class == "" && (find(local, contract.ActStart) != nil || find(remote, contract.ActStart) != nil) {
				t.Fatal("lower-ranked launch consumed the builder's remaining RAM")
			}
			if local.PrepareKey != remote.PrepareKey || (remote.PrepareKey == target) != (class != "production") || !maps.Equal(local.ReleasePreparations, remote.ReleasePreparations) {
				t.Fatalf("prewarm %+v local %q remote %q", got, local.PrepareKey, remote.PrepareKey)
			}
			if class == "production" {
				return
			}
			// Once the released builder exits, the selected recipe must actually
			// receive a new receipt, even with no demand download or echo.
			c.Round++
			c.Environments = nil
			local, remote = check()
			if local.Recipe == nil || remote.Recipe == nil || local.Recipe.Key != target || remote.Recipe.Key != target || remote.PrepareID == "" || local.PrepareID == "" {
				t.Fatal("missing replacement build")
			}
		})
	}
}

func TestCommandPlanningResume(t *testing.T) {
	e := demandOracle(t)
	s := demandSpec(3, 17, 0)
	s.Files[piecePrefix+"p000/input/0000"] = ref(18)
	e.blobs.add(refs(s.Files)...)
	e.submit(s)
	r, j, _ := migrateCommands(t, e)
	must(t, j.Close())
	clock := workerChoices(r, 2, 1).Clock
	must(t, r.data.ReadControl(t.Context(), func(v *paged.View) error {
		version, err := planVersion(v, clock)
		if err != nil {
			return err
		}
		db, err := openDemand(filepath.Join(r.scratch, "plan-demand.db"))
		if err != nil {
			return err
		}
		b := demandBuild{db: db, view: v, clock: clock, liveOnly: true}
		c := demandCursor{After: paged.Key{Space: paged.Demand}}
		c.Manifest.Version = version
		c.Manifest.Digest = contract.DemandDigest(version)
		for c.Phase == 0 || c.Steps < 4 {
			must(t, b.step(&c))
		}
		if c.Sealed {
			t.Fatal("expected interrupted projection")
		}
		return db.Close()
	}))
	must(t, r.data.ReadControl(t.Context(), func(v *paged.View) error {
		live, err := r.planDemand(v, clock)
		if err != nil {
			return err
		}
		if !maps.Equal(live, e.q.neededKeys(false)) {
			t.Fatal("lost live ranges on resume")
		}
		return nil
	}))
	replayPlan(t, r, 2)
	checkPools(t, r)
}

// The paged custody image normally includes only attempts related to the
// reporting worker. A project limit must still include competing grants.
func TestCommandPeerGrantLimit(t *testing.T) {
	e := demandOracle(t)
	e.q.cfg.Planner = plan.New()
	for _, name := range []string{"a", "b"} {
		job := spec(name)
		job.Needs.CPUCores = 8
		e.submit(job)
		c := workerRound(1)
		c.Machine = name
		_, err := e.q.Checkin(t.Context(), c)
		must(t, err)
	}
	must(t, e.q.planPass())
	starts := e.q.plan.Starts
	if len(starts) != 2 || starts[0].Machine == starts[1].Machine {
		t.Fatalf("expected two starts: %+v", starts)
	}
	_, err := e.q.SetPolicy(t.Context(), []byte("version: 1\ntiers:\n  - name: all\n    selectors: [\"*/*\"]\nprojects:\n  p: {max_concurrent: 1}\n"), 0)
	must(t, err)
	r, journal, _ := migrateCommands(t, e)
	must(t, journal.Close())
	for round, i := range []int{1, 0, 1} {
		c := workerRound(uint64(2 + round))
		c.Machine = starts[i].Machine
		c.ControlBytes = contract.ControlBytes
		got := checkinCommand(t, r, c, 2, 1)
		if len(got.Offers) != 1-i {
			t.Fatalf("grant %d: got %d offers", i, len(got.Offers))
		}
		if i == 0 {
			c.Round++
			c.Staged = got.Offers
			start := find(checkinCommand(t, r, c, 2, 1), contract.ActStart)
			if start == nil || start.Permit == nil || start.Ref.Job != starts[0].Job {
				t.Fatalf("earlier grant did not receive its permit: %+v", start)
			}
		}
	}
}

func TestIndexedCommandReplay(t *testing.T) {
	e := newEnv(t)
	for i := range 3 {
		e.checkin(fmt.Sprint(i), "s")
	}
	r, _, _ := migrateCommands(t, e)
	old := planCopy(t, r)
	for round := uint64(1); round <= 3; round++ {
		report := workerRound(round)
		report.Machine, report.Session = "1", "s"
		f := workerChoices(r, 2, 1)
		report.Sample.Sequence = round
		report.Sample.At = time.Unix(0, f.Arrival).UTC()
		f.Executor = command.WriterExecutor
		_, before := jobCommandAt(t, old, command.Request{Op: command.Checkin}, report, f)
		f.Executor = command.IndexedExecutor
		_, after := jobCommandAt(t, r, command.Request{Op: command.Checkin}, report, f)
		if after.Effects != before.Effects || old.data.Current() != r.data.Current() {
			t.Fatal("index changed check-in effects or logical root")
		}
		must(t, r.data.Collect(t.Context()))
	}
	replayPlanVersion(t, r, 2, command.IndexedExecutor)
	replayPlanVersion(t, r, 2, command.WriterExecutor)
	checkPools(t, r)
}
