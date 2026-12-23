package core

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/launch"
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
	return installPlanSnapshot(t, dir)
}

func installPlanSnapshot(t *testing.T, dir string) *executor {
	t.Helper()
	file, err := os.Open(filepath.Join(dir, "snapshot.bin"))
	must(t, err)
	defer file.Close()
	other := testExecutor(t, t.TempDir())
	must(t, other.data.Install(t.Context(), file))
	return other
}

func replayPlan(t *testing.T, r *executor, term uint64) contract.Plan {
	t.Helper()
	return replayPlanAt(t, r, workerChoices(r, term))
}

func replayPlanAt(t *testing.T, r *executor, f command.Facts) contract.Plan {
	t.Helper()
	other := planCopy(t, r)
	in, err := (command.Event{Op: command.Plan}).Input()
	must(t, err)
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
	other = testExecutor(t, dir)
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
		h, err = readPlan(v, f.Term)
		return err
	}))
	return h.Plan
}

// The old command offered Linux even though only the reader was tested.
// Replay must still produce that grant. A fresh plan or first delivery
// after upgrade must leave this save on the Mac that wrote it.
func TestMemberCheckpointCutover(t *testing.T) {
	t.Parallel()
	source := newEnv(t)
	s := spec("orders")
	s.Resumable, s.CheckpointPolicy = true, "local_files"
	s.ResumeCompatibility = &contract.ResumeCompatibility{CheckpointFormat: "json", ResultContract: "orders",
		Targets: []contract.ResumeTarget{{Target: contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}, Environment: "none", ResultCheck: "restore"}}}
	id := source.submit(s).ID
	source.q.mu.Lock()
	err := source.q.tx(func(w *txn) error {
		w.job(id).Checkpoint = &store.Checkpoint{Generation: 1, Marker: ref(1), Files: contract.FileManifest{"generation-1/state": ref(2)},
			Target: contract.ExecutionTarget{OS: "darwin", Arch: "arm64", Platform: "cpu"}}
		return nil
	})
	source.q.mu.Unlock()
	must(t, err)
	r, journal, _ := migrateCommands(t, source)
	must(t, journal.Close())
	c := workerRound(1)
	c.ControlBytes = contract.ControlBytes
	c.Sample.Sequence = c.Round
	c.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
	checkinCommand(t, r, c, 2)
	current := planCopy(t, r)
	if p := replayPlan(t, r, 2); len(p.Starts) != 1 || p.Starts[0].Job != id {
		t.Fatalf("historical plan changed: %+v", p.Reasons)
	}
	f := workerChoices(current, 2)
	f.Placement = command.TestedRestores
	if p := replayPlanAt(t, current, f); len(p.Starts) != 0 {
		t.Error("new plan moved a save from an untested writer")
	}
	source.clock.Advance(time.Unix(0, workerChoices(r, 2).Clock).Sub(source.clock.Now()))
	m := readMember(t, source, planCopy(t, r))
	m.cluster = "test"
	c.Round++
	c.Sample.Sequence, c.Sample.At = c.Round, source.clock.Now()
	reply, err := m.Checkin(t.Context(), c)
	must(t, err)
	if len(reply.Offers) != 0 || find(reply, contract.ActStart) != nil {
		t.Error("offered a pre-upgrade grant from an untested writer")
	}
}

func TestColdRAMAdmissionWithKernelLimit(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	for _, tc := range []struct {
		name                     string
		returned, capped, revoke bool
		starts                   int
		charge, limit            uint64
	}{
		{name: "returned", returned: true, capped: true, starts: 2, charge: 6 * gib, limit: 6 * gib},
		{name: "containment withdrawn", returned: true, capped: true, revoke: true, starts: 2, charge: 6 * gib, limit: 6 * gib},
		{name: "uncontained", returned: true, starts: 1, charge: 16 * gib, limit: 6 * gib},
		{name: "uncapped", returned: true, capped: true, starts: 1, charge: 16 * gib},
		{name: "replicated", capped: true, starts: 1, charge: 16 * gib, limit: 6 * gib},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := testExecutor(t, t.TempDir())
			commandBase(t, e)
			e.returned = tc.returned
			c := workerRound(0)
			c.ControlBytes = contract.ControlBytes
			c.SetupPermits = 4 // leave a third setup available so RAM is the bottleneck
			c.Inventory.Kind.MemoryLayout = "discrete"
			if tc.capped {
				c.Inventory.Containment = "cgroup-v2"
			}
			// The owner reserve leaves 16 GiB and the sample has eight CPUs.
			c.Sample.Pools[0].ReserveBytes = 8 * gib
			c.Sample.Pools[0].FreeBytes = 24 * gib
			report := func() contract.CheckinReply {
				c.Round++
				c.Sample.Sequence = c.Round
				c.Sample.At = time.Unix(0, workerChoices(e, 2).Arrival).UTC()
				return checkinCommand(t, e, c, 2)
			}
			report()
			inv := c.Inventory
			c.Inventory = nil
			for _, cmd := range []string{"first", "second", "third"} {
				s := spec(cmd)
				s.Class, s.Isolation, s.Needs.CPUCores = "production", "sandboxed", 2
				if tc.limit > 0 {
					limit := float64(tc.limit) / gib
					s.MemoryLimitGB = &limit
				}
				jobCommandAt(t, e, command.Request{Op: command.Submit}, s, workerChoices(e, 2))
			}
			report()
			var p contract.Plan
			if !tc.returned {
				p = replayPlan(t, e, 2)
			} else {
				applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
				must(t, e.data.Read(t.Context(), func(v *paged.View) error {
					h, err := readPlan(v, 2)
					p = h.Plan
					return err
				}))
			}
			if len(p.Starts) != tc.starts {
				t.Fatalf("got %d starts, want %d: %+v; reasons: %+v", len(p.Starts), tc.starts, p.Starts, p.Reasons)
			}
			for _, s := range p.Starts {
				source := contract.MemoryCapacity
				if tc.charge == 6*gib {
					source = contract.MemoryHardLimit
				}
				if s.Expected["ram"] != tc.charge || s.MemorySources["ram"] != source {
					t.Fatalf("RAM charge %d from %q, want %d from %q", s.Expected["ram"], s.MemorySources["ram"], tc.charge, source)
				}
			}
			if tc.starts == 2 {
				if !slices.ContainsFunc(slices.Collect(maps.Values(p.Reasons)), func(r contract.Reason) bool {
					return r.Code == contract.ReasonWaitingForRoom && strings.Contains(r.Detail, "4.0 GiB allocatable RAM")
				}) {
					t.Fatalf("third job did not wait for the remaining 4 GiB: %+v", p.Reasons)
				}
			}
			c.Staged = report().Offers
			if len(c.Staged) != tc.starts {
				t.Fatalf("got %d offers, want %d", len(c.Staged), tc.starts)
			}
			for _, pin := range c.Staged {
				payload, err := os.CreateTemp(t.TempDir(), "pin")
				must(t, err)
				must(t, e.streamLaunch(t.Context(), c.Machine, c.Session, c.Ledger, pin, 0, payload))
				h, err := launch.Read(payload, pin, nil)
				must(t, err)
				must(t, payload.Close())
				if h.Launch.MemoryLimit != tc.limit || h.Launch.Expected["ram"] != tc.charge {
					t.Fatalf("launch cap %d, RAM charge %d", h.Launch.MemoryLimit, h.Launch.Expected["ram"])
				}
			}
			if tc.revoke {
				inv.Containment = "none"
				c.Inventory = inv
				if reply := report(); len(reply.Offers) != 0 || find(reply, contract.ActStart) != nil {
					t.Fatalf("delivered grants after containment disappeared: %+v", reply)
				}
				for _, start := range p.Starts {
					must(t, e.data.Read(t.Context(), func(v *paged.View) error {
						j, err := loadControl(v, start.Job)
						if err != nil {
							return err
						}
						page, err := (queueView{pin: v}).ledger(start.Job, j.Queued, 0, -1, 10)
						if err != nil {
							return err
						}
						if last := page.Entries[len(page.Entries)-1]; !strings.Contains(last.Reason, "RAM limit") {
							t.Fatalf("missing withdrawal reason: %+v", last)
						}
						return nil
					}))
				}
				return
			}
			permits := 0
			for _, d := range report().Directives {
				if d.Action == contract.ActStart && d.Permit != nil && int(d.Permit.Ordinal) < len(c.Staged) &&
					d.Permit.Digest == c.Staged[d.Permit.Ordinal].Digest {
					permits++
				}
			}
			if permits != tc.starts {
				t.Fatalf("got %d bound permits, want %d", permits, tc.starts)
			}
		})
	}
}

func TestReplicatedExitedAttemptReplay(t *testing.T) {
	t.Parallel()
	// Result facts recorded with the pre-refill executor at 25f0564a3.
	for _, event := range []struct {
		name                    string
		op                      command.Op
		steps                   uint64
		semantic, effects, root string
	}{
		{"plan", command.Plan, 15, "7bc626c8ebf60ac8ddaa47148b6cf1a72fb56296d49d2eb192234b04d41e16d4", "34015918317c780cc51de5940f57ebe0db3a1161915f5875745572ed33753901", "2663249707e69b3735672da649ae812a928848c1cab032f7c56a419ebccfd612"},
		{"checkin", command.Checkin, 34, "2755baf518bc3b48ee5c8e593ab6ce2869625b4a0d4042b229759af863bf3469", "4127912cc21d86fbaad9ec8795e416ad0200d6b580f478ef620fe67633d3f91d", "5272ef26c09b9df5d224c79d99037fb2ee1353e7ba77af4768c5b59bb86faf98"},
		{name: "replicas", op: command.Replicas},
	} {
		t.Run(event.name, func(t *testing.T) {
			op := event.op
			e := testExecutor(t, t.TempDir())
			commandBase(t, e)
			ctx := t.Context()
			c := workerRound(0)
			c.ControlBytes = contract.ControlBytes
			report := func() contract.CheckinReply {
				c.Round++
				c.Sample.Sequence = c.Round
				c.Sample.At = time.Unix(0, workerChoices(e, 2).Arrival).UTC()
				return checkinCommand(t, e, c, 2)
			}
			report()
			c.Inventory = nil
			submit := func(name string, memory float64) {
				s := spec(name)
				s.Needs.HostMemoryGB = memory
				jobCommandAt(t, e, command.Request{Op: command.Submit}, s, workerChoices(e, 2))
			}
			tick := func() {
				applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
			}
			submit("first", 20)
			tick()
			c.Staged = report().Offers
			start := find(report(), contract.ActStart)
			if start == nil || start.Permit == nil {
				t.Fatal("missing initial permit")
			}
			c.Staged = nil
			started := time.Unix(0, workerChoices(e, 2).Arrival).UTC()
			c.Attempts = []contract.AttemptReport{{Ref: start.Ref, Phase: contract.PhaseRunning, Started: true, StartedAt: &started}}
			report()

			if op != command.Replicas {
				submit("next", 10)
			}
			if op == command.Checkin {
				// The grant fits the previous reading, before other RAM use
				// reduces free memory by 5 GiB.
				tick()
				c.Staged = report().Offers
				if len(c.Staged) != 1 {
					t.Fatal("missing staged replacement")
				}
			}
			c.Attempts[0].Phase = contract.PhaseExited
			c.Sample.Pools[0].FreeBytes = 25 << 30
			if op != command.Checkin {
				report()
			}
			var in command.Input
			var raw []byte
			switch op {
			case command.Plan:
				var err error
				in, err = (command.Event{Op: command.Plan}).Input()
				must(t, err)
			case command.Checkin:
				c.Round++
				c.Sample.Sequence = c.Round
				c.Sample.At = time.Unix(0, workerChoices(e, 2).Arrival).UTC()
				in, raw = captureAdmin(t, command.Request{Op: op}, c)
			case command.Replicas:
				s := spec("replica")
				s.Class, s.SubmissionKey, s.Preemptible = "interactive", "replica", true
				s.Needs.HostMemoryGB = 10
				s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "one"}}}
				in, raw = captureAdmin(t, command.Request{Op: op}, s)
			}
			f := workerChoices(e, 2)
			src := func() *io.SectionReader { return io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw))) }
			other := planCopy(t, e)
			if op == command.Replicas {
				// Before activation, an infeasible replica set is refused
				// before it can become a committed event.
				x, _, err := other.begin(ctx, in, src(), f, false)
				must(t, err)
				if _, err := x.finishPrivate(ctx); code(err) != "model_not_loaded" {
					t.Fatalf("legacy replica admission: %v", err)
				}
			} else {
				hash := func(s string) [32]byte {
					b, err := hex.DecodeString(s)
					must(t, err)
					return [32]byte(b)
				}
				old := f
				old.Steps, old.Semantic, old.Effects, old.ResultRoot = event.steps, hash(event.semantic), hash(event.effects), hash(event.root)
				seal, err := other.replayCommand(ctx, in, src(), old)
				must(t, err)
				if seal.Root.Digest != old.ResultRoot {
					t.Fatalf("replayed root %x, want %x", seal.Root.Digest, old.ResultRoot)
				}
			}

			e.returned = true
			x, _, err := e.begin(ctx, in, bytes.NewReader(raw), f, false)
			must(t, err)
			committed := finishCommand(t, x)
			must(t, x.publish(ctx, in, committed))
			switch op {
			case command.Plan:
				if len(x.request.planning.plan.Starts) != 1 {
					t.Fatal("returned plan withheld the available room")
				}
			case command.Checkin:
				must(t, e.data.Read(ctx, func(v *paged.View) error {
					reply, err := x.receipt.checkinReply(v, contract.CheckinBinding{Cluster: "test", Term: f.Term}, &x.seal.Root)
					if err == nil {
						if d := find(reply, contract.ActStart); d == nil || d.Permit == nil {
							t.Fatal("returned check-in withheld the start permit")
						}
					}
					return err
				}))
			case command.Replicas:
				if x.request.planning.write == nil || len(x.request.planning.write.attempts) != 1 {
					t.Fatal("returned replica admission withheld the available room")
				}
			}
		})
	}
}

func TestPlanReplacement(t *testing.T) {
	t.Parallel()
	r, _, _ := migrateCommands(t, newEnv(t))
	submit := func(key string) string {
		spec := spec(key)
		spec.SubmissionKey = key
		got, _ := jobCommandAt(t, r, command.Request{Op: command.Submit}, spec, workerChoices(r, 2))
		var id string
		must(t, json.Unmarshal(got.Result, &id))
		return id
	}
	old := submit("old")
	jobCommandAt(t, r, command.Request{Op: command.Cancel, First: old}, nil, workerChoices(r, 2))
	must(t, r.data.Read(t.Context(), r.finished.refresh))
	event := command.Event{Op: command.Prune, Phase: pruneDetached, Cutoff: t0.Add(time.Hour).UnixNano()}
	for {
		got := applyEvent(t, r, event, workerChoices(r, 2))
		var out pruneResult
		must(t, json.Unmarshal(got.Result, &out))
		if out.Next == 0 {
			break
		}
		event.Ordinal = out.Next
	}
	id := submit("new")
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		key, err := store.PagedData(v, store.Jobs, id)
		if err != nil || store.RowNumber(key) != 1 {
			t.Fatalf("replacement did not reuse row: %v %v", key, err)
		}
		q, _, _, err := r.planImage(v, workerChoices(r, 2))
		if err == nil && q.jobs[id] == nil {
			t.Fatal("replacement missing from plan")
		}
		return err
	}))
	replayPlan(t, r, 2)
}

func diskHeartbeat(round uint64) contract.Checkin {
	c := workerRound(round)
	c.Sample.DiskAt = t0.Add(time.Duration(round) * time.Millisecond)
	c.Sample.Disk = []contract.DiskVolume{{
		ID: "work", StateRoot: true, CacheRoot: true, TotalBytes: 100 << 30, FreeBytes: 50 << 30,
	}}
	return c
}

// The order uses the admitted root even if only a heartbeat changed.
// Replay on a cold follower must agree with the refreshed decision.
func TestPlanHeartbeat(t *testing.T) {
	t.Parallel()
	env := newEnv(t)
	_, err := env.q.db.Write(func(tx *store.Tx) error {
		return tx.PutJob(&store.Job{ID: "queued", State: contract.StateQueued, Spec: spec("work"), Revision: 1, Queued: t0, WaitingSince: t0})
	})
	must(t, err)
	e, _, _ := migrateCommands(t, env)
	in, err := (command.Event{Op: command.Plan}).Input()
	must(t, err)
	for i := range 5 {
		checkinCommand(t, e, diskHeartbeat(uint64(2*i+1)), 2)
		f := workerChoices(e, 2)
		c := diskHeartbeat(uint64(2*i + 2))
		c.Sample.Sequence = c.Round
		c.Sample.At = time.Unix(0, f.Clock).UTC()
		if i == 3 {
			c.Sample.FreeCPUs--
		}
		if i == 4 {
			c.Sample.Disk[0].FreeBytes--
		}
		checkinCommand(t, e, c, 2)
		other := planCopy(t, e)
		admitted := workerChoices(e, 2)
		admitted.Clock, admitted.Seed = f.Clock, f.Seed
		x, _, err := e.begin(t.Context(), in, bytes.NewReader(nil), admitted, false)
		must(t, err)
		committed := finishCommand(t, x)
		must(t, x.publish(t.Context(), in, committed))
		replay, _, err := other.begin(t.Context(), in, bytes.NewReader(nil), committed, true)
		must(t, err)
		finishCommand(t, replay)
		must(t, replay.publish(t.Context(), in, committed))
		if other.data.Current() != e.data.Current() {
			t.Fatal("heartbeat plan diverged from replay")
		}
	}
}

func TestPlanObservationsPinnedPrefix(t *testing.T) {
	t.Parallel()
	e := testExecutor(t, t.TempDir())
	commandBase(t, e)
	ctx := t.Context()
	add := func(machine string) {
		base := e.data.Current()
		next := base.Position
		next.Index++
		next.Sequence++
		must(t, e.data.Update(ctx, base, next, func(b *paged.Batch) error {
			_, err := store.EditPaged(b, next.Sequence, 1, &paged.Cursor{}, func(tx *store.PagedTx) (bool, error) {
				if err := writeRow(tx, store.Settings, custodyModelVersion, true); err != nil {
					return false, err
				}
				return true, appendPaged(tx, store.Observations, contract.Observation{Machine: machine}, int64(1))
			})
			return err
		}))
	}
	read := func(v *paged.View, want ...string) {
		q := new(Queue)
		_, err := e.readObservations(v, q, true)
		must(t, err)
		var got []string
		for _, o := range q.obs {
			got = append(got, o.Machine)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("observations %v, want %v", got, want)
		}
	}
	add("first")
	must(t, e.data.Read(ctx, func(old *paged.View) error {
		read(old, "first")
		add("next")
		must(t, e.data.ReadControl(ctx, func(v *paged.View) error {
			read(v, "first", "next")
			return nil
		}))
		read(old, "first")
		if prefix := e.observations.Load(); prefix == nil || len(prefix.rows) != 2 {
			t.Fatal("older reader replaced committed prefix")
		}
		return nil
	}))
}

func TestCommandReferencePlacement(t *testing.T) {
	t.Parallel()
	r := testExecutor(t, t.TempDir())
	commandBase(t, r)
	c := workerRound(0)
	c.Inventory.Tools = []string{"cc", "nvcc"}
	c.Inventory.ToolVersions = map[string]string{"cc": "first", "nvcc": "other"}
	c.ControlBytes = contract.ControlBytes
	report := func() contract.CheckinReply {
		c.Round++
		c.Sample.Sequence = c.Round
		c.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
		return checkinCommand(t, r, c, 2)
	}
	report()
	s := spec("measure")
	s.Needs.Tools = []string{"cc"}
	s.Files = contract.FileManifest{".myce-source.tar": ref(2)}
	s.Outputs = map[string]string{"result": "results"}
	s.Reference = contract.FileManifest{"result": ref(3)}
	submit := func() contract.Plan {
		_, _, err := workerCommand(t, r, command.Submit, s, 2)
		must(t, err)
		report()
		return replayPlan(t, r, 2)
	}
	if p := submit(); len(p.Starts) != 1 {
		t.Fatalf("missing initial grant: %+v", p.Reasons)
	}
	c.Staged = report().Offers
	start := find(report(), contract.ActStart)
	if start == nil {
		t.Fatal("missing launch permit")
	}
	c.Staged = nil
	result := contract.AttemptResult{Ref: start.Ref, Machine: c.Machine, Session: c.Session,
		Success: true, Released: true, Outputs: s.Reference}
	_, _, err := workerCommand(t, r, command.Complete, result, 2)
	must(t, err)
	// The client resolves again immediately after the terminal reply,
	// including on a new leader with no warm planner projection.
	resolve := func(want string) {
		t.Helper()
		clock := contract.NewFakeClock(time.Unix(0, workerChoices(r, 2).Clock))
		view, err := readMember(t, &env{clock: clock}, r).View(t.Context())
		must(t, err)
		data, err := json.Marshal(map[string]contract.Spec{"spec": s})
		must(t, err)
		out, err := environment.Resolve(t.Context(), data, view)
		must(t, err)
		targets := out.(environment.ResolveReport).Targets
		if len(targets) != 1 || targets[0].Comparison != want {
			t.Fatalf("resolve after a committed comparison: want %s, got %+v", want, targets)
		}
	}
	resolve("matched")
	r = planCopy(t, r)
	resolve("matched")
	s.VerifiedOnly = true
	c.Inventory.ToolVersions = map[string]string{"cc": "changed", "nvcc": "other"}
	if p := submit(); len(p.Starts) != 0 {
		t.Fatal("replacement compiler inherited a comparison")
	}
	resolve("unverified")
	c.Inventory.ToolVersions = map[string]string{"cc": "first", "nvcc": "changed"}
	report()
	if p := replayPlan(t, r, 2); len(p.Starts) != 1 {
		t.Fatalf("unrelated tool change lost reference evidence on restored member: %+v", p.Reasons)
	}
	resolve("matched")
	c.Staged = report().Offers
	next := find(report(), contract.ActStart)
	if next == nil {
		t.Fatal("missing verified launch permit")
	}
	c.Staged = nil
	c.Attempts = []contract.AttemptReport{running(next.Ref)}
	c.Inventory.ToolVersions = map[string]string{"cc": "temporary", "nvcc": "changed"}
	report()
	r = planCopy(t, r)
	c.Inventory.ToolVersions = map[string]string{"cc": "first", "nvcc": "changed"}
	report()
	result.Ref = next.Ref
	_, _, err = workerCommand(t, r, command.Complete, result, 2)
	must(t, err)
	c.Attempts = nil
	if p := submit(); len(p.Starts) != 0 {
		t.Fatalf("member forgot the tool change across a restart: %+v", p.Starts)
	}
	resolve("unverified")
}

// Arm both queue implementations before the same decision. A disconnected
// wait might finish after the replacement is already listening.
func watchHints(t *testing.T, hints contract.CheckinHints, c contract.Checkin) func(int) {
	t.Helper()
	id := contract.WorkerSession{Machine: c.Machine, Session: c.Session}
	_, disconnected := hints.WatchCheckin(id)
	ready, stop := hints.WatchCheckin(id)
	disconnected()
	t.Cleanup(stop)
	id.Session += "-retired"
	stale, retire := hints.WatchCheckin(id)
	t.Cleanup(retire)
	return func(want int) {
		t.Helper()
		if len(ready) != want || len(stale) != 0 {
			t.Fatalf("%T check-in hints current=%d (want %d) retired=%d", hints, len(ready), want, len(stale))
		}
		if want == 1 {
			<-ready
		}
	}
}

func TestCommandPlanning(t *testing.T) {
	t.Parallel()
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
			f := workerChoices(r, 2)
			c.Sample.At = time.Unix(0, f.Arrival).UTC()
			e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
			_, err := e.q.Checkin(e.ctx, c)
			must(t, err)
			checkinCommand(t, r, c, 2)
			must(t, r.primePlanner(t.Context(), 2))
			f = workerChoices(r, 2)
			e.clock.Advance(time.Unix(0, f.Clock).Sub(e.clock.Now()))
			standalone := watchHints(t, e.q, c)
			member := watchHints(t, &Member{exec: r}, c)
			must(t, e.q.planPass())
			got := replayPlan(t, r, 2)
			standalone(1)
			member(1)
			want := e.q.plan
			comparePlans(t, got, want)
			if len(got.Starts) != 1 {
				t.Fatalf("expected one setup permit, got %d starts", len(got.Starts))
			}
			must(t, r.data.Read(t.Context(), func(v *paged.View) error {
				live, err := r.planDemand(v)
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
	t.Parallel()
	e := demandOracle(t)
	e.q.cfg.Planner = plan.New()
	e.q.cfg.Learn = learn.Build
	r, journal, _ := migrateCommands(t, e)
	must(t, journal.Close())
	for i, name := range []string{"worker", "second"} {
		c := workerRound(1)
		c.Machine = name
		c.Sample.Sequence = uint64(33 + i)
		c.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
		e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
		_, err := e.q.Checkin(e.ctx, c)
		must(t, err)
		checkinCommand(t, r, c, 2)
	}
	s := demandSpec(2, 2, 0)
	e.blobs.add(refs(s.Files)...)
	s.Class = "interactive"
	s.Preemptible = true
	s.SubmissionKey = "replicas"
	s.Needs.CPUCores = 2
	choices := workerChoices(r, 2)
	choices.Clock -= int64(900 * time.Millisecond)
	choices.Arrival = choices.Clock
	e.clock.Advance(time.Unix(0, choices.Clock).Sub(e.clock.Now()))
	a := foldSubmission(contract.SubmitRequest{Spec: s, Replicas: true})
	must(t, e.q.prepareSubmission(e.ctx, a))
	// The planner breaks ties by ID. Freeze the same IDs in both inputs.
	a.jobs = prepareJobsWithIDs(a.spec, a.fp, "", func(i int) string { return derivedID(choices.Seed, "job", uint64(i)) })
	must(t, r.primePlanner(t.Context(), 2))
	standalone := watchHints(t, e.q, workerRound(1))
	member := watchHints(t, &Member{exec: r}, workerRound(1))
	e.q.lockForPlan()
	_, err := e.q.local().admit(a, nil)
	e.q.mu.Unlock()
	must(t, err)
	other := planCopy(t, r)
	req := command.Request{Op: command.Replicas}
	receipt, facts := jobCommandAt(t, r, req, s, choices)
	standalone(1)
	member(1)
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
	if _, _, err := workerCommand(t, r, command.Replicas, s, 2); err == nil || r.data.Current() != before {
		t.Fatal("partial admission")
	}
}

func TestCommandPreparationDemand(t *testing.T) {
	t.Parallel()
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
			jobCommandAt(t, r, command.Request{Op: command.Cancel, First: job.ID}, nil, workerChoices(r, 2))
		}
		c := workerRound(uint64(i + 1))
		c.Environments = map[string]contract.EnvironmentPreparation{key: {State: state, PrepareID: "receipt"}}
		local, err := e.q.Checkin(e.ctx, c)
		must(t, err)
		replicated := checkinCommand(t, r, c, 2)
		if local.Needed[key] != "production" || !maps.Equal(local.ReleasePreparations, replicated.ReleasePreparations) || (local.ReleasePreparations[key] == "receipt") != (i >= 2) {
			t.Fatalf("round %d live %v standalone %v replicated %v", i, e.q.neededKeys(false), local.ReleasePreparations, replicated.ReleasePreparations)
		}
	}
}

func isolatedStagingSpec(t *testing.T) contract.Spec {
	t.Helper()
	s := spec("fixture")
	s.Environment = contract.Environment{Backend: "uv", LockFile: "uv.lock", Python: "3.12", Files: map[string][]byte{}}
	for _, name := range []string{"pyproject.toml", "uv.lock"} {
		raw, err := os.ReadFile(filepath.Join("..", "env", "testdata", "uv-locks", "registry", name))
		must(t, err)
		s.Environment.Files[name] = raw
	}
	lock := string(s.Environment.Files["uv.lock"])
	lock = strings.Replace(lock, "size = 25901", "size = 178956970", 1)
	const root = "\n\n[[package]]\nname = \"environment-fixture\""
	const wheel = `wheels = [{ url = "https://example.org/docopt-0.6.2-py3-none-win_amd64.whl", hash = "sha256:49b3a825280bd66b3aa83585ef59c4a8c82f2c8a522dbe754a8bc8d08c85c491", size = 1431655765 }]`
	s.Environment.Files["uv.lock"] = []byte(strings.Replace(lock, root, "\n"+wheel+root, 1))
	return s
}

func TestReturnedPrewarmDeliversTargetStagingFromWorkerPlan(t *testing.T) {
	t.Parallel()
	const gib = 1 << 30
	e := testExecutor(t, t.TempDir())
	commandBase(t, e)
	e.returned = true
	c := workerRound(0)
	c.Prewarm, c.PrewarmReceipts = true, true
	c.Inventory.Kind.OS, c.Inventory.Kind.Arch = "darwin", "arm64"
	c.Inventory.WheelImages, c.Inventory.IsolatedEnvironmentBuilds = true, "ready"
	c.Sample.Disk = []contract.DiskVolume{{ID: "root", StateRoot: true, CacheRoot: true,
		TotalBytes: 256 * gib, FreeBytes: 48 * gib, RoomBytes: 8 * gib, LentBytes: 216 * gib}}
	report := func() contract.CheckinReply {
		t.Helper()
		c.Round++
		c.Sample.Sequence++
		c.Sample.At = time.Unix(0, workerChoices(e, 2).Arrival).UTC()
		c.Sample.DiskAt = c.Sample.At
		return checkinCommand(t, e, c, 2)
	}
	report()
	s := isolatedStagingSpec(t)
	jobCommandAt(t, e, command.Request{Op: command.Submit}, s, workerChoices(e, 2))
	report()
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	if reply := report(); reply.Recipe != nil {
		t.Fatalf("ready worker without recovery support got a %d MiB staging estimate", reply.Recipe.IsolatedStagingBytes(0)>>20)
	}
	c.Inventory.TargetedIsolatedStaging = true
	report()
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	var persisted planHistory
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		return readJSON(v, workerKey(workerPlan, c.Machine), &persisted)
	}))
	recipe := persisted.Plan.Prewarm[c.Machine]
	stage := persisted.Plan.PrewarmDemand[c.Machine].Stage
	if recipe == nil || stage == nil || recipe.BuildDisk(nil) != 2*gib {
		t.Fatalf("planner did not select a 2 GiB build: %+v", persisted.Plan)
	}
	c.Sample.Disk[0].RoomBytes = gib
	if reply := report(); reply.PrepareID != "" {
		t.Fatalf("delivery ignored the worker's reduced disk room: %q", reply.PrepareID)
	}
	c.PreviousSession, c.Session = c.Session, "replacement"
	inv := c.Inventory
	c.Inventory = nil
	c.Sample.Disk[0].RoomBytes = 12 * gib
	if reply := report(); reply.Recipe != nil || reply.PrepareID != "" {
		t.Fatalf("replacement inherited target staging support before publishing inventory: %+v", reply.Recipe)
	}
	c.PreviousSession = ""
	c.Inventory = inv
	c.Sample.Disk[0].RoomBytes = 8 * gib
	reply := report()
	if reply.PrepareID == "" || reply.Recipe == nil || reply.Recipe.Key != recipe.Key || reply.Recipe.BuildDisk(nil) != 2*gib {
		selected := stage.VariantForInventory(stage.Variants[0], *c.Inventory)
		t.Fatalf("persisted check-in did not deliver %s: staging needs %d bytes, available %d bytes, receipt %q",
			recipe.Key, selected.Environment.BuildDisk(nil), c.Sample.Disk[0].RoomBytes, reply.PrepareID)
	}
	if full := reply.Recipe.AllPlatformStagingEstimate; full == 0 || reply.Recipe.IsolatedStagingBytes(full) != 5*gib {
		t.Fatalf("delivery dropped the all-platform recovery estimate: %d", full)
	}
	t.Log("persisted check-in delivered the 2 GiB reservation with 8 GiB room and withheld it with 1 GiB")

	c.PreviousSession, c.Session = c.Session, "older-binary"
	c.Inventory.TargetedIsolatedStaging = false
	c.Sample.Disk[0].RoomBytes = 12 * gib
	if stale := report(); stale.Recipe != nil {
		t.Fatalf("older binary received the predecessor's target staging estimate: %+v", stale.Recipe)
	}
	c.PreviousSession = ""
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	full := report()
	if full.Recipe == nil || full.Recipe.Key != recipe.Key || full.Recipe.BuildDisk(nil) != 10*gib ||
		full.Recipe.AllPlatformStagingEstimate != 0 {
		t.Fatalf("older binary did not receive the same image at the 10 GiB reservation: %+v", full.Recipe)
	}

	// The sole queued build has no live grant or protected opening to
	// bring its staging key into the worker's delivery snapshot.
	c.PreviousSession, c.Session = c.Session, "measured"
	c.Sample.Disk[0].RoomBytes = 8 * gib
	upload := stagingUploader(t, e)
	stagingRoot, err := contract.PublishStaging(map[string]uint64{recipe.Key: 3 * gib}, upload)
	must(t, err)
	bulk := c.DetachEvidence()
	bulk.StagingRoot = &stagingRoot
	raw, err := json.Marshal(bulk)
	must(t, err)
	version, err := upload(raw)
	must(t, err)
	c.Evidence = &version
	report()
	c.PreviousSession = ""
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	measured := report()
	if measured.Recipe == nil || measured.Recipe.Key != recipe.Key || measured.PrepareID == "" {
		t.Fatalf("delivery lost the measured 6 GiB reservation: %+v", measured.Recipe)
	}
	// Restart after publication but before delivery. The contact-only
	// round while uploading the inventory must not lose the timing.
	c.PreviousSession, c.Session = c.Session, "after-publication"
	c.Incomplete, c.LedgerComplete, c.Evidence = true, false, nil
	report()
	applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	c.Incomplete, c.LedgerComplete, c.Evidence = false, true, &version
	// Both successful check-ins refer to the same installer, even when
	// its detached report survives a lost reply and a second plan.
	elapsed := 17 * time.Second
	bulk.Session = c.Session
	bulk.Ready = []string{recipe.Key}
	bulk.Environments = map[string]contract.EnvironmentPreparation{recipe.Key: {
		State: contract.EnvironmentReady, PrepareID: measured.PrepareID, BuildElapsed: &elapsed,
	}}
	raw, err = json.Marshal(bulk)
	must(t, err)
	version, err = upload(raw)
	must(t, err)
	for range 2 {
		report()
		applyEvent(t, e, command.Event{Op: command.Plan}, workerChoices(e, 2))
	}
	must(t, e.data.Read(t.Context(), func(v *paged.View) error {
		q := new(Queue)
		_, err := e.readObservations(v, q, true)
		must(t, err)
		if len(q.obs) != 1 || q.obs[0].BuildRecipe != recipe.Key || q.obs[0].Machine != c.Machine ||
			q.obs[0].Fingerprint != inv.Fingerprint || q.obs[0].Setup != elapsed || q.obs[0].Job != "" {
			t.Fatalf("expected one completed build and no payload timing, got %+v", q.obs)
		}
		return nil
	}))
}

func TestCommandPlanActiveHistory(t *testing.T) {
	t.Parallel()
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
				if history == 1 {
					s.Needs.CPUCores, s.Needs.MemoryGB = 6, 4
				}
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

			if history == 1 {
				// The same-tier holder cannot be stopped for age alone.
				s.Class = "experiment"
				s.Needs.CPUCores, s.Needs.MemoryGB = 6, 4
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
			if history == 1 {
				peer.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
				e.clock.Advance(peer.Sample.At.Sub(e.clock.Now()))
				check(peer)
				checkinCommand(t, r, peer, 2)
			}
			c := sample(running(ref))
			c.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
			e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
			check(c)
			checkinCommand(t, r, c, 2)
			e.clock.Advance(time.Unix(0, workerChoices(r, 2).Clock).Sub(e.clock.Now()))
			must(t, e.q.planPass())
			got := replayPlan(t, r, 2)
			comparePlans(t, got, e.q.plan)
			if history == 1 {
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
				f := workerChoices(r, 2)
				peer.Sample.At = time.Unix(0, f.Arrival).UTC()
				in, raw := captureAdmin(t, command.Request{Op: command.Checkin}, peer)
				x, _, err := r.begin(t.Context(), in, bytes.NewReader(raw), f, false)
				must(t, err)
				committed := finishCommand(t, x)
				checkDecision(t, in, raw, committed)
				must(t, x.publish(t.Context(), in, committed))
				if got := replayPlan(t, r, 2); got.Openings[head.ID] == nil {
					t.Fatal("remote custody check lost protected opening")
				}
				// While the holder's changed evidence is in flight, its
				// rounds omit the attempt list. The machine stays placeable
				// and the head keeps its opening, and nothing is released by
				// omission (12-14: every flip rebuilt the openings). As in
				// production, the last complete round's evidence was
				// uploaded on its own, so planning restores it by pointer.
				full := c
				round++
				full.Round = round
				bulk := full.DetachEvidence()
				raw, err = json.Marshal(bulk)
				must(t, err)
				version := contract.VersionOf(raw)
				if _, _, err := workerCommand(t, r, command.WorkerInventory, bulk, 2); err != nil {
					t.Fatal(err)
				}
				full.Evidence = &version
				full.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
				checkinCommand(t, r, full, 2)
				if again := replayPlan(t, r, 2); again.Openings[head.ID] == nil || again.Openings[head.ID].Generation != o.Generation {
					t.Fatalf("uploaded evidence rebuilt the opening: %+v", again.Openings)
				}
				backfill := spec("disjoint")
				backfill.Class, backfill.Needs.CPUCores, backfill.Needs.MemoryGB = "experiment", 2, 4
				event, _ := jobCommandAt(t, r, command.Request{Op: command.Submit}, backfill, workerChoices(r, 2))
				var disjoint string
				must(t, json.Unmarshal(event.Result, &disjoint))
				for i := range 3 {
					pending := c
					pending.Round = round + 1
					round++
					pending.DetachEvidence()
					pending.Incomplete, pending.LedgerComplete = true, false
					pending.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
					if reply := checkinCommand(t, r, pending, 2); len(reply.ReleaseAcks)+len(reply.Directives)+len(reply.Stale) != 0 {
						t.Fatalf("incomplete round changed custody: %+v", reply)
					}
					again := replayPlan(t, r, 2)
					if i == 0 && !slices.ContainsFunc(again.Starts, func(st contract.Start) bool {
						return st.Job == disjoint && st.Machine == c.Machine && slices.Contains(st.AfterOpenings, head.ID)
					}) {
						t.Fatalf("incomplete round withheld disjoint room: %+v", again)
					}
					kept := again.Openings[head.ID]
					if kept == nil || kept.Generation != o.Generation || !kept.Since.Equal(o.Since) || len(again.Stops) != 0 {
						t.Fatalf("incomplete round rebuilt the opening: %+v", again.Openings)
					}
					if why := again.Reasons[head.ID]; why.Code == contract.ReasonCustodyUnconfirmed || why.Code == contract.ReasonMemoryReading {
						t.Fatalf("incomplete round withheld the machine: %+v", why)
					}
				}
				must(t, r.data.Read(t.Context(), func(v *paged.View) error {
					var grant store.PagedAttempt
					if _, err := pagedRow(v, store.Attempts, store.AttemptID(ref), &grant); err != nil || !grant.Live() {
						t.Fatalf("incomplete rounds retired the holder: %+v %v", grant, err)
					}
					first := contract.AttemptRef{Job: disjoint, Attempt: 1}
					if _, err := pagedRow(v, store.Attempts, store.AttemptID(first), &grant); err != nil || !grant.Live() || !grant.Unsent {
						t.Fatalf("incomplete rounds replaced an unsent grant: %+v %v", grant, err)
					}
					return nil
				}))
				return
			}
			if len(got.Stops) != 1 || got.Stops[0].Ref != ref || got.Stops[0].For != head.ID {
				t.Fatalf("expected preemption: %+v", got)
			}
			successor := planCopy(t, r)
			reply := checkinCommand(t, successor, sample(running(ref)), 3)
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
	t.Parallel()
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
				c.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
				e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
				_, err := e.q.Checkin(e.ctx, c)
				must(t, err)
				checkinCommand(t, r, c, 2)
				e.clock.Advance(time.Unix(0, workerChoices(r, 2).Clock).Sub(e.clock.Now()))
				must(t, e.q.planPass())
				got := replayPlan(t, r, 2)
				comparePlans(t, got, e.q.plan)
				// The project's CPU and card spells, and each card's reason.
				if i < 2 && len(e.q.capacitySpells) != 2*cards+1 || i == 2 && len(got.Starts) != 1 {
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
						if m.Since != e.q.capacitySpells[projectSlot{capacitySlot{m.Machine, m.Slot}, m.Project, m.Cause}] {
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
	t.Parallel()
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
			s.Class, s.JobPriority = "production", "urgent"
			e.submit(s)
			if class == "" {
				small := spec("small")
				small.Needs.MemoryGB = 1
				small.Needs.HostMemoryGB = 1
				e.submit(small)
			} else {
				s.Extension = "shared@1"
				s.Class, s.JobPriority = class, "normal"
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
			c.Sample.Disk = []contract.DiskVolume{{ID: "root", TotalBytes: 100 << 30, FreeBytes: 90 << 30, RoomBytes: 50 << 30, LentBytes: 60 << 30}}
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
					_, _, err = workerCommand(t, r, command.WorkerInventory, bulk, 2)
					must(t, err)
					wire.Evidence = &version
				}
				c.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
				e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
				local, err := e.q.Checkin(e.ctx, c)
				must(t, err)
				wire.Sample = c.Sample
				return local, checkinCommand(t, r, wire, 2)
			}
			local, _ := check()
			if root != nil {
				must(t, r.primePlanner(t.Context(), 2))
			}
			if local.Needed[active] != "production" {
				t.Fatal("registration missing")
			}
			clock := workerChoices(r, 2).Clock
			e.clock.Advance(time.Unix(0, clock).Sub(e.clock.Now()))
			must(t, r.data.ReadControl(t.Context(), func(v *paged.View) error {
				live, err := r.planDemand(v)
				if err != nil {
					return err
				}
				if !maps.Equal(live, e.q.neededKeys(false)) || live[active] != class {
					t.Fatalf("live %v", live)
				}
				return nil
			}))
			standalone, member := watchHints(t, e.q, c), watchHints(t, r, c)
			if class == "experiment" {
				// Offer the higher priority build without a grant. Repeating
				// its selection on the next pass must not wake the worker again.
				must(t, e.q.planPass())
				comparePlans(t, replayPlan(t, r, 2), e.q.plan)
				standalone(1)
				member(1)
				e.clock.Advance(time.Unix(0, workerChoices(r, 2).Clock).Sub(e.clock.Now()))
			}
			must(t, e.q.planPass())
			got := replayPlan(t, r, 2)
			comparePlans(t, got, e.q.plan)
			if class == "experiment" {
				standalone(0)
				member(0)
			}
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
			if want := contract.DiskWeight("production", "urgent"); local.PrepareDiskWeight != want || remote.PrepareDiskWeight != want {
				t.Fatalf("production build weight: local %d, replicated %d, want %d", local.PrepareDiskWeight, remote.PrepareDiskWeight, want)
			}
		})
	}
}

// Ranked openings are read in separate steps. Their combined specs can
// exceed a step even for a worker reporting no attempts.
func TestCommandCheckinLargeRankedInput(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	c := workerRound(1)
	var plan contract.Plan
	for i := range 12 {
		s := spec(fmt.Sprintf("opening-%d", i))
		s.Args = []string{strings.Repeat("x", 384<<10)}
		plan.Ranked = append(plan.Ranked, e.submit(s).ID)
	}
	r, _, _ := migrateCommands(t, e)
	base := r.data.Current()
	next := base.Position
	next.Index++
	next.Sequence++
	must(t, r.data.Update(t.Context(), base, next, func(b *paged.Batch) error {
		return putJSON(b, workerKey(workerPlan, c.Machine), planHistory{Term: 2, Plan: plan})
	}))
	checkinCommand(t, r, c, 2)
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		var sample placementSample
		if err := readJSON(v, workerKey(workerSample, c.Machine), &sample); err != nil {
			return err
		}
		if sample.Report.Sample.MemoryStale || !slices.Equal(sample.Report.Sample.Pools, c.Sample.Pools) {
			t.Fatal("check-in lost the worker's current memory reading")
		}
		return nil
	}))
}

// A check-in reads the plan's summary of the jobs waiting on its worker's
// build, never the jobs. Loading each waiting job once refused every
// check-in once their rows filled one step. A failed build then reaches
// those jobs through the next plan pass, and production windows pause on
// the receipt the plan joins them to.
func TestCommandCheckinInputIgnoresWaitingBuildJobs(t *testing.T) {
	t.Parallel()
	packed := map[int]int{}
	for _, n := range []int{2, 8} {
		e := demandOracle(t)
		e.q.cfg.Planner = plan.New()
		e.q.cfg.Learn = learn.Build
		bundle := demandBundle(1) // a shared GPU environment builds before the grant
		bundle.Files["extension.yaml"] = bytes.ReplaceAll(bundle.Files["extension.yaml"], []byte("platform: cpu"), []byte("platform: cuda"))
		_, err := e.q.AddExtension(t.Context(), bundle)
		must(t, err)
		key := e.q.exts[e.q.latestExt["shared"]].Variants[0].Environments["one"].Key
		var jobs []string
		for i := range n {
			s := spec(fmt.Sprintf("waiting-%d", i))
			// A start window is what pauses a waiting job on its build.
			s.Extension, s.Class, s.StartWindow = "shared@1", "production", "150s"
			// 8 rows fit one step; the 16 a second offer used to load do not.
			s.Args = []string{strings.Repeat("x", 384<<10)}
			jobs = append(jobs, e.submit(s).ID)
		}
		r, j, _ := migrateCommands(t, e)
		must(t, j.Close())
		c := workerRound(1)
		c.Prewarm, c.PrewarmReceipts, c.SupportsSharedHost = true, true, true
		c.Inventory.Kind.Platforms = []string{"cpu", "cuda"}
		c.Inventory.Kind.MemoryLayout = "discrete"
		c.Inventory.Devices = []contract.Device{{ID: "cuda:0", Platform: "cuda", MemoryBytes: 24 << 30}}
		c.Sample.Pools = append(c.Sample.Pools, contract.Pool{Name: "cuda:0", CapacityBytes: 24 << 30, FreeBytes: 24 << 30})
		c.Sample.Disk = []contract.DiskVolume{{ID: "root", TotalBytes: 100 << 30, FreeBytes: 90 << 30, RoomBytes: 50 << 30, LentBytes: 60 << 30}}
		c.BuildStaging = map[string]uint64{key: 1 << 30}
		check := func() contract.CheckinReply {
			t.Helper()
			c.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
			in, raw := captureAdmin(t, command.Request{Op: command.Checkin}, c)
			x, prior, err := r.begin(t.Context(), in, bytes.NewReader(raw), workerChoices(r, 2), false)
			must(t, err)
			if prior != nil {
				t.Fatal("check-in replayed a prior receipt")
			}
			for {
				got, done, err := x.step(t.Context())
				must(t, err)
				if done {
					checkDecision(t, in, raw, got)
					must(t, x.publish(t.Context(), in, got))
					break
				}
			}
			packed[n] = max(packed[n], x.request.custodyBase.packed.Len())
			var reply contract.CheckinReply
			must(t, r.data.Read(t.Context(), func(v *paged.View) error {
				reply, err = x.receipt.checkinReply(v, contract.CheckinBinding{Cluster: "test", Term: 2}, &x.seal.Root)
				return err
			}))
			c.Round++
			return reply
		}
		job := func(id string) (j pagedJob) {
			t.Helper()
			must(t, r.data.Read(t.Context(), func(v *paged.View) error {
				row, err := loadControl(v, id)
				if err == nil {
					j = *row
				}
				return err
			}))
			return j
		}
		check()
		p := replayPlan(t, r, 2)
		if d := p.PrewarmDemand[c.Machine]; p.Prewarm[c.Machine] == nil || p.Prewarm[c.Machine].Key != key || d.Lead == "" || !slices.Contains(p.Ranked, d.Lead) {
			t.Fatalf("plan selected no build for the waiting jobs: %+v", p.PrewarmDemand)
		}
		offer := check()
		if offer.Recipe == nil || offer.PrepareKey != key || offer.PrepareID == "" || !offer.PrepareLogs {
			t.Fatalf("missing build offer: %+v", offer)
		}
		elapsed := time.Duration(0)
		c.Environments = map[string]contract.EnvironmentPreparation{key: {State: contract.EnvironmentBuilding, PrepareID: offer.PrepareID, BuildElapsed: &elapsed}}
		if again := check(); again.PrepareKey != key {
			t.Fatalf("building worker lost its recipe: %+v", again)
		}
		replayPlan(t, r, 2)
		for _, id := range jobs {
			got := job(id)
			if got.StartBuildWait == nil || got.StartBuildWait.Receipt != offer.PrepareID {
				t.Fatalf("plan did not pause %s on its build: %+v", id, got.Job)
			}
		}
		wait := c.Environments[key]
		wait.RegistryWait = true
		c.Environments[key] = wait
		if again := check(); again.PrepareKey != key {
			t.Fatalf("registry wait dropped the preparation: %+v", again)
		}
		replayPlan(t, r, 2)
		for _, id := range jobs {
			if got := job(id); got.StartBuildWait != nil || got.Losses != 0 {
				t.Fatalf("registry wait paused or charged %s: %+v", id, got.Job)
			}
		}
		c.Sample.DiskAt = time.Unix(0, workerChoices(r, 2).Clock).UTC()
		full := c.Sample.BuildDiskReading()
		full.Room = 0
		volume := &c.Sample.Disk[0]
		volume.StateRoot, volume.CacheRoot = true, true
		volume.FreeBytes, volume.RoomBytes = 40<<30, 0
		c.Environments = map[string]contract.EnvironmentPreparation{key: {State: contract.EnvironmentFailed, RetryDisk: &full, PrepareID: offer.PrepareID,
			Cause: &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
				DetailCode: contract.BuildDiagnosticDiskLimit, Reason: "installer ran out of disk space"}}}
		c.PreparationLog = &contract.PreparationLog{PrepareID: offer.PrepareID, Tail: "installer tail"}
		check()
		if got := job(jobs[0]); got.Losses != 0 {
			t.Fatalf("the check-in charged a waiting job: %+v", got.Job)
		}
		replayPlan(t, r, 2)
		c.Sample.DiskAt = full.At.Add(time.Second)
		if got := check(); got.Recipe != nil {
			t.Fatalf("a replayed failure with fresh but unchanged disk retried: %+v", got)
		}
		replayPlan(t, r, 2)
		for _, id := range jobs {
			if got := job(id); got.Losses != 1 || got.Refused[c.Machine] != 1 || got.StartBuildWait != nil {
				t.Fatalf("failed build was not charged once to %s: %+v", id, got.Job)
			}
		}
		must(t, r.data.Read(t.Context(), func(v *paged.View) error {
			logged := map[string]int{}
			var after paged.Key
			for {
				n, more, err := store.NextRow(v, store.Logs, after)
				if err != nil || !more {
					break
				}
				var log store.LogRow
				must(t, readJSON(v, store.Column(store.Logs, n, "data"), &log))
				if !strings.Contains(log.Contents(), "installer tail") {
					t.Fatalf("log without the installer tail: %q", log.Contents())
				}
				logged[log.Job]++
				after = store.AfterRow(store.Logs, n)
			}
			for _, id := range jobs {
				if logged[id] != 1 {
					t.Fatalf("build log for %s: %d rows", id, logged[id])
				}
			}
			return nil
		}))
		volume.FreeBytes, volume.RoomBytes = 90<<30, 50<<30
		c.Sample.DiskAt = full.At.Add(2 * time.Second)
		check()
		replayPlan(t, r, 2)
		next := check()
		if next.Recipe == nil || next.PrepareID == "" || next.PrepareID == offer.PrepareID {
			t.Fatalf("fresh recovered disk did not get a new receipt: %+v", next)
		}
		for _, id := range jobs {
			if got := job(id); got.Losses != 1 {
				t.Fatalf("old receipt charged again after recovery: %+v", got.Job)
			}
		}
		const lock = contract.BuildDiagnosticLockVersion
		c.PreparationLog = nil
		c.Environments[key] = contract.EnvironmentPreparation{State: contract.EnvironmentFailed, PrepareID: next.PrepareID,
			Cause: &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed,
				DetailCode: lock, Reason: contract.BuildDiagnosticReason(lock), BuildRepair: true}}
		check()
		replayPlan(t, r, 2)
		if again := check(); again.Recipe != nil {
			t.Fatalf("retried incompatible lock on unchanged worker: %+v", again)
		}
		for _, id := range jobs {
			if got := job(id); got.Losses != 1 || got.Cause == nil || got.Cause.DetailCode != lock || got.StartBuildWait != nil {
				t.Fatalf("repair must preserve the prior loss and end build credit: %+v", got.Job)
			}
		}
	}
	if packed[2] != packed[8] {
		t.Fatalf("check-in input grew with waiting jobs: %v", packed)
	}
}

func TestCommandPlanningResume(t *testing.T) {
	t.Parallel()
	e := demandOracle(t)
	s := demandSpec(3, 17, 0)
	s.Files[piecePrefix+"p000/input/0000"] = ref(18)
	e.blobs.add(refs(s.Files)...)
	e.submit(s)
	r, j, _ := migrateCommands(t, e)
	must(t, j.Close())
	must(t, r.data.ReadControl(t.Context(), func(v *paged.View) error {
		version, err := planVersion(v)
		if err != nil {
			return err
		}
		db, err := openDemand(filepath.Join(r.scratch, "plan-demand.db"))
		if err != nil {
			return err
		}
		b := demandBuild{db: db, view: v, liveOnly: true}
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
		live, err := r.planDemand(v)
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
	t.Parallel()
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
		got := checkinCommand(t, r, c, 2)
		if len(got.Offers) != 1-i {
			t.Fatalf("grant %d: got %d offers", i, len(got.Offers))
		}
		if i == 0 {
			c.Round++
			c.Staged = got.Offers
			start := find(checkinCommand(t, r, c, 2), contract.ActStart)
			if start == nil || start.Permit == nil || start.Ref.Job != starts[0].Job {
				t.Fatalf("earlier grant did not receive its permit: %+v", start)
			}
		}
	}
}

func TestCommandCapacityHistory(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	before := contract.Plan{At: t0}
	after := contract.Plan{At: t0.Add(time.Second)}
	for i := range 1025 {
		action := contract.CapacityAction{Machine: "worker", Cause: contract.CapacityDisk, Project: "project", Job: fmt.Sprintf("job-%04d", i)}
		after.Capacity = append(after.Capacity, action)
	}
	before.Capacity = []contract.CapacityAction{{Machine: "peer", Cause: contract.CapacityDisk, Job: "old"}}
	w := txn{custody: &custodyEffects{}}
	recordCapacityChanges(&w, before, after)
	if len(w.custody.Misses) != 4 {
		t.Fatalf("expected one old block and three new pages, got %d", len(w.custody.Misses))
	}
	e.q.mu.Lock()
	err := e.q.tx(func(w *txn) error {
		recordCapacityChanges(w, before, after)
		return nil
	})
	e.q.mu.Unlock()
	must(t, err)
	e.reopen()
	history, err := e.q.CapacityHistory(after.At, after.At)
	must(t, err)
	if len(history) != len(after.Capacity) {
		t.Fatalf("read %d new blocks", len(history))
	}
	for i, m := range history {
		a := after.Capacity[i]
		if m.Job != a.Job || m.Project != a.Project || m.Cause != a.Cause || m.Machine != a.Machine || !m.At.Equal(after.At) {
			t.Fatalf("history[%d] = %+v want %+v", i, m, a)
		}
	}
	history, err = e.q.CapacityHistory(before.At, before.At)
	must(t, err)
	if len(history) != 1 || history[0].Job != "old" {
		t.Fatalf("old block: %+v", history)
	}
}

func TestClosedIdleSpellKeepsLastObservationTime(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	apply := func(p contract.Plan) {
		t.Helper()
		e.clock.Advance(p.At.Sub(e.clock.Now()))
		e.q.mu.Lock()
		defer e.q.mu.Unlock()
		publish, err := e.q.local().apply(p)
		must(t, err)
		publish()
	}
	observed := contract.Plan{
		At: t0,
		Idle: []contract.IdleSlot{
			{Machine: "worker", Slot: "cuda:0", Job: "job", Opportunity: true},
		},
		Capacity: []contract.CapacityAction{
			{Machine: "worker", Slots: []string{"cuda:0"}, Job: "job", Project: "project", Cause: contract.CapacityPin},
		},
	}
	apply(observed)
	observed.At = t0.Add(2 * time.Second)
	apply(observed)
	closedAt := t0.Add(9 * time.Second)
	apply(contract.Plan{At: closedAt})
	history, err := e.q.CapacityHistory(t0, closedAt)
	must(t, err)
	count := 0
	for _, entry := range history {
		if entry.Slot == "cuda:0" {
			count++
			if !entry.At.Equal(observed.At) || !entry.Since.Equal(t0) {
				t.Fatalf("closed spell timestamps %+v", entry)
			}
		}
	}
	if count != 1 {
		t.Fatalf("expected one closed spell in %+v", history)
	}
}

func TestIdleReasonSpellRunsUntilThePlanThatChangesIt(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	for _, step := range []struct {
		after  time.Duration
		reason string
	}{{0, contract.CapacityMemory}, {3 * time.Second, contract.CapacityMemory}, {4 * time.Second, contract.IdleCores}, {9 * time.Second, ""}} {
		e.clock.Advance(t0.Add(step.after).Sub(e.clock.Now()))
		e.q.mu.Lock()
		publish, err := e.q.local().apply(contract.Plan{At: t0.Add(step.after), DeviceFits: []contract.DeviceFit{{Machine: "worker", Slot: "cpu", Reason: step.reason}}})
		must(t, err)
		publish()
		e.q.mu.Unlock()
	}
	end := t0.Add(9 * time.Second)
	history, err := e.q.CapacityHistory(t0, end)
	must(t, err)
	v := contract.View{At: end, CapacityHistory: history}
	want := []contract.IdleReason{{Slot: "cpu", Reason: contract.IdleCores, Hours: 5.0 / 3600}, {Slot: "cpu", Reason: contract.CapacityMemory, Hours: 4.0 / 3600}}
	if got := v.IdleBy(t0, end)["worker"]; !slices.Equal(got, want) {
		t.Fatalf("idle hours %+v, want %+v", got, want)
	}
}

// A member check-in sees only jobs touching its machine. It must still ask
// about tools a queued job elsewhere needs, or a restarted worker never
// reports them and the job waits forever on "missing tool".
func TestCommandCheckinAsksQueuedTools(t *testing.T) {
	t.Parallel()
	e := demandOracle(t)
	e.q.cfg.Planner = plan.New()
	e.q.cfg.Learn = learn.Build
	s := demandSpec(0, 1, 0)
	s.Needs.Tools = []string{"python3"}
	s.AllowedMachines = []string{"elsewhere"}
	e.blobs.add(refs(s.Files)...)
	e.submit(s)
	r, j, _ := migrateCommands(t, e)
	must(t, j.Close())
	c := workerRound(1)
	f := workerChoices(r, 2)
	c.Sample.At = time.Unix(0, f.Arrival).UTC()
	e.clock.Advance(c.Sample.At.Sub(e.clock.Now()))
	checkinCommand(t, r, c, 2)
	replayPlan(t, r, 2)
	c = workerRound(2)
	f = workerChoices(r, 2)
	c.Sample.At = time.Unix(0, f.Arrival).UTC()
	if reply := checkinCommand(t, r, c, 2); !slices.Contains(reply.Tools, "python3") {
		t.Fatalf("check-in asked about %v, want python3", reply.Tools)
	}
}

// Exercise the paged demand reducer independently of placement.
func planVersion(v *paged.View) (contract.DemandVersion, error) {
	version, err := currentDemand(v)
	if err != nil {
		return version, err
	}
	// The private planner cursor belongs to exactly one generation.
	version.Root = contract.VersionOf([]byte(fmt.Sprintf("%x/%s", v.Root().Digest, version.Root))).Digest
	return version, nil
}

// Keep the reducer's checkpoint across an interrupted preparation.
func (e *executor) planDemand(v *paged.View) (map[string]string, error) {
	version, err := planVersion(v)
	if err != nil {
		return nil, err
	}
	path := filepath.Join(e.scratch, "plan-demand.db")
	db, err := openDemand(path)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	b := demandBuild{db: db, view: v, liveOnly: true}
	_, err = b.run(version)
	if errors.Is(err, contract.ErrStale) {
		// Reclaim the previous incomplete run before starting a new base.
		if _, err = db.ExecContext(v.Context(), "BEGIN; DELETE FROM progress; DELETE FROM claims; DELETE FROM ranges; DELETE FROM pieces; DELETE FROM shadows; DELETE FROM recipes; COMMIT"); err != nil {
			return nil, err
		}
		_, err = b.run(version)
	}
	if err != nil {
		return nil, err
	}
	rows, err := db.QueryContext(v.Context(), "SELECT key,live FROM claims WHERE live IS NOT NULL ORDER BY key")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var key string
		var rank int
		if err := rows.Scan(&key, &rank); err != nil {
			return nil, err
		}
		if rank < 0 || rank >= len(demandClasses) {
			return nil, paged.ErrCorrupt
		}
		out[key] = demandClasses[rank]
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	// Keep the sealed checkpoint for retries of this exact command.
	return out, nil
}

func TestCommandFanoutPlanMemoryRecipes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	r := testExecutor(t, t.TempDir())
	commandBase(t, r)
	s := spec("train")
	s.FanOut = &contract.FanOut{Pieces: []contract.FanOutPiece{
		{Key: "base"}, {Key: "same"}, {Key: "args", Args: []string{"--smaller"}}, {Key: "overlay"}, {Key: "again"},
	}}
	s.Files = contract.FileManifest{"input": ref(1), piecePrefix + "overlay/input": ref(2)}
	f := workerChoices(r, 2)
	got, _ := jobCommandAt(t, r, command.Request{Op: command.Submit}, s, f)
	var parent string
	must(t, json.Unmarshal(got.Result, &parent))

	must(t, r.data.ReadDecision(ctx, func(v *paged.View) error {
		q, _, _, err := r.planImage(v, f)
		if err != nil {
			return err
		}
		projected, err := loadPlanner(v, f.Term)
		if err != nil {
			return err
		}
		family := q.jobs[parent]
		if family == nil || len(family.Children) != len(s.FanOut.Pieces) {
			t.Fatal("missing fan-out")
		}
		baseInputs := projected.byID[family.Children[0]].inputs
		sharedWork := s.SiblingRecipe()
		for i, id := range family.Children {
			piece := s.FanOut.Pieces[i]
			entry := projected.byID[id]
			inputs := mountedInputs(&entry.job.Job)
			if !slices.Equal(entry.inputs.keys, inputs.keys) || entry.inputs.disk != inputs.disk ||
				!maps.Equal(entry.inputs.setup.Cache, inputs.setup.Cache) || entry.inputs.setup.Copies != inputs.setup.Copies {
				t.Fatalf("mounted inputs changed for %s", piece.Key)
			}
			if shared := entry.inputs.setup == baseInputs.setup; shared != (piece.Key != "overlay") {
				t.Fatalf("mounted disk sharing for %s = %t", piece.Key, shared)
			}
			// Placement and retained observations must agree on the duration
			// history even when a piece overrides arguments or input files.
			recipes, err := readObservationRecipes(v, id)
			if err != nil {
				return err
			}
			if q.work(q.jobs[id]) != sharedWork || recipes.work != sharedWork {
				t.Errorf("piece %s lost its parent’s duration history", piece.Key)
			}
			want := pieceSpec(family.Spec, piece)
			want.Files = pieceFiles(s.Files, piece.Key)
			expected := want.MemoryRecipe()
			if got := q.jobs[id].MemoryRecipe; got != expected {
				t.Errorf("replay recipe for %s = %s, want %s", piece.Key, got, expected)
			}
			if got := projected.byID[id].job.MemoryRecipe; got != expected {
				t.Errorf("projected recipe for %s = %s, want %s", piece.Key, got, expected)
			}
		}
		return nil
	}))
}
