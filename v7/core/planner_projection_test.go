package core

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"io"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

func TestPlannerLoaderTermBarrier(t *testing.T) {
	t.Parallel()
	r, _, _ := migrateCommands(t, newEnv(t))
	c := workerRound(1)
	checkinCommand(t, r, c, 2)
	applyEvent(t, r, command.Event{Op: command.Plan}, workerChoices(r, 2))
	must(t, r.primePlanner(t.Context(), 2))
	previous := r.planner()
	base := r.data.Current()
	next := base.Position
	next.Index++
	next.Term++
	must(t, r.data.ApplyBarrier(t.Context(), base, next))
	f := workerChoices(r, next.Term)
	must(t, r.data.Read(t.Context(), func(v *paged.View) error {
		if state, _ := v.Projection().(*plannerState); state != nil {
			t.Fatal("expected barrier to drop prior projection")
		}
		a, _, cold, err := r.planImage(v, f)
		if err != nil {
			return err
		}
		b, _, retained := r.controlPlanImage(previous, f)
		fresh, err := loadPlanner(v, f.Term)
		if err != nil {
			return err
		}
		d, _, reloaded := r.controlPlanImage(fresh, f)
		old, newTerm, reload := b.machines[c.Machine], a.machines[c.Machine], d.machines[c.Machine]
		if cold.Term != next.Term || reloaded.Term != next.Term || retained.Term != base.Term ||
			old.sample.FreeCPUs != 8 || newTerm.sample.FreeCPUs != 0 || reload.sample.FreeCPUs != 0 ||
			old.round != c.Round || newTerm.round != c.Round || reload.round != c.Round {
			t.Fatalf("term fence differs: history %d/%d/%d cpu %.0f/%.0f/%.0f round %d/%d/%d",
				retained.Term, cold.Term, reloaded.Term, old.sample.FreeCPUs, newTerm.sample.FreeCPUs, reload.sample.FreeCPUs, old.round, newTerm.round, reload.round)
		}
		t.Logf("same bytes across barrier: history term %d -> %d, FreeCPUs %.0f -> %.0f, round stays %d", retained.Term, cold.Term, old.sample.FreeCPUs, newTerm.sample.FreeCPUs, old.round)
		return nil
	}))
}

func TestPlannerLoaderUnreferencedStaging(t *testing.T) {
	t.Parallel()
	r := testExecutor(t, t.TempDir())
	commandBase(t, r)
	sizes := make(map[string]uint64, 4096)
	for i := range 4096 {
		sizes[fmt.Sprintf("cache-key-%d", i)] = uint64(i+1) << 24
	}
	upload := stagingUploader(t, r)
	var pages, wireBytes int
	_, err := contract.PublishStaging(sizes, func(raw []byte) (contract.WorkerVersion, error) {
		pages++
		wireBytes += len(raw)
		return upload(raw)
	})
	must(t, err)
	var meter paged.ReadMeter
	meter.Space = paged.Worker
	must(t, r.data.Read(meter.Context(t.Context()), func(v *paged.View) error {
		_, err := loadPlanner(v, 2)
		return err
	}))
	if meter.SpacePages.Load() != 0 {
		t.Fatalf("loading the projection read %d unreferenced staging pages", meter.SpacePages.Load())
	}
	t.Logf("loader read no pages from %d unreferenced staging objects (%d encoded bytes)", pages, wireBytes)
}

func TestPlannerLoaderReturnedRelease(t *testing.T) {
	t.Parallel()
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%t", restart), func(t *testing.T) {
			ctx := t.Context()
			source := newEnv(t)
			old := source.submit(spec("portable"))
			ref := source.start("m1", "s1")
			source.clock.Advance(time.Second)
			waiterSpec := spec("scarce")
			waiterSpec.AllowedMachines = []string{"m1"}
			waiter := source.submit(waiterSpec)
			source.planner.stop(contract.Stop{Ref: ref, Cause: contract.StopYield, For: waiter.ID, Grace: time.Minute})
			source.tick()
			if d := find(source.checkin("m1", "s1", running(ref)), contract.ActStop); d == nil || d.Cause != contract.StopYield {
				t.Fatalf("missing yield directive: %+v", d)
			}
			r, _, _ := migrateCommands(t, source)
			base := r.data.Current()
			pos := base.Position
			pos.Index++
			pos.Term = 2
			must(t, r.data.ApplyBarrier(ctx, base, pos))
			root, dir := r.data.Current(), r.scratch
			must(t, r.data.RetireWriter(ctx, root))
			must(t, r.data.Close())

			pub, key, err := ed25519.GenerateKey(rand.Reader)
			must(t, err)
			profile := contract.QueueCluster{Cluster: hex.EncodeToString(root.Cluster[:]), SealKey: pub}
			g := contract.TerminalGeneration{Cluster: profile.Cluster, Generation: "yield-restart", Term: root.Term, Index: root.Index, Sequence: root.Sequence, Root: root.Digest}
			terminal := contract.TerminalSeal{TerminalGeneration: g, Signature: ed25519.Sign(key, g.SigningBytes())}
			source.cfg.Planner = plan.New()
			open := func() (*Member, *paged.Store) {
				limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 256 << 20, Lifetime: time.Minute}
				m, data, err := OpenReturnedMember(ctx, store.ReplicaID{Member: 1}, root, terminal, profile, dir, t.TempDir(), limits, source.cfg, r.alerts, r.install)
				must(t, err)
				must(t, m.memberOwner.(*terminalOwner).restoreProjections())
				return m, data
			}
			m, data := open()
			defer func() { must(t, m.Close()); must(t, data.Close()) }()
			c := workerRound(1)
			c.Machine, c.Session = "m1", "s1"
			c.TerminalGeneration = g.Generation
			c.Sample.At = source.clock.Now()
			c.Sample.FreeCPUs, c.Inventory.LogicalCPUs = 1, 1
			c.Attempts = []contract.AttemptReport{{Ref: ref, Phase: contract.PhaseReleased, Started: true, StartedAt: &t0}}
			_, err = m.Checkin(ctx, c)
			must(t, err)
			if entry := m.exec.planner().byID[old.ID]; entry.job.YieldTo != waiter.ID || entry.job.State != contract.StateQueued {
				t.Fatalf("incremental release kept state %s and yield %q (want %q)", entry.job.State, entry.job.YieldTo, waiter.ID)
			}
			releasedRoot := data.Current()
			if restart {
				must(t, m.Close())
				must(t, data.Close())
				m, data = open()
				if data.Current() != releasedRoot {
					t.Fatal("restart moved the released root")
				}
			}

			cold := planCopy(t, m.exec)
			cold.returned = true // replay under the writer's rules
			in, err := (command.Event{Op: command.Plan}).Input()
			must(t, err)
			f, err := m.choices(root.Term, 0)
			must(t, err)
			input := func() *io.SectionReader { return io.NewSectionReader(bytes.NewReader(nil), 0, 0) }
			committed, _, err := m.Decide(ctx, root.Term, in, input(), f, false, nil)
			must(t, err)
			must(t, data.Read(ctx, func(v *paged.View) error {
				h, err := readPlan(v, root.Term)
				if err == nil && (len(h.Plan.Starts) != 1 || h.Plan.Starts[0].Job != waiter.ID) {
					t.Fatalf("waiter did not receive the only grant: %+v", h.Plan.Starts)
				}
				return err
			}))
			replay, err := cold.program().Replay(ctx, in, input(), committed.Facts)
			must(t, err)
			if replay != committed.Seal {
				t.Fatal("cold replay changed returned writer's grant")
			}
		})
	}
}

func (e *executor) primePlanner(ctx context.Context, term uint64) error {
	return e.data.ReadDecision(ctx, func(v *paged.View) error {
		state, err := loadPlanner(v, term)
		if err != nil {
			return err
		}
		return e.data.PrimeProjection(v.Root(), state)
	})
}
