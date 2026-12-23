package core

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

func TestCommandStagingInventory(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	r := testExecutor(t, dir)
	commandBase(t, r)
	sizes := map[string]uint64{}
	for i := range contract.StagingLeaf + 5 {
		sizes[fmt.Sprintf("key-%d", i)] = uint64(i+1) << 24
	}
	upload := stagingUploader(t, r)
	var pages [][]byte
	root, err := contract.PublishStaging(sizes, func(raw []byte) (contract.WorkerVersion, error) {
		pages = append(pages, raw)
		return contract.VersionOf(raw), nil
	})
	must(t, err)
	before := r.data.Current()
	mixed := append([]byte(`{"session":"mixed",`), pages[0][1:]...)
	if _, err := upload(mixed); err == nil || before != r.data.Current() {
		t.Fatal("accepted report fields in staging page")
	}
	if _, err := upload(pages[len(pages)-1]); err == nil || before != r.data.Current() {
		t.Fatal("accepted missing children")
	}
	for _, raw := range pages {
		_, err := upload(raw)
		must(t, err)
	}
	c := workerRound(1)
	inventory := *c.Inventory
	bulk := c.DetachEvidence()
	bulk.StagingRoot = &root
	raw, err := json.Marshal(bulk)
	must(t, err)
	version, err := upload(raw)
	must(t, err)
	c.Evidence = &version
	if !checkinCommand(t, r, c, 2).CustodyProofs {
		t.Fatal("incomplete inventory")
	}
	must(t, r.data.Close())
	r = testExecutor(t, dir)
	must(t, r.data.ReadControl(t.Context(), func(v *paged.View) error {
		m := &machine{rec: store.Machine{ID: c.Machine, Session: c.Session, Ledger: c.Ledger, Inventory: inventory}}
		if err := m.restoreSample(v, 2, true); err != nil {
			return err
		}
		if m.stagingRoot == nil || *m.stagingRoot != root || m.buildStaging != nil {
			t.Fatal("lost version")
		}
		q := &Queue{machines: map[string]*machine{c.Machine: m}}
		variants := map[string][]contract.Variant{"job": {{Environment: &contract.EnvironmentRecipe{Key: "key-1", ImageKey: "key-4"}, SidecarEnvironments: []contract.EnvironmentRecipe{{Key: "key-131"}, {Key: "absent"}}}}}
		if err := materializeStaging(v, q, variants); err != nil {
			return err
		}
		if len(m.buildStaging) != 3 {
			t.Fatalf("read unrelated history: %d", len(m.buildStaging))
		}
		for key, size := range sizes {
			got, err := stagingSize(v, root, key)
			if err != nil || got != size {
				t.Fatalf("lookup %s=%d want %d: %v", key, got, size, err)
			}
		}
		return nil
	}))
}

func stagingUploader(t *testing.T, r *executor) func([]byte) (contract.WorkerVersion, error) {
	return func(raw []byte) (contract.WorkerVersion, error) {
		receipt, _, err := workerCommand(t, r, command.WorkerInventory, json.RawMessage(raw), 2)
		if err != nil {
			return contract.WorkerVersion{}, err
		}
		var version contract.WorkerVersion
		err = json.Unmarshal(receipt.Result, &version)
		return version, err
	}
}

func TestActiveStagingInvalidatesChangedPage(t *testing.T) {
	t.Parallel()
	r := testExecutor(t, t.TempDir())
	commandBase(t, r)
	ctx := t.Context()
	const key = "active-recipe"
	root, err := contract.PublishStaging(map[string]uint64{key: 1}, stagingUploader(t, r))
	must(t, err)
	state := &plannerState{term: 2, hosts: map[int64]*machine{1: {stagingRoot: &root}}, keys: []string{key}}
	must(t, r.data.Read(ctx, func(v *paged.View) error { return state.loadStaging(v, nil) }))
	if len(state.staging) != 1 {
		t.Fatalf("expected one verified active page, got %d", len(state.staging))
	}
	must(t, r.data.Read(ctx, func(v *paged.View) error {
		wrong := root
		wrong.Bytes++
		read := stagingRead{prior: state.staging}
		_, err := read.page(v, wrong)
		if !errors.Is(err, paged.ErrCorrupt) {
			t.Fatalf("same digest with a wrong size hit the cache: %v", err)
		}
		return nil
	}))
	dataKey := workerKey(workerStaging, root.Digest)
	base := r.data.Current()
	pos := base.Position
	pos.Index++
	pos.Sequence++
	must(t, r.data.Update(ctx, base, pos, func(b *paged.Batch) error { return b.Delete(dataKey) }))
	must(t, r.data.Read(ctx, func(v *paged.View) error {
		_, err := state.advance(v, []paged.Key{dataKey}, 2, false, nil)
		if !errors.Is(err, paged.ErrMissing) {
			t.Fatalf("primed page masked a committed deletion: %v", err)
		}
		return nil
	}))
	state.hosts = nil
	must(t, r.data.Read(ctx, func(v *paged.View) error { return state.loadStaging(v, state.staging) }))
	if len(state.staging) != 0 {
		t.Fatal("staging cache retained a page after the last worker reference was removed")
	}
}

// Bind an active recipe as a ranked worker head so that a check-in
// prepares staging for an active recipe in the private custody program.
func stagingReplayFixture(t *testing.T) (*executor, contract.Checkin) {
	t.Helper()
	ctx := t.Context()
	source := demandOracle(t)
	s := spec("run")
	s.Environment = contract.Environment{LockFile: "requirements.txt", Python: "3.12", Files: map[string][]byte{"requirements.txt": []byte("# fixture")}}
	job := source.submit(s)
	keys := stagingKeys(source.q.variants)
	if len(keys) == 0 {
		t.Fatal("fixture has no compiled staging keys")
	}
	r, journal, _ := migrateCommands(t, source)
	must(t, journal.Close())
	c := workerRound(1)
	c.ControlBytes = contract.ControlBytes
	sizes := map[string]uint64{}
	for _, key := range keys {
		sizes[key] = 1 << 20
	}
	for i := range 300 {
		sizes[fmt.Sprintf("old-%d", i)] = uint64(i + 1)
	}
	root, err := contract.PublishStaging(sizes, stagingUploader(t, r))
	must(t, err)
	bulk := c.DetachEvidence()
	bulk.StagingRoot = &root
	raw, err := json.Marshal(bulk)
	must(t, err)
	evidence, err := stagingUploader(t, r)(raw)
	must(t, err)
	c.Evidence = &evidence
	checkinCommand(t, r, c, 2)
	base := r.data.Current()
	pos := base.Position
	pos.Index++
	pos.Sequence++
	must(t, r.data.Update(ctx, base, pos, func(b *paged.Batch) error {
		return putJSON(b, workerKey(workerPlan, c.Machine), planHistory{
			Term: 2, Plan: contract.Plan{Ranked: []string{job.ID}},
		})
	}))
	c.Round++
	c.Sample.Sequence = c.Round
	c.Sample.At = time.Unix(0, workerChoices(r, 2).Arrival).UTC()
	return r, c
}

func TestStagingCheckinReplayResumesPreparation(t *testing.T) {
	t.Parallel()
	r, c := stagingReplayFixture(t)
	must(t, r.primePlanner(t.Context(), 2))
	replayed, run := replayWorkerRound(t, r, c, func(_ *paged.Batch, cur *paged.Cursor) bool {
		return cur.Phase == custodyStagingValues
	})
	if run.seal.Root != replayed.data.Current() || len(run.request.custodyBase.heads) != 1 || len(r.planner().staging) == 0 {
		t.Fatal("expected exact cold replay of a warm check-in with active staging pages")
	}
	must(t, r.primePlanner(t.Context(), 3))
	if len(r.planner().staging) != 0 {
		t.Fatal("new term retained staging pages from an old worker sample")
	}
}

func TestReturnedCheckinMeasuresStaging(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	source := demandOracle(t)
	source.q.cfg.Planner = plan.New()
	s := spec("run")
	s.Environment = contract.Environment{LockFile: "requirements.txt", Python: "3.12", Files: map[string][]byte{"requirements.txt": []byte("# fixture")}}
	job := source.submit(s)
	recipe := source.q.variants[job.ID][0].Environment
	e, j, _ := migrateCommands(t, source)
	must(t, j.Close())
	report := diskHeartbeat(1)
	report.ControlBytes = contract.ControlBytes
	report.Sample.Disk[0].LentBytes = 80 << 30
	report.Sample.Disk[0].RoomBytes = 8 << 30
	report.Sample.At = time.Unix(0, workerChoices(e, 2).Arrival).UTC()
	report.Sample.DiskAt = report.Sample.At
	checkinCommand(t, e, report, 2)
	initial := replayPlan(t, e, 2)
	if len(initial.Starts) != 1 || initial.Starts[0].Job != job.ID {
		t.Fatalf("want unsent grant: %+v", initial)
	}
	report.Round++
	report.Sample.Sequence = report.Round
	bulk := report.DetachEvidence()
	upload := stagingUploader(t, e)
	putEvidence := func(size uint64) contract.WorkerVersion {
		root, err := contract.PublishStaging(map[string]uint64{recipe.Key: size}, upload)
		must(t, err)
		bulk.StagingRoot = &root
		raw, err := json.Marshal(bulk)
		must(t, err)
		version, err := upload(raw)
		must(t, err)
		return version
	}
	large, small := putEvidence(20<<30), putEvidence(1<<30)
	report.Evidence = &large

	// Save the same committed grant once. Each returned writer installs
	// it into an independent store before retiring and reopening.
	snapshot := t.TempDir()
	_, err := e.data.Save(ctx, snapshot)
	must(t, err)
	for _, tc := range []struct {
		name             string
		warm, fits, stop bool
	}{
		{name: "cold"},
		{name: "warm", warm: true},
		{name: "fits-cold", fits: true},
		{name: "fits-warm", warm: true, fits: true},
		{name: "legacy-checkpoint", stop: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := installPlanSnapshot(t, snapshot)
			base, path := r.data.Current(), r.scratch
			must(t, r.data.RetireWriter(ctx, base))
			must(t, r.data.Close())
			pub, key, err := ed25519.GenerateKey(rand.Reader)
			must(t, err)
			profile := contract.QueueCluster{Cluster: hex.EncodeToString(base.Cluster[:]), SealKey: pub}
			g := contract.TerminalGeneration{Cluster: profile.Cluster, Generation: "staging-custody", Term: base.Term, Index: base.Index, Sequence: base.Sequence, Root: base.Digest}
			seal := contract.TerminalSeal{TerminalGeneration: g, Signature: ed25519.Sign(key, g.SigningBytes())}
			limits := paged.Limits{DiskBytes: 512 << 20, SnapshotBytes: 128 << 20, PinnedBytes: 256 << 20, Lifetime: time.Minute}
			open := func() (*Member, *paged.Store) {
				m, data, err := OpenReturnedMember(ctx, store.ReplicaID{Member: 1}, base, seal, profile, path, t.TempDir(), limits, source.cfg, r.alerts, r.install)
				must(t, err)
				if tc.warm {
					must(t, m.memberOwner.(*terminalOwner).restoreProjections())
				}
				return m, data
			}
			f := workerChoices(r, 2)
			source.clock.Advance(time.Unix(0, f.Arrival).Sub(source.clock.Now()))
			m, data := open()
			defer func() { must(t, m.Close()); must(t, data.Close()) }()
			c := report
			c.TerminalGeneration = g.Generation
			if tc.fits {
				c.Evidence = &small
			}
			c.Sample.At, c.Sample.DiskAt = source.clock.Now(), source.clock.Now()
			nextRound := func() {
				c.Round++
				source.clock.Advance(time.Second)
				c.Sample.Sequence, c.Sample.At, c.Sample.DiskAt = c.Round, source.clock.Now(), source.clock.Now()
			}
			if tc.stop {
				in, raw := captureAdmin(t, command.Request{Op: command.Checkin}, c)
				interruptLegacyStaging(t, m.exec, in, raw, f)
				must(t, m.Close())
				must(t, data.Close())
				m, data = open()
				checkLegacyStagingCheckpoint(t, m.exec, in, raw, f)
				c.Retry = true
				reply, err := m.Checkin(ctx, c)
				must(t, err)
				if reply.Binding.Replayed || len(reply.Offers) != 0 || find(reply, contract.ActStart) != nil {
					t.Fatal("retry reused an unpublished offer")
				}
				c.Retry = false
				nextRound()
			}
			reply, err := m.Checkin(ctx, c)
			must(t, err)
			if !tc.fits {
				status, err := m.Job(ctx, job.ID)
				must(t, err)
				if len(reply.Offers) != 0 || status.State != contract.StateQueued {
					t.Fatalf("20 GiB peak with 8 GiB room: state=%s offers=%d", status.State, len(reply.Offers))
				}
				return
			}
			if len(reply.Offers) != 1 {
				t.Fatalf("1 GiB peak with 8 GiB room: offers=%d", len(reply.Offers))
			}
			c.Staged = reply.Offers
			nextRound()
			reply, err = m.Checkin(ctx, c)
			must(t, err)
			start := find(reply, contract.ActStart)
			if start == nil || start.Ref != c.Staged[0].Ref {
				t.Fatal("staged offer did not get its original launch permit")
			}
		})
	}
}

func interruptLegacyStaging(t *testing.T, e *executor, in command.Input, raw []byte, f command.Facts) {
	t.Helper()
	x, _, err := e.begin(t.Context(), in, bytes.NewReader(raw), f, false)
	must(t, err)
	defer x.request.close()
	// The pre-upgrade cold returned writer prepared the same keys as a
	// quorum writer. EditPaged replaced its count with the edit ordinal.
	x.request.returned = false
	saved := false
	for !saved {
		_, done, err := e.data.StepIndexed(t.Context(), x.binding, 0, func(b *paged.Batch, c *paged.Cursor) (bool, error) {
			done, err := x.run(b, c)
			saved = c.Phase == custodyStagingValues
			return done, err
		})
		must(t, err)
		if done || e.data.Current() != x.binding.Base {
			t.Fatal("published the interrupted check-in")
		}
	}
}

func checkLegacyStagingCheckpoint(t *testing.T, e *executor, in command.Input, raw []byte, f command.Facts) {
	t.Helper()
	x, _, err := e.begin(t.Context(), in, bytes.NewReader(raw), f, false)
	must(t, err)
	defer x.request.close()
	_, done, err := e.data.StepIndexed(t.Context(), x.binding, 0, func(b *paged.Batch, c *paged.Cursor) (bool, error) {
		var progress custodyProgress
		must(t, c.LoadProgram(&progress))
		if c.Phase != custodyStagingValues || progress.StagingCount != 0 {
			t.Fatal("expected the old staging-values cursor with a zero count")
		}
		done, err := x.run(b, c)
		if c.Phase != custodyDecide {
			t.Fatal("old continuation did not retain its staging behavior")
		}
		return done, err
	})
	must(t, err)
	if done || e.data.Current() != x.binding.Base {
		t.Fatal("published the old private check-in")
	}
}

func materializeStaging(v *paged.View, q *Queue, variants map[string][]contract.Variant) error {
	return materializeStagingKeys(v, q, stagingKeys(variants), nil)
}
