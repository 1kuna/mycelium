package core

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func TestCommandStagingInventory(t *testing.T) {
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
