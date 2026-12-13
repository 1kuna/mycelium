package core

import (
	"encoding/json"
	"fmt"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func TestCommandStagingInventory(t *testing.T) {
	dir := t.TempDir()
	r := testExecutor(t, dir, false)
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
	if !checkinCommand(t, r, c, 2, 1).CustodyProofs {
		t.Fatal("incomplete inventory")
	}
	must(t, r.data.Close())
	r = testExecutor(t, dir, true)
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
		receipt, _, err := workerCommand(t, r, command.WorkerInventory, json.RawMessage(raw), 2, 1)
		if err != nil {
			return contract.WorkerVersion{}, err
		}
		var version contract.WorkerVersion
		err = json.Unmarshal(receipt.Result, &version)
		return version, err
	}
}
