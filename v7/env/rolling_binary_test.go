package env

import (
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
)

func TestOlderQueueCanGrantReadyBundledBinary(t *testing.T) {
	c, _, _ := newCache(t)
	bundle := map[string][]byte{"extension/nested/tool": []byte("the existing binary")}
	oldKey := RecipeKey(contract.EnvironmentRecipe{Binary: "tool", Files: bundle})
	dir := c.envDir(oldKey)
	if err := os.MkdirAll(filepath.Join(dir, "bin"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "bin", "tool"), bundle["extension/nested/tool"], 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(filepath.Join(dir, markerFile), []byte(`{"key":"`+oldKey+`"}`)); err != nil {
		t.Fatal(err)
	}
	target := contract.ExecutionTarget{OS: "linux", Platform: "cuda"}
	variant := contract.Variant{Target: target, Cards: 1, Environment: &contract.EnvironmentRecipe{
		Key: oldKey, Binary: "nested/tool", Files: bundle,
	}}
	inv := contract.Inventory{StorageRole: contract.StorageMachine}
	machine := &contract.MachineView{Inventory: inv}
	ready := c.Ready(inv)
	cacheOnly := variant.PreparesBeforeGrant(false, machine)
	if !cacheOnly || variant.MissingBeforeGrant(false, machine, ready) != nil {
		t.Fatalf("older queue would not grant the fixture: cache-only %v, ready %v", cacheOnly, ready)
	}
	act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: *variant.Environment, CacheOnly: cacheOnly})
	if err != nil {
		t.Fatalf("advertised old key %s could not be acquired: %v", oldKey, err)
	}
	c.Release(act.Key)
}
