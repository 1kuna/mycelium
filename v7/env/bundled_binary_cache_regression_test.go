package env

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"mycelium/v7/contract"
)

func TestBundledBinaryPathSelectsCachedExecutable(t *testing.T) {
	c, _, _ := newCache(t)
	files := map[string][]byte{
		"extension/tool":   []byte("root binary"),
		"extension/a/tool": []byte("first binary"),
		"extension/b/tool": []byte("second binary"),
	}
	// Old saved recipes used only the basename in the key.
	legacyKey := recipeKey(contract.EnvironmentRecipe{Binary: "tool", Files: files}, "")
	for _, fixture := range []struct {
		binary, content string
	}{
		{"tool", "root binary"},
		{"a/tool", "first binary"},
		{"b/tool", "second binary"},
	} {
		recipe := contract.EnvironmentRecipe{Key: legacyKey, Binary: fixture.binary, Files: files}
		act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe})
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(filepath.Join(act.Dir, "bin", "tool"))
		c.Release(act.Key)
		if err != nil || string(data) != fixture.content {
			t.Fatalf("prepared %s: got %q, want %q (read error: %v)", fixture.binary, data, fixture.content, err)
		}
	}
}

func TestOlderQueueCacheOnlyMissesAmbiguousBundledBinary(t *testing.T) {
	c, _, _ := newCache(t)
	bundle := map[string][]byte{
		"extension/a/tool": []byte("first binary"),
		"extension/b/tool": []byte("second binary"),
	}
	r := contract.EnvironmentRecipe{Binary: "a/tool", Files: bundle}
	r.Key = recipeKey(r, "")
	executable := filepath.Join(c.envDir(r.Key), "bin", "tool")
	if err := os.MkdirAll(filepath.Dir(executable), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(executable, bundle["extension/a/tool"], 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(filepath.Join(c.envDir(r.Key), markerFile), []byte(`{"key":"`+r.Key+`"}`)); err != nil {
		t.Fatal(err)
	}
	r.Binary = "b/tool"
	key := RecipeKey(r)
	for range 2 {
		_, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true})
		var miss *CacheMiss
		if !errors.As(err, &miss) || miss.Key != key {
			t.Fatalf("acquiring the legacy cache returned %v, want cache miss for %s", err, key)
		}
		if ready := c.Ready(contract.Inventory{}); !slices.Contains(ready, r.Key) {
			t.Fatalf("ready inventory %v omitted the intact legacy cache %s", ready, r.Key)
		}
	}

	built, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r})
	if err != nil || built.Key != key {
		t.Fatalf("prepare corrected cache: got key %s, want %s (error: %v)", built.Key, key, err)
	}
	c.Release(built.Key)
	act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Release(act.Key)
	data, err := os.ReadFile(filepath.Join(act.Dir, "bin", "tool"))
	if err != nil || string(data) != string(bundle["extension/b/tool"]) {
		t.Fatalf("prepared executable: got %q, want %q (read error: %v)", data, bundle["extension/b/tool"], err)
	}
}
