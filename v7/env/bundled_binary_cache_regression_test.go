package env

import (
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
)

func TestBundledBinaryPathSelectsCachedExecutable(t *testing.T) {
	c, _, _ := newCache(t)
	files := map[string][]byte{
		"extension/a/tool": []byte("first binary"),
		"extension/b/tool": []byte("second binary"),
	}
	// Old saved recipes used only the basename in the key.
	legacyKey := RecipeKey(contract.EnvironmentRecipe{Binary: "tool", Files: files})
	for _, fixture := range []struct {
		binary, content string
	}{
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
