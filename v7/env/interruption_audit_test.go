package env

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"mycelium/v7/contract"
)

func TestAuditEnvironmentMarkerCommit(t *testing.T) {
	stop := errors.New("interrupted publication")
	for _, committed := range []bool{false, true} {
		name := "before marker"
		if committed {
			name = "after marker"
		}
		t.Run(name, func(t *testing.T) {
			root := t.TempDir()
			recipe := contract.EnvironmentRecipe{Binary: "fixture", Files: map[string][]byte{"extension/fixture": []byte("fixture binary")}}
			recipe.Key = RecipeKey(recipe)
			req := contract.EnvRequest{Recipe: recipe}
			c := New(root, nil, nil).(*Cache)
			c.publish = func(_ context.Context, dir string, write func() error) error {
				if got, err := os.ReadFile(filepath.Join(dir, "bin", "fixture")); err != nil || string(got) != "fixture binary" {
					t.Fatalf("build was not present when publication stopped: %q, %v", got, err)
				}
				if committed {
					if err := write(); err != nil {
						t.Fatal(err)
					}
				}
				return stop
			}
			if _, err := c.Prepare(t.Context(), req); !errors.Is(err, stop) {
				t.Fatalf("did not stop at the marker: %v", err)
			}
			next := New(root, nil, nil).(*Cache)
			if ready := slices.Contains(next.Ready(contract.Inventory{}), recipe.Key); ready != committed {
				t.Fatalf("ready = %v, marker committed = %v", ready, committed)
			}
			publishes := 0
			next.publish = func(_ context.Context, _ string, write func() error) error {
				publishes++
				return write()
			}
			act, err := next.Prepare(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			if want := map[bool]int{false: 1, true: 0}[committed]; publishes != want {
				t.Fatalf("publication count = %d, want %d", publishes, want)
			}
			next.Release(act.Key)
		})
	}
}
