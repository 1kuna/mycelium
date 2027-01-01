//go:build !windows

package dev

import (
	"errors"
	"os"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/follow"
	"mycelium/v7/runtime"
)

// What a guest noticed counts also for a worker that was told to run no more
// guests while one ran.
func TestAGuestJobEndsAsOneOnceTurnedOff(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	sweep := files.NewSweeper(0)
	cache := env.New(root, sweep, nil)
	act, err := cache.Prepare(ctx, contract.EnvRequest{Recipe: contract.EnvironmentRecipe{
		Binary: "tool", Files: map[string][]byte{"extension/tool": []byte("tool")},
	}})
	if err != nil {
		t.Fatal(err)
	}
	cache.Release(act.HeldKeys...)
	r, _, _ := lend(ctx, WorkerConfig{Node: contract.NodeConfig{}}, &runtime.Runner{}, cache, nil, sweep)
	if f, ok := r.(*follow.Runner); !ok || len(f.Lanes) != 0 {
		t.Fatalf("jobs are taken back by %T", r)
	}
	if err := sweep.Trim(ctx, root, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(act.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("lending disabled but the unused environment could not be evicted: %v", err)
	}
}
