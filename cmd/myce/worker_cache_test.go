package main

import (
	"context"
	"io"
	"os"
	"strings"
	"testing"
)

func TestWorkerCachePruneNeedsLiveWorker(t *testing.T) {
	ctx := context.Background()
	stateDir := t.TempDir()
	for _, args := range [][]string{
		{"prune", "--apply"},
		{"prune", "--state-dir", stateDir},
		{"prune", "--state-dir", stateDir, "--apply"},
	} {
		err := workerCacheCommand(ctx, args, io.Discard)
		if err == nil || !strings.Contains(err.Error(), "worker cache prune") {
			t.Errorf("expected live-worker or argument error for %v, got %v", args, err)
		}
	}
	entries, err := os.ReadDir(stateDir)
	if err != nil || len(entries) != 0 {
		t.Fatal("prune initialized an offline state directory", entries, err)
	}
}
