package author

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"mycelium/v7/contract"
)

func TestFreezeIdentifiedInput(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	input, frozen := filepath.Join(dir, "input"), filepath.Join(dir, "frozen")
	if err := os.WriteFile(input, []byte("before"), 0644); err != nil {
		t.Fatal(err)
	}
	ref, err := identifyFile(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	if err := copyVerified(ctx, input, frozen, ref); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(frozen)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0600 {
		t.Fatalf("staged mode = %v", info.Mode())
	}
	if err := os.WriteFile(input, []byte("after!"), 0644); err != nil {
		t.Fatal(err)
	}
	if got, err := identifyFile(ctx, frozen); err != nil || got != ref {
		t.Fatalf("staged input changed with original: %v, %v", got, err)
	}
	stale := filepath.Join(dir, "stale")
	if err := copyVerified(ctx, input, stale, ref); !errors.Is(err, errChanged) {
		t.Fatalf("freezing changed input: %v", err)
	}
	if _, err := os.Lstat(stale); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed freeze left a file: %v", err)
	}
}

// Cancel at the first verification read once the input has a staged file.
type cancelInputFreeze struct {
	context.Context
	cancel context.CancelFunc
	staged string
}

func (ctx cancelInputFreeze) Err() error {
	if paths, _ := filepath.Glob(ctx.staged); len(paths) > 0 {
		ctx.cancel()
	}
	return ctx.Context.Err()
}

func TestCancelledInputFreezeRemovesStage(t *testing.T) {
	t.Chdir(project(t, "synth", true))
	receipts := filepath.Join(".mycelium", "receipts")
	private := filepath.Join(receipts, ".freeze-*")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ctx = cancelInputFreeze{ctx, cancel, filepath.Join(private, "input-*")}
	_, release, err := LockEntry(ctx, "", "", contract.Overrides{Key: "cancelled"})
	if release != nil {
		release()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("freeze returned %v", err)
	}
	if paths, err := filepath.Glob(private); err != nil || len(paths) != 0 {
		t.Fatalf("cancelled freeze left stages: %v, %v", paths, err)
	}
	if paths, err := filepath.Glob(filepath.Join(receipts, "*", "receipt.json")); err != nil || len(paths) != 0 {
		t.Fatalf("cancelled freeze published receipts: %v, %v", paths, err)
	}
}
