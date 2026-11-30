package filestore

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestFreezePathVerifiesAndCleansPartialFile(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source, dest := filepath.Join(dir, "input"), filepath.Join(dir, "frozen")
	if err := os.WriteFile(source, []byte("input"), 0600); err != nil {
		t.Fatal(err)
	}
	ref, err := IdentifyPath(ctx, source)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(source, []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := FreezePath(ctx, source, dest, ref); !errors.Is(err, ErrIntegrity) {
		t.Fatalf("same-size replacement error = %v", err)
	}
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Fatalf("partial staging file remains: %v", err)
	}
	if err := os.WriteFile(source, []byte("input"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := FreezePath(ctx, source, dest, ref); err != nil {
		t.Fatal(err)
	}
	if got, err := IdentifyPath(ctx, dest); err != nil || got != ref {
		t.Fatalf("staged reference = %v, %v", got, err)
	}
}
