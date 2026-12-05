package jobfiles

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

func TestLegacyCaptureHashesTheOpenedFile(t *testing.T) {
	source, captured, dest := t.TempDir(), t.TempDir(), t.TempDir()
	original := []byte(`{"myce_checkpoint":{"generation":2},"value":"first"}`)
	replacement := []byte(`{"myce_checkpoint":{"generation":3},"value":"other"}`)
	name := filepath.Join(source, "save.json")
	for path, data := range map[string][]byte{name: original, name + ".tmp": replacement} {
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	replaced := false
	ctx := WithCopyProgress(t.Context(), func() {
		if !replaced {
			if err := os.Rename(name+".tmp", name); err != nil {
				t.Fatal(err)
			}
			replaced = true
		}
	})
	save, err := CaptureLegacy(ctx, source, captured, LegacyImplicit, false, nil)
	if err != nil || !replaced || save.Number != 2 || save.Files["save.json"] != refForBytes(original) {
		t.Fatalf("captured = %+v, replaced = %v, err = %v", save, replaced, err)
	}
	if err := InstallLegacy(t.Context(), dest, captured, LegacyImplicit, save, 2); err != nil {
		t.Fatal(err)
	}
	marker, err := ReadMarker(dest)
	if err != nil || marker.Checkpoint.Number != 2 {
		t.Fatalf("installed marker = %+v, err = %v", marker, err)
	}
	for name, ref := range marker.Checkpoint.Files {
		if err := VerifyPath(t.Context(), filepath.Join(dest, name), ref); err != nil {
			t.Fatalf("installed file %s: %v", name, err)
		}
	}
}
