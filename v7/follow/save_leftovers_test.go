//go:build !windows

package follow

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestFailedProgramSaveDiscardsUnpublishedGeneration(t *testing.T) {
	dir := t.TempDir()
	disk, err := os.Create(filepath.Join(dir, "disk"))
	if err != nil {
		t.Fatal(err)
	}
	defer disk.Close()
	if _, err := disk.Write([]byte("generated disk contents")); err != nil {
		t.Fatal(err)
	}
	save := func(printed func(io.Writer) error) error {
		return keep(dir, disk, saved{}, nil, nil, printed, time.Now())
	}
	if err := save(nil); err != nil {
		t.Fatal(err)
	}
	failed := errors.New("output collection failed")
	if err := save(func(w io.Writer) error {
		_, err := io.WriteString(w, "partial output")
		return errors.Join(err, failed)
	}); !errors.Is(err, failed) {
		t.Fatalf("save returned %v, want %v", err, failed)
	}
	if _, err := os.Stat(filepath.Join(dir, filepath.Dir(contract.ProgramPart(2, 0)))); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("unpublished generation still on disk: %v", err)
	}
	parts, n, err := savedProgram(dir)
	if err != nil || n != 1 || len(parts) != 1 {
		t.Fatalf("previous generation changed: %v, %d, %v", parts, n, err)
	}
	if _, err := os.Stat(parts[0]); err != nil {
		t.Fatal(err)
	}
	if err := save(nil); err != nil {
		t.Fatal(err)
	}
	_, n, err = savedProgram(dir)
	if err != nil || n != 2 {
		t.Fatalf("retry did not publish generation 2: %d, %v", n, err)
	}
}
