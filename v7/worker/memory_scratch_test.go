package worker

import (
	"os"
	"path/filepath"
	"testing"

	"mycelium/v7/contract"
)

func TestMemoryBackedScratchDoesNotHidePreparedFiles(t *testing.T) {
	dir := t.TempDir()
	v := contract.Variant{MemoryBackedScratch: true, MinScratch: 3 << 30}
	if got := memoryBackedScratchBytes(dir, v); got != 3<<30 {
		t.Fatalf("empty scratch: %d", got)
	}
	if err := os.Mkdir(filepath.Join(dir, "inputs"), 0700); err != nil {
		t.Fatal(err)
	}
	if got := memoryBackedScratchBytes(dir, v); got != 3<<30 {
		t.Fatalf("private inputs must keep their own path: %d", got)
	}
	if err := os.Mkdir(filepath.Join(dir, "environment-view"), 0700); err != nil {
		t.Fatal(err)
	}
	if got := memoryBackedScratchBytes(dir, v); got != 0 {
		t.Fatalf("prepared scratch must stay visible: %d", got)
	}
}
