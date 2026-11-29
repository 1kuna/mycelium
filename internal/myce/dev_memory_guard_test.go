package myce

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"
)

func TestDevMemoryGuardOverlappingRuntimes(t *testing.T) {
	path := filepath.Join(t.TempDir(), "guard")
	first, err := lockDevMemory(path, syscall.LOCK_SH)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := lockDevMemory(path, syscall.LOCK_SH)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	checkExcluded := func() {
		t.Helper()
		sample, err := lockDevMemory(path, syscall.LOCK_EX|syscall.LOCK_NB)
		if sample != nil {
			sample.Close()
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			t.Fatalf("dev runtime did not exclude the sample: %v", err)
		}
	}
	checkExcluded()
	first.Close()
	checkExcluded()
	second.Close()
	sample, err := lockDevMemory(path, syscall.LOCK_EX|syscall.LOCK_NB)
	if err != nil {
		t.Fatal(err)
	}
	sample.Close()
}
