//go:build darwin || linux

package env

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	"mycelium/v7/contract"
)

// A Linux job can see /dev/fuse and the tools, but NoNewPrivs prevents
// fusermount from acquiring the privileges it needs. Native CI requires
// real mounts and treats any missing prerequisite as a failure.
func requireBuildVolume(t *testing.T) {
	t.Helper()
	reason := buildVolumeDependencyProblem()
	if runtime.GOOS == "linux" {
		status, err := os.ReadFile("/proc/self/status")
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(status, []byte("NoNewPrivs:\t1\n")) {
			reason = "NoNewPrivs prevents setuid fusermount from mounting the build volume"
		}
	}
	if reason == "" {
		return
	}
	if os.Getenv("MYCE_TEST_REQUIRE_FUSE") == "1" {
		t.Fatal(reason)
	}
	t.Skip(reason)
}

func TestIsolatedStagingCannotExceedDiskBudget(t *testing.T) {
	requireBuildVolume(t)
	stage := t.TempDir()
	work, err := mountBuildVolume(t.Context(), stage, 96<<20, nil)
	t.Cleanup(func() {
		if err := removeBuildStage(stage); err != nil {
			t.Error(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	// Several files cross the budget in one burst, with no intervening disk sample.
	block := make([]byte, 1<<20)
	var total int
	var full bool
	for i := range 128 {
		err = os.WriteFile(filepath.Join(work, fmt.Sprint(i)), block, 0600)
		if errors.Is(err, syscall.ENOSPC) {
			full = true
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		total += len(block)
	}
	if !full || total == 0 || total > 96<<20 {
		t.Fatalf("bounded volume accepted %d bytes, disk full=%v", total, full)
	}
}

func TestIsolatedPublishRejectsOversizedSparseFile(t *testing.T) {
	image := t.TempDir()
	name := filepath.Join(image, "sparse")
	if err := os.WriteFile(name, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Truncate(name, contract.EnvironmentBuildStagingBytes+1); err != nil {
		t.Fatal(err)
	}
	if _, err := isolatedPublishBytes(t.Context(), image, contract.EnvironmentBuildStagingBytes, nil); err == nil {
		t.Fatal("copy admitted a file larger than the staging budget")
	}
}
