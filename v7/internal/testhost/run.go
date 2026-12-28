package testhost

import (
	"fmt"
	"os"
	"runtime"
	"testing"

	"mycelium/v7/contract"
)

const scratchEnv = "MYCE_TEST_SCRATCH"

// Run gives the test binary one temporary folder, removed on exit, and first
// removes the folders of earlier runs that were killed.
func Run(m *testing.M) int {
	if os.Getenv(scratchEnv) != "" {
		return m.Run() // a child of a test uses its parent's folder
	}
	base := os.TempDir()
	if runtime.GOOS == "linux" && os.Getenv(contract.EnvJobID) != "" {
		// A Linux job's TMPDIR may be a volatile overlay. Fixtures for
		// nested workers need ordinary storage, and tests of Git discovery
		// need a location outside the source checkout.
		if checkpoint := os.Getenv(contract.EnvCheckpointDir); checkpoint != "" {
			base = checkpoint
		}
	}
	cleanup, err := scratch(base)
	if err != nil {
		fmt.Fprintln(os.Stderr, "Mycelium test folder:", err)
		return 1
	}
	defer cleanup()
	return m.Run()
}
