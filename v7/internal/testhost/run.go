package testhost

import (
	"fmt"
	"os"
	"testing"
)

const scratchEnv = "MYCE_TEST_SCRATCH"

// Run gives the test binary one temporary folder, removed on exit, and first
// removes the folders of earlier runs that were killed.
func Run(m *testing.M) int {
	if os.Getenv(scratchEnv) != "" {
		return m.Run() // a child of a test uses its parent's folder
	}
	cleanup, err := scratch()
	if err != nil {
		fmt.Fprintln(os.Stderr, "Mycelium test folder:", err)
		return 1
	}
	defer cleanup()
	return m.Run()
}
