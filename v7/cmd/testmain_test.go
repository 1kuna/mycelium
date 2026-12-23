package main

import (
	"os"
	"testing"

	"mycelium/v7/internal/testhost"
	"mycelium/v7/runtime"
)

// The prepare command runs this binary again in a systemd unit, and the
// runtime runs it again for each build step.
func TestMain(m *testing.M) {
	runtime.RunChild()
	if len(os.Args) > 1 && os.Args[1] == "prepare" {
		os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
	}
	os.Exit(testhost.Run(m))
}
