// Package smoketest checks the host prerequisites for offline smoke tests.
package smoketest

import (
	"os/exec"
	"runtime"
	"strings"
	"testing"
)

// Require probes network isolation separately so a failed smoke command
// always fails the test.
func Require(t *testing.T) {
	t.Helper()
	switch runtime.GOOS {
	case "linux":
		out, err := exec.Command("unshare", "--user", "--map-root-user", "--net", "true").CombinedOutput()
		if err != nil {
			t.Skipf("unprivileged network namespaces unavailable: %v %s", err, strings.TrimSpace(string(out)))
		}
	case "darwin":
		if _, err := exec.LookPath("sandbox-exec"); err != nil {
			t.Skipf("offline smoke requires sandbox-exec: %v", err)
		}
	default:
		t.Skipf("offline smoke is unsupported on %s", runtime.GOOS)
	}
}
