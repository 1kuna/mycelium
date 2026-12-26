package cli

import (
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestRunRejectsEmptyTarget(t *testing.T) {
	t.Chdir(t.TempDir())
	f, url := newFake(t)
	out, diagnostic, code := runCLI(t, url, "", "run", "--os=", "--id-only", "--", "true")
	if code != 64 || out != "" || !strings.Contains(diagnostic, "--os") || len(f.requests) != 0 {
		t.Fatalf("empty target: code %d, stdout %q, stderr %q, requests %v", code, out, diagnostic, f.requests)
	}
}

func TestRunWithFinishedKeyReportsExistingOutcome(t *testing.T) {
	f, url := newFake(t)
	args := []string{"run", "--portable=false", "--id-only", "--key", "example-key", "--", "true"}
	first, diagnostic, code := runCLI(t, url, "", args...)
	if code != 0 || first != jobID+"\n" {
		t.Fatalf("first submission: code %d, stdout %q, stderr %q", code, first, diagnostic)
	}
	f.mu.Lock()
	f.jobs[jobID].State = contract.StateCancelled
	f.mu.Unlock()
	out, diagnostic, code := runCLI(t, url, "", args...)
	if code != 0 || out != first || !strings.Contains(diagnostic, "cancelled") || !strings.Contains(diagnostic, "new --key") {
		t.Fatalf("repeated submission: code %d, stdout %q, stderr %q", code, out, diagnostic)
	}
}
