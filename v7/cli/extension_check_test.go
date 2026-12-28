package cli

import (
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestFailedExtensionCheckOutput(t *testing.T) {
	f, url := newFake(t)
	f.resolveEligible = true
	f.finish = func(j *contract.Job) {
		j.State = contract.StateFailed
		j.Reason = "exit status 1"
		f.logs[j.ID] = []contract.Log{{Seq: 1, Text: "fixture check failed\n"}}
	}
	out, diagnostic, code := runCLI(t, url, "", "extension", "check", "--gpu", "cpu", "--host", "m1", "fixture@1")
	if code != 1 || !strings.Contains(diagnostic, "fixture check failed\n") ||
		!strings.Contains(out, "(queue submission key)") {
		t.Fatalf("unexpected check result %d, stdout %q, stderr %q", code, out, diagnostic)
	}
}
