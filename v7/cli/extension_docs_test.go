package cli

import (
	"os"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestFailedExtensionCheckOutputMatchesGuide(t *testing.T) {
	guide, err := os.ReadFile("../../docs/adapter.md")
	if err != nil {
		t.Fatal(err)
	}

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
	if strings.Contains(string(guide), "prints the check log path") {
		t.Fatal("the adapter guide promises a log path, but the CLI prints the output and submission key")
	}
}
