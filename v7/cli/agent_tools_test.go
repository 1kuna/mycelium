package cli

import (
	"strings"
	"testing"
)

func TestRunRejectsEmptyTarget(t *testing.T) {
	t.Chdir(t.TempDir())
	f, url := newFake(t)
	out, diagnostic, code := runCLI(t, url, "", "run", "--os=", "--id-only", "--", "true")
	if code != 64 || out != "" || !strings.Contains(diagnostic, "--os") || len(f.requests) != 0 {
		t.Fatalf("empty target: code %d, stdout %q, stderr %q, requests %v", code, out, diagnostic, f.requests)
	}
}
