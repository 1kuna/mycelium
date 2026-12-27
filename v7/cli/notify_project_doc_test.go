package cli

import (
	"encoding/json"
	"os"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestNotifyProjectMatchesT3Guide(t *testing.T) {
	doc, err := os.ReadFile("../../skills/mycelium/t3-binding.md")
	if err != nil {
		t.Fatal(err)
	}
	guide := strings.Join(strings.Fields(string(doc)), " ")
	checkout := project(t)
	for _, tc := range []struct {
		name, directory, project, wording string
	}{
		{"inside checkout", checkout, "example", "Commands in a checkout use the project inferred from that checkout"},
		{"outside checkout", t.TempDir(), "default", "One-off commands outside a checkout use `default`"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(tc.directory)
			f, url := newFake(t)
			out, diagnostic, code := runCLI(t, url, "", "run", "--notify", "receiver", "--", "true")
			if code != 0 || out != jobID+"\n" {
				t.Fatalf("exit %d, stdout %q, stderr %q", code, out, diagnostic)
			}
			f.mu.Lock()
			raw := f.bodies["POST /api/jobs/notify"]
			f.mu.Unlock()
			var spec contract.Spec
			if err := json.Unmarshal([]byte(raw), &spec); err != nil || spec.Project != tc.project {
				t.Fatalf("notify submission project %q, want %q (decode: %v)", spec.Project, tc.project, err)
			}
			if !strings.Contains(guide, tc.wording) {
				t.Errorf("T3 guide does not explain the project for commands %s", tc.name)
			}
		})
	}
}
