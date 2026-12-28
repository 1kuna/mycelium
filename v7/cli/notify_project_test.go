package cli

import (
	"encoding/json"
	"testing"

	"mycelium/v7/contract"
)

func TestNotifyInfersProject(t *testing.T) {
	checkout := project(t)
	for _, tc := range []struct {
		name, directory, project string
	}{
		{"inside checkout", checkout, "example"},
		{"outside checkout", t.TempDir(), "default"},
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
		})
	}
}
