package cli

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestEntryRunReportsAcceptedJobWhenReceiptIsLost(t *testing.T) {
	for _, idOnly := range []bool{false, true} {
		t.Run(map[bool]string{false: "attached", true: "id-only"}[idOnly], func(t *testing.T) {
			t.Chdir(project(t))
			f, _ := newFake(t)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost && r.URL.Path == "/api/jobs" {
					receipts, err := filepath.Glob(".mycelium/receipts/*/receipt.json")
					if err != nil || len(receipts) != 1 {
						t.Errorf("expected one receipt, got %v (%v)", receipts, err)
						http.Error(w, "missing test fixture", http.StatusInternalServerError)
						return
					}
					if err := os.Remove(receipts[0]); err != nil {
						t.Error(err)
					}
				}
				f.ServeHTTP(w, r)
			}))
			defer srv.Close()
			args := []string{"run", "--entry", "report"}
			if idOnly {
				args = append(args, "--id-only")
			}
			out, diagnostic, code := runCLI(t, srv.URL, "", args...)
			lines := strings.Split(strings.TrimSpace(diagnostic), "\n")
			last := lines[len(lines)-1] // The Python wrapper uses the last diagnostic line.
			if code != 125 || !strings.Contains(last, jobID+" accepted") ||
				!strings.Contains(last, "receipt file is missing") || !strings.Contains(last, "myce wait "+jobID) ||
				strings.Contains(last, ".mycelium/receipts") {
				t.Fatalf("run exited %d: stdout %q, stderr %q", code, out, diagnostic)
			}
			if idOnly && out != jobID+"\n" {
				t.Fatalf("missing accepted ID: %q", out)
			}
			f.mu.Lock()
			f.finish = func(j *contract.Job) { j.State = contract.StateSucceeded }
			f.mu.Unlock()
			out, diagnostic, code = runCLI(t, srv.URL, "", "wait", jobID)
			if code != 0 || !strings.Contains(out, "succeeded") {
				t.Fatalf("recovery wait exited %d: %s%s", code, out, diagnostic)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if len(f.jobs) != 1 {
				t.Fatalf("expected one accepted job, got %d", len(f.jobs))
			}
		})
	}
}
