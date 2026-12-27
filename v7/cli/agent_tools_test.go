package cli

import (
	"io"
	"net/http"
	"net/http/httptest"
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

func TestWaitSummaryDistinguishesFailureBeforeStart(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/api/wait" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		io.WriteString(w, `{"jobs":[{"id":"before-start","state":"failed","reason":"time limit elapsed","no_start_recorded":true},{"id":"worker-exit","state":"failed","reason":"time limit elapsed"}]}`)
	}))
	defer srv.Close()
	_, diagnostic, code := runCLI(t, srv.URL, "", "wait", "--summary", "before-start", "worker-exit")
	if code != 1 || !strings.Contains(diagnostic, "before-start failed. time limit elapsed. No command start recorded") ||
		!strings.Contains(diagnostic, "worker-exit failed. time limit elapsed;") {
		t.Fatalf("wait summary: code %d, stderr %q", code, diagnostic)
	}
}
