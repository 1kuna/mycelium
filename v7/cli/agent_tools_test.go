package cli

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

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
		if r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/api/jobs/") {
			send(w, contract.Job{ID: strings.TrimPrefix(r.URL.Path, "/api/jobs/"), State: contract.StateFailed})
			return
		}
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

func TestWaitFailureIncludesReasonAndLastLines(t *testing.T) {
	f, url := newFake(t)
	code := 7
	f.add(contract.Job{
		ID: jobID, State: contract.StateFailed, Attempt: 1, ExitCode: &code,
		Reason: "command reported invalid input", Next: "correct the input and resubmit",
	})
	f.logs[jobID] = []contract.Log{{Seq: 1, Attempt: 1, Text: strings.Repeat("error: "+strings.Repeat("x", 200)+"\n", 80) + "last line with the invalid value\n"}}
	for _, opts := range [][]string{nil, {"--summary"}, {"--out", t.TempDir()}} {
		_, diagnostic, exit := runCLI(t, url, "", append([]string{"wait", jobID}, opts...)...)
		if exit != 1 {
			t.Fatalf("%v exit %d: %s", opts, exit, diagnostic)
		}
		for _, want := range []string{"exit code 7", "command reported invalid input", "last line with the invalid value", "next: correct the input and resubmit"} {
			if !strings.Contains(diagnostic, want) {
				t.Fatalf("%v missing %q: %s", opts, want, diagnostic)
			}
		}
	}
}

func TestSingleWaitProgressAndSavedRun(t *testing.T) {
	for _, mode := range []string{"run", "wait"} {
		t.Run(mode, func(t *testing.T) {
			f, url := newFake(t)
			args := []string{"run", "--portable=false", "--summary", "--key", "again", "--", "true"}
			if mode == "wait" {
				f.add(contract.Job{ID: jobID, State: contract.StateQueued})
				args = []string{"wait", jobID}
			}
			states := []contract.JobState{contract.StateQueued, contract.StateQueued, contract.StateRunning, contract.StateRunning, contract.StateSucceeded}
			f.finish = func(j *contract.Job) {
				j.State, states = states[0], states[1:]
				if j.State == contract.StateRunning && len(states) == 1 {
					j.StartedAt = ptr(time.Now())
				}
				if j.State.Terminal() {
					j.FinishedAt = ptr(time.Now())
				}
			}
			out, diag, code := runCLI(t, url, "", args...)
			want := jobID + " queued\n" + jobID + " running\n"
			if mode == "wait" {
				want = waitNotice + want
			}
			if code != 0 || !strings.HasPrefix(diag, want) ||
				strings.Count(diag, " queued") != 1 || strings.Count(diag, " running") != 1 {
				t.Fatalf("exit %d: %q %q", code, out, diag)
			}
			if mode == "run" {
				again, diag, code := runCLI(t, url, "", args...)
				if code != 0 || again != out || !strings.Contains(diag, "reusing saved outcome from ") || strings.Contains(diag, "submitted") {
					t.Fatalf("repeat exit %d: %q %q", code, again, diag)
				}
			}
		})
	}
}
