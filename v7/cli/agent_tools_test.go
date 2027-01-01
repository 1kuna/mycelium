package cli

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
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

func TestSubmissionExplainsIgnoredDeviceList(t *testing.T) {
	const warning = `Ignored needs.gpu.devices. Mycelium chooses the GPU. If this job requires that device, remove the list and use advanced: {pin: {device: "cuda:1", reason: "why this exact GPU is required"}}.`
	for _, mode := range []string{"run", "submit"} {
		t.Run(mode, func(t *testing.T) {
			for _, example := range []struct {
				name, fields string
				ignored      bool
			}{
				{"unreasoned", "needs: {gpu: {devices: ['cuda:1']}}\n", true},
				{"reasoned", "advanced: {pin: {device: 'cuda:1', reason: 'compare this exact GPU'}}\n", false},
				{"portable", "needs: {platform: cuda, memory_gb: 1}\n", false},
			} {
				t.Run(example.name, func(t *testing.T) {
					dir := t.TempDir()
					t.Chdir(dir)
					f, url := newFake(t)
					spec := "run: {command: [true]}\n" + example.fields
					args := []string{"submit", "job.yaml"}
					if mode == "run" {
						spec = "project: sample\nentries:\n  report:\n    " + strings.ReplaceAll(strings.TrimSuffix(spec, "\n"), "\n", "\n    ") + "\n"
						args = []string{"run", "--id-only", "--adapter", "job.yaml", "--entry", "report"}
					} else {
						spec = "name: report\nproject: sample\n" + spec
					}
					if err := os.WriteFile("job.yaml", []byte(spec), 0600); err != nil {
						t.Fatal(err)
					}
					if mode == "run" {
						commitProject(t, dir)
					}
					out, diagnostic, code := runCLI(t, url, "", args...)
					got := strings.Count(diagnostic, warning)
					if code != 0 || out != jobID+"\n" || (got == 1) != example.ignored || got > 1 {
						t.Fatalf("exit %d, stdout %q, stderr %q", code, out, diagnostic)
					}
					if example.ignored {
						sent := f.jobs[jobID].Spec
						if sent.Needs.GPU == nil || len(sent.Needs.GPU.Devices) != 1 || sent.Needs.GPU.Devices[0] != "cuda:1" ||
							sent.RequirementReasons["device"] != "" {
							t.Fatalf("submission changed the legacy selection: %+v", sent.Needs.GPU)
						}
					}
				})
			}
		})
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
		!strings.Contains(diagnostic, "worker-exit failed. time limit elapsed\n") {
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

func TestRunHelpShowsAttachedCommandsFirst(t *testing.T) {
	f, url := newFake(t)
	out, help, code := runCLI(t, url, "", "run", "--help")
	options := strings.Index(help, "\nOptions:\n")
	if code != 0 || out != "" || options < 0 || len(f.requests) != 0 {
		t.Fatalf("help exit %d: stdout %q, stderr %q, requests %v", code, out, help, f.requests)
	}
	for _, want := range []string{"myce run [options] -- COMMAND", "myce run --summary --entry NAME", "brings back changed files"} {
		if !strings.Contains(help[:options], want) {
			t.Errorf("missing %q before options: %s", want, help)
		}
	}
	if strings.Contains(help, "--portable=false") || !strings.Contains(help, "--help-all") {
		t.Fatalf("short help must point to the full options: %s", help)
	}
	out, full, code := runCLI(t, url, "", "run", "--help-all")
	if code != 0 || out != "" || len(f.requests) != 0 {
		t.Fatalf("full help exit %d: stdout %q, stderr %q, requests %v", code, out, full, f.requests)
	}
	if !strings.Contains(full, "return a JSON receipt by default") || !strings.Contains(full, "--portable=false") {
		t.Errorf("full help omits explicit portable behavior: %s", full)
	}
	if !strings.Contains(help, "--gpu [cuda|xpu|metal]") || !strings.Contains(full, "-gpu [BACKEND]") {
		t.Errorf("help must show the backend as optional: %s\n%s", help, full)
	}
	for _, page := range []string{help, full} {
		if !strings.Contains(page, "Name the backend if the setup doesn't show it.") {
			t.Errorf("help omits the optional GPU backend: %s", page)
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
			want := jobID + " queued. " + waitPromise + "\n" + jobID + " running\n"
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

func TestWaitReportMixedFailures(t *testing.T) {
	f, url := newFake(t)
	expired := time.Now().Add(-time.Hour)
	hold := contract.Reason{Code: contract.ReasonWaitingForRoom, Owner: contract.OwnerMycelium, Detail: "free RAM", By: &expired}.Hold()
	lost := contract.Job{ID: "lost-worker", State: contract.StateFailed, Starts: 1, Spec: contract.Spec{Logs: "none"},
		DiagnosticCode: "infrastructure_retries_exhausted", Reason: "lost worker during execution"}
	piece := contract.Job{ID: "failed-piece", State: contract.StateFailed, Attempt: 1, ExitCode: ptr(125)}
	signal := contract.Job{ID: "signal-job", State: contract.StateFailed, Attempt: 1, ExecutionCause: &contract.Cause{
		Operation: "command", Class: "command_exit", Reason: "the command was ended by signal 9 (killed)"}}
	for _, j := range []contract.Job{
		{ID: "successful-job", State: contract.StateSucceeded},
		{ID: "parent-job", State: contract.StateFailed, Reason: "one piece failed", FanOut: &contract.FanOutState{Children: []string{piece.ID, "successful-job"}},
			Hold: hold, PieceHolds: []contract.PieceHold{{Count: 2, Hold: *hold}}},
		piece, signal, lost,
	} {
		f.add(j)
	}
	f.logs[piece.ID] = []contract.Log{{Seq: 1, Attempt: 1, Text: "error: piece input invalid\n" + strings.Repeat("ok cleanup\n", 24) + "final cleanup\n"}}
	f.logs[signal.ID] = []contract.Log{{Seq: 1, Attempt: 1, Text: "signal detail\x1b]0;title\a\r\b\n"}}
	f.logs[lost.ID] = []contract.Log{{Seq: 1, Attempt: 1, Text: "suppressed"}}
	out, diag, code := runCLI(t, url, "", "wait", "--summary", "successful-job", "parent-job", signal.ID, lost.ID)
	if code != 1 || out != "1 succeeded, 3 failed or cancelled\n" {
		t.Fatalf("wait: exit %d, stdout %q, stderr %q", code, out, diag)
	}
	for _, want := range []string{
		"lost worker during execution", "check fleet health", "one piece failed", "2 pieces, last wait",
		piece.ID + " failed with exit code 125", "error: piece input invalid\n", "final cleanup\nfull log: myce logs " + piece.ID,
		"ended by signal 9", `signal detail\x1b]0;title\a\r\b`,
	} {
		if !strings.Contains(diag, want) {
			t.Errorf("missing %q in %q", want, diag)
		}
	}
	if first, gap, last := strings.Index(diag, "error: piece input invalid"), strings.Index(diag, "… "), strings.Index(diag, "final cleanup"); first < 0 || gap <= first || last <= gap {
		t.Errorf("omission marker does not mark a gap: %q", diag)
	}
	if strings.ContainsAny(diag, "\x1b\a\r\b") || strings.Contains(diag, "check myce status") || strings.Contains(diag, "later than expected") ||
		strings.Contains(diag, "suppressed") || strings.Contains(strings.Join(f.requests, "\n"), "/api/jobs/"+lost.ID+"/logs") {
		t.Fatalf("unexpected report or request: %q, %v", diag, f.requests)
	}
}

func TestReportsSuppressProtectedOutput(t *testing.T) {
	for _, tc := range []struct {
		name string
		spec contract.Spec
	}{
		{"no logs", contract.Spec{Logs: "none"}},
		{"production", contract.Spec{Class: "production"}},
		{"ephemeral", contract.Spec{WorkerData: contract.WorkerDataEphemeral}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, command := range []string{"wait", "wait --summary", "run"} {
				for _, failed := range []bool{false, true} {
					f, url := newFake(t)
					j := contract.Job{ID: jobID, Spec: tc.spec, Attempt: 1, State: contract.StateSucceeded}
					if failed {
						j.State, j.ExitCode, j.Reason = contract.StateFailed, ptr(125), "invalid input"
					}
					f.add(j)
					f.keys["protected"] = jobID
					f.logs[jobID] = []contract.Log{{Seq: 1, Attempt: 1, Text: "private command output\n"}}
					args := []string{"wait", jobID}
					switch command {
					case "wait --summary":
						args = append(args, "--summary")
					case "run":
						args = []string{"run", "--portable=false", "--key", "protected", "--summary", "--", "true"}
					}
					wantExit := 0
					if failed {
						wantExit = 1
						if command == "run" {
							wantExit = 125
						}
					}
					out, diag, code := runCLI(t, url, "", args...)
					report := out + diag
					if code != wantExit || strings.Contains(report, "private command output") ||
						strings.Contains(strings.Join(f.requests, "\n"), "/api/jobs/"+jobID+"/logs") {
						t.Fatalf("%s failed=%t: exit %d, report %q, requests %v", command, failed, code, report, f.requests)
					}
					if failed && (!strings.Contains(report, "exit code 125") || !strings.Contains(report, "invalid input") ||
						strings.Contains(report, "myce logs "+jobID) != (tc.spec.Logs != "none")) {
						t.Fatalf("%s: incomplete failure report %q", command, report)
					}
				}
			}
		})
	}
}

func TestRunLogsOffSkipsAttachedStream(t *testing.T) {
	f, url := newFake(t)
	f.add(contract.Job{ID: jobID, Spec: contract.Spec{Logs: "none"}, State: contract.StateRunning})
	f.keys["protected"] = jobID
	f.logs[jobID] = []contract.Log{{Seq: 1, Attempt: 1, Text: "private command output\n"}}
	calls := 0
	f.finish = func(j *contract.Job) {
		calls++
		if calls == 2 {
			j.State = contract.StateSucceeded
		}
	}
	out, diag, code := runCLI(t, url, "", "run", "--portable=false", "--key", "protected", "--", "true")
	if code != 0 || calls != 2 || out != "" || !strings.Contains(diag, "succeeded") ||
		strings.Contains(strings.Join(f.requests, "\n"), "/api/jobs/"+jobID+"/logs") {
		t.Fatalf("run: exit %d, stdout %q, stderr %q, requests %v", code, out, diag, f.requests)
	}
}

func TestRunFailureKeepsVerdictLast(t *testing.T) {
	f, url := newFake(t)
	f.add(contract.Job{ID: jobID, State: contract.StateFailed, Attempt: 1, ExecutionCause: &contract.Cause{
		Operation: "command", Class: "command_exit", ExitCode: ptr(125), Reason: "the command exited with code 125"}})
	f.keys["failure"] = jobID
	f.logs[jobID] = []contract.Log{{Seq: 1, Attempt: 1, Text: "error: invalid input\n"}}
	_, diag, code := runCLI(t, url, "", "run", "--portable=false", "--key", "failure", "--summary", "--", "true")
	if code != 125 || !strings.Contains(diag, "error: invalid input\n") ||
		!strings.HasSuffix(diag, jobID+" failed with exit code 125\n") || strings.Contains(diag, "fix the reported cause") {
		t.Fatalf("run: exit %d, stderr %q", code, diag)
	}
}

func TestFailedWaitKeepsExitWhenLogReadTimesOut(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/wait":
			send(w, contract.WaitReply{Jobs: []contract.WaitState{{ID: jobID, State: contract.StateFailed, Reason: "invalid input"}}})
		case "/api/jobs/" + jobID:
			send(w, contract.Job{ID: jobID, State: contract.StateFailed, ExitCode: ptr(7), Reason: "invalid input"})
		case "/api/jobs/" + jobID + "/logs":
			<-r.Context().Done()
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	out, diag, code := runCLI(t, srv.URL, "", "wait", "--summary", "--timeout", "500ms", jobID)
	if code != 1 || out != "" || !strings.Contains(diag, "0 succeeded, 1 failed or cancelled") ||
		!strings.Contains(diag, "failed with exit code 7. invalid input") || !strings.Contains(diag, "log read interrupted") {
		t.Fatalf("wait: exit %d, stdout %q, stderr %q", code, out, diag)
	}
}
