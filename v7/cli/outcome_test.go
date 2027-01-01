package cli

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestWaitNamesMissingTool(t *testing.T) {
	reason := contract.Reason{
		Code: contract.ReasonCantRunAnywhere, Owner: contract.OwnerYou,
		Detail: "missing tool compiler on worker-a, worker-b; a worker is paused",
	}
	got := waitActions(contract.WaitState{ID: jobID, State: contract.StateQueued, Hold: reason.Hold()})
	if !slices.Equal(got, []string{jobID + ": No available worker can run this job with compiler."}) {
		t.Fatalf("wait action: %v", got)
	}
}

func TestOutcomeText(t *testing.T) {
	noise := strings.Repeat("tests/test_a.py ........ [ 10%]\n", 500)
	for _, tc := range []struct {
		name, log, counts string
		failed            bool
		want, reject      []string
	}{
		{name: "pytest pass", log: noise + "==== 12 passed, 3 skipped in 1.20s ====\n", counts: "12 passed, 3 skipped in 1.20s"},
		{name: "pytest failure", failed: true, counts: "1 failed, 2 passed in 0.1s",
			log:  noise + "=== FAILURES ===\nlong trace\n=== short test summary info ===\nSKIPPED [1] x: no tool\nFAILED tests/a.py::test_x - AssertionError: 1 != 2\n\x1b[31m=== 1 failed, 2 passed in 0.1s ===\x1b[0m\n",
			want: []string{"tests/a.py::test_x - AssertionError: 1 != 2"}, reject: []string{"SKIPPED", "10%", "\x1b"}},
		{name: "go", failed: true, log: "ok  \tx/a\t0.1s\n" + noise + "--- FAIL: TestB (0.00s)\n    b_test.go:9: got 3\nFAIL\nFAIL\tx/b\t0.2s\n", want: []string{"--- FAIL: TestB", "got 3"}},
		{name: "node", failed: true, log: "✖ adds (1ms)\n  Expected 3\nℹ tests 4\nℹ pass 3\nℹ fail 1\n", counts: "ℹ tests 4; ℹ pass 3; ℹ fail 1", want: []string{"✖ adds", "Expected 3"}},
		{name: "missing tool", failed: true, log: noise + "run.sh: line 3: deno: command not found\n", want: []string{"deno: command not found"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counts, failures, _ := outcomeText(reportLog(tc.log), tc.failed, outcomeBytes)
			if counts != tc.counts || !tc.failed && failures != "" || len(failures) > outcomeBytes+100 {
				t.Fatalf("counts %q, %d bytes: %q", counts, len(failures), failures)
			}
			for _, want := range tc.want {
				if !strings.Contains(failures, want) {
					t.Fatalf("missing %q in %q", want, failures)
				}
			}
			for _, reject := range tc.reject {
				if strings.Contains(failures, reject) {
					t.Fatalf("kept %q in %q", reject, failures)
				}
			}
		})
	}
	many := "=== short test summary info ===\n" + strings.Repeat("FAILED a::b - "+strings.Repeat("x", 100)+"\n", 900)
	if _, failures, _ := outcomeText(many, true, outcomeBytes); len(failures) > outcomeBytes+100 || !strings.Contains(failures, "more lines") {
		t.Fatalf("unbounded failure: %d bytes", len(failures))
	}
}

func TestSummaryKeepsEarlyFailureAcrossLogPages(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Query().Get("after") {
			case "0":
				head := []contract.Log{{Seq: 1, Attempt: 2, Text: "--- FA"}}
				if !legacy {
					send(w, contract.LogPage{Chunks: head, Next: 1})
					return
				}
				head = make([]contract.Log, contract.LogPageRows)
				for i := range head {
					head[i] = contract.Log{Seq: int64(i + 1), Attempt: 1, Text: "older attempt\n"}
				}
				head[len(head)-1].Attempt, head[len(head)-1].Text = 2, "--- FA"
				send(w, head)
			case "1", "256":
				chunks := []contract.Log{{Seq: 257, Attempt: 2, Text: "IL: TestEarly\n    expected a result\n" + strings.Repeat("ok  example/packages/that/finish/after/the/failure\n", 200)}}
				if legacy {
					send(w, chunks)
				} else {
					send(w, contract.LogPage{Chunks: chunks})
				}
			default:
				t.Errorf("unexpected log request %s", r.URL)
				http.NotFound(w, r)
			}
		}))
		c, err := client.New(client.Config{Queue: server.URL, Token: token})
		if err != nil {
			server.Close()
			t.Fatal(err)
		}
		_, detail, note := commandOutcome(t.Context(), c, contract.Job{ID: jobID, State: contract.StateFailed}, 750)
		server.Close()
		if !strings.Contains(detail, "--- FAIL: TestEarly") || !strings.Contains(detail, "expected a result") ||
			strings.Contains(detail, "older attempt") || note != fullLog(jobID) {
			t.Fatalf("legacy %t: detail %q, note %q", legacy, detail, note)
		}
	}
}

func TestOutcomeDoesNotReadDisabledLogsFromOldQueue(t *testing.T) {
	api, url := newFake(t)
	c, err := client.New(client.Config{Queue: url, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	const marker = "PRIVATE_LEGACY_OUTPUT_MARKER"
	code := 4
	j := contract.Job{ID: "job-1", State: contract.StateFailed, ExitCode: &code, Spec: contract.Spec{Logs: "none"}}
	api.logs[j.ID] = []contract.Log{{Seq: 1, Attempt: 1, Text: marker}}
	head, detail, note := commandOutcome(t.Context(), c, j, outcomeBytes)
	if !strings.Contains(head, "exit code 4") || detail != "" || note != "" {
		t.Fatalf("outcome %q, detail %q", head, detail)
	}
}

func TestMissingTools(t *testing.T) {
	log := "sh: git: command not found\nFileNotFoundError: [Errno 2] No such file or directory: 'sh'\nexec: \"no-such-tool\": executable file not found in $PATH\nprobe_tool_missing:git\n"
	if got := missingTools(log); !slices.Equal(got, []string{"git", "sh"}) {
		t.Fatalf("missing %v", got)
	}
}

// The queue's reply leaves out what the job was sent, and hears of a short
// trial's start only with its result.
func TestTrialOutcomes(t *testing.T) {
	api, url := newFake(t)
	c, err := client.New(client.Config{Queue: url, Token: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	at := func(seconds int) *time.Time { t := time.Unix(int64(1000+seconds), 0); return &t }
	code := 3
	trial := contract.Job{ID: "trial-1", State: contract.StateFailed, ExitCode: &code, AssignedAt: at(0), WorkerStartedAt: at(1), StartedAt: at(5), FinishedAt: at(5)}
	api.jobs[trial.ID] = &trial
	var out strings.Builder
	err = trialOutcomes(t.Context(), stdio{out: &out, err: &out}, c, contract.Job{ID: "job-1", State: contract.StateFailed}, []ran{{"a", trial}}, outcomeBytes)
	if exitCode(err) != 3 || !strings.Contains(err.Error(), "1 of 1 trials failed: a") || !strings.Contains(err.Error(), "with exit code 3 in 4s") {
		t.Fatalf("%v\n%s", err, &out)
	}
}

func TestModuleRetry(t *testing.T) {
	for module, pkg := range map[string]string{"numpy": "numpy", "yaml": "PyYAML", "cv2": "opencv-python-headless", "PIL": "Pillow", "private_name": ""} {
		next := moduleRetry(nil, "ModuleNotFoundError: No module named '"+module+"'\n", []string{"sh", "-c", "collect", "myce-files", "sh", "-c", "cd", "myce-cd", "./sub", "python3", "my script.py", "a'b"}, "")
		if pkg == "" {
			if strings.Contains(next, "--with") || !strings.Contains(next, "packages_distributions") {
				t.Fatal(next)
			}
		} else if !strings.HasSuffix(next, `myce run -- uv run --with `+pkg+` python3 'my script.py' 'a'\''b'`) {
			t.Fatal(next)
		}
	}
}

func TestModuleRetryKeepsCredentialsOutOfAdvice(t *testing.T) {
	c, err := client.New(client.Config{Queue: "https://example.test", Token: "fixture'fleet-token"})
	if err != nil {
		t.Fatal(err)
	}
	for _, argv := range [][]string{
		{"python3", "script.py", "--token", "fixture-token"},
		{"python3", "script.py", "fixture'fleet-token"},
		{"python3", "script.py", "--url=https://tester:fixture-password@example.test"},
	} {
		if got := moduleRetry(c, "ModuleNotFoundError: No module named 'numpy'\n", argv, ""); strings.Contains(got, "fixture-") {
			t.Fatalf("credential in outcome advice: %s", got)
		}
	}
}

func TestSummaryKeepsLastProgressRedraw(t *testing.T) {
	for _, final := range []string{"1000/1000 complete", "ERROR: shard 7 is corrupt"} {
		api, url := newFake(t)
		api.add(contract.Job{ID: jobID})
		api.logs[jobID] = []contract.Log{
			{Seq: 1, Text: strings.Repeat("updating progress 156/1000\r", 1000)},
			{Seq: 2, Text: final + "\r\n"},
		}
		c, err := client.New(client.Config{Queue: url, Token: token})
		if err != nil {
			t.Fatal(err)
		}
		_, detail, _ := commandOutcome(t.Context(), c, contract.Job{ID: jobID, State: contract.StateFailed}, outcomeBytes)
		if !strings.Contains(detail, final) || strings.Contains(detail, "156/1000") {
			t.Fatalf("summary lost final redraw %q: %.500q", final, detail)
		}
	}
}

func TestSummaryKeepsFirstFailureAndCountsAllOmittedLines(t *testing.T) {
	api, url := newFake(t)
	api.add(contract.Job{ID: jobID})
	var log strings.Builder
	for i := 1; i <= 8; i++ {
		fmt.Fprintf(&log, "--- FAIL: TestFailure%d\n", i)
		log.WriteString(strings.Repeat("ok  "+strings.Repeat("passing/", 12)+"\n", 10))
	}
	api.logs[jobID] = []contract.Log{{Seq: 1, Text: log.String()}}
	c, err := client.New(client.Config{Queue: url, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int{outcomeBytes, 750} {
		_, detail, _ := commandOutcome(t.Context(), c, contract.Job{ID: jobID, State: contract.StateFailed}, limit)
		kept, omitted := 0, 0
		for line := range strings.SplitSeq(detail, "\n") {
			var n int
			if _, err := fmt.Sscanf(line, "… %d more lines", &n); err == nil {
				omitted += n
			} else {
				kept++
			}
		}
		if !strings.Contains(detail, "--- FAIL: TestFailure1") || kept+omitted != 88 || len(detail) > limit {
			t.Fatalf("limit %d: kept %d, omitted %d: %.700q", limit, kept, omitted, detail)
		}
	}
}

func TestSummaryKeepsFatalEndAfterManyErrors(t *testing.T) {
	for _, tc := range []struct {
		name, log string
		want      []string
	}{
		{"disk quota", strings.Repeat("ERROR: earlier diagnostic before shutdown\n", 300) + "fatal: disk quota exceeded\n", []string{"fatal: disk quota exceeded"}},
		{"panic", strings.Repeat("--- FAIL: TestEarlier (0.00s)\n", 200) + "panic: unexpected panic\nexit status 2\n", []string{"panic: unexpected panic", "exit status 2"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api, url := newFake(t)
			api.add(contract.Job{ID: jobID})
			api.logs[jobID] = []contract.Log{{Seq: 1, Text: tc.log}}
			c, err := client.New(client.Config{Queue: url, Token: token})
			if err != nil {
				t.Fatal(err)
			}
			for _, limit := range []int{outcomeBytes, 750} {
				_, detail, _ := commandOutcome(t.Context(), c, contract.Job{ID: jobID, State: contract.StateFailed}, limit)
				for _, want := range tc.want {
					if !strings.Contains(detail, want) || len(detail) > limit {
						t.Errorf("limit %d: missing %q or over budget (%d bytes): %q", limit, want, len(detail), detail)
					}
				}
			}
		})
	}
}
