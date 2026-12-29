package cli

import (
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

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

func TestJobLogUsesTailAndFallsBackToPreviousQueue(t *testing.T) {
	for _, legacy := range []bool{false, true} {
		var afters []string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			query := r.URL.Query()
			if query.Get("tail") == "12" {
				if !legacy {
					send(w, contract.LogPage{Chunks: []contract.Log{{Seq: 302, Attempt: 2, Text: "second last\n"}}, Shortened: true})
					return
				}
				chunks := make([]contract.Log, 300)
				for i := range chunks {
					chunks[i] = contract.Log{Seq: int64(i + 1), Attempt: 1, Text: "previous attempt\n"}
				}
				send(w, chunks)
				return
			}
			afters = append(afters, query.Get("after"))
			if !legacy || query.Get("after") != "300" {
				t.Errorf("unexpected log request %s", r.URL)
				http.NotFound(w, r)
				return
			}
			send(w, []contract.Log{
				{Seq: 301, Attempt: 2, Text: "first line\n"},
				{Seq: 302, Attempt: 2, Text: "second last\n"},
			})
		}))
		c, err := client.New(client.Config{Queue: server.URL, Token: token})
		if err != nil {
			server.Close()
			t.Fatal(err)
		}
		tail, shortened, err := jobLog(t.Context(), c, jobID, 12)
		server.Close()
		if tail != "second last\n" || !shortened || err != nil || legacy != slices.Equal(afters, []string{"300"}) {
			t.Fatalf("legacy %t: %q, shortened %t, afters %v, err %v", legacy, tail, shortened, afters, err)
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
		next := moduleRetry("ModuleNotFoundError: No module named '"+module+"'\n", []string{"sh", "-c", "collect", "myce-files", "sh", "-c", "cd", "myce-cd", "./sub", "python3", "my script.py", "a'b"}, "")
		if pkg == "" {
			if strings.Contains(next, "--with") || !strings.Contains(next, "packages_distributions") {
				t.Fatal(next)
			}
		} else if !strings.HasSuffix(next, `myce run -- uv run --with `+pkg+` python3 'my script.py' 'a'\''b'`) {
			t.Fatal(next)
		}
	}
}
