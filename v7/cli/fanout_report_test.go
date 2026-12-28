package cli

import (
	"fmt"
	"strings"
	"testing"

	"mycelium/v7/author"
	"mycelium/v7/contract"
)

func TestReportsFindFailedPiecesAndGiveOverflowLogs(t *testing.T) {
	for _, mode := range []string{"wait", "run --summary", "run --wait"} {
		for _, allFail := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/all_fail=%t", mode, allFail), func(t *testing.T) {
				f, url := newFake(t)
				fan := &contract.FanOutState{Results: map[string]contract.PieceResult{}}
				f.add(contract.Job{ID: jobID, State: contract.StateFailed, Reason: "one or more pieces failed; command_failed: the command exited with code 7", DiagnosticCode: "pieces_failed", FanOut: fan})
				f.keys["fanout"] = jobID
				var failed []string
				for i := 1; i <= 10; i++ {
					id, key := fmt.Sprintf("child-%02d", i), fmt.Sprintf("part-%02d", i)
					fan.Children = append(fan.Children, id)
					piece := contract.Job{ID: id, Attempt: 1, State: contract.StateSucceeded, Batch: &contract.BatchState{
						Parent: jobID, Pieces: []contract.FanOutPiece{{Key: key}},
					}}
					if i == 10 || allFail {
						piece.State, piece.ExitCode, piece.Reason = contract.StateFailed, ptr(7), "the command exited with code 7"
						f.logs[id] = []contract.Log{{Seq: 1, Attempt: 1, Text: "error: " + key + " input rejected\n"}}
						failed = append(failed, id)
					} else {
						fan.Results[key] = contract.PieceResult{Execution: contract.AttemptRef{Job: id}}
					}
					f.add(piece)
				}
				args := strings.Fields(mode)
				if mode == "wait" {
					args = append(args, jobID)
				} else {
					args = append(args, "--portable=false", "--key", "fanout", "--", "true")
				}
				_, diag, code := runCLI(t, url, "", args...)
				if code != 1 || strings.Contains(diag, "the command exited with code") || strings.Contains(diag, "fix the reported cause and resubmit") {
					t.Fatalf("exit %d: %s", code, diag)
				}
				for _, id := range failed {
					key := strings.Replace(id, "child", "part", 1)
					if !strings.Contains(diag, "error: "+key+" input rejected") && !strings.Contains(diag, id) {
						t.Errorf("missing %s in %s", id, diag)
					}
				}
				if !allFail && !strings.Contains(diag, "error: part-10 input rejected") {
					t.Errorf("last failure has no excerpt: %s", diag)
				}
				if allFail && (!strings.Contains(diag, "myce logs child-09") || !strings.Contains(diag, "child-10")) {
					t.Errorf("missing overflow commands: %s", diag)
				}
			})
		}
	}
}

func TestWaitNamesLogsBeyondExcerptBudget(t *testing.T) {
	f, url := newFake(t)
	args := []string{"wait", "--summary"}
	for i := 1; i <= 10; i++ {
		id := fmt.Sprintf("failure-%02d", i)
		f.add(contract.Job{ID: id, State: contract.StateFailed, Attempt: 1, ExitCode: ptr(7)})
		f.logs[id] = []contract.Log{{Seq: 1, Attempt: 1, Text: "error: " + id + "\n"}}
		args = append(args, id)
	}
	_, diag, code := runCLI(t, url, "", args...)
	if code != 1 || !strings.Contains(diag, "myce logs failure-09") || !strings.Contains(diag, "failure-10") {
		t.Fatalf("exit %d: %s", code, diag)
	}
}

func TestSuccessfulRunKeepsReportNotesOffStdout(t *testing.T) {
	f, url := newFake(t)
	f.add(contract.Job{ID: jobID, State: contract.StateSucceeded})
	f.keys["unicode"] = jobID
	f.logs[jobID] = []contract.Log{{Seq: 1, Attempt: 1, Text: strings.Repeat("noise\n", 1200) +
		"10%\r100%\nمی\u200cروم 👩\u200d💻 \u202e\a\n"}}
	out, diag, code := runCLI(t, url, "", "run", "--summary", "--portable=false", "--key", "unicode", "--", "true")
	if code != 0 || !strings.Contains(out, "100%\nمی\u200cروم 👩\u200d💻 \\u202e\\a") ||
		strings.Contains(out, "10%") || strings.Contains(out, "more lines") || strings.Contains(out, "full log:") || !strings.Contains(diag, "full log: myce logs "+jobID) {
		t.Fatalf("exit %d: stdout %q, stderr %q", code, out, diag)
	}
}

func TestReturnedDiagnosticsStillMentionsOtherKeptFiles(t *testing.T) {
	j := contract.Job{ID: jobID, State: contract.StateFailed, Attempt: 1, KeptFiles: map[int]contract.FileManifest{
		1: {author.WrittenFiles: {}},
	}}
	if next := afterFileReturn(j).FailureRecovery(); next != "" {
		t.Fatalf("already returned: %q", next)
	}
	j.KeptFiles[1]["other.txt"] = contract.FileRef{}
	if next := afterFileReturn(j).FailureRecovery(); !strings.Contains(next, "myce result "+jobID+" --attempt 1") {
		t.Fatalf("other diagnostics: %q", next)
	}
}

func TestLargeFailureReportGroupsPiecesAndBatchesReads(t *testing.T) {
	for _, logs := range []string{"", "none"} {
		t.Run("logs="+logs, func(t *testing.T) {
			f, url := newFake(t)
			fan := &contract.FanOutState{}
			f.add(contract.Job{ID: jobID, State: contract.StateFailed, FanOut: fan, Spec: contract.Spec{Logs: logs}})
			for i := 1; i <= 200; i++ {
				id := fmt.Sprintf("piece-%03d", i)
				fan.Children = append(fan.Children, id)
				code, reason := 7, "the command exited with code 7"
				if i == 199 {
					code, reason = 53, "the fixture ran out of quota"
				}
				f.add(contract.Job{ID: id, State: contract.StateFailed, ExitCode: ptr(code), Reason: reason, Attempt: 1})
				f.logs[id] = []contract.Log{{Seq: 1, Attempt: 1, Text: "fixture log body\n"}}
			}
			_, diag, code := runCLI(t, url, "", "wait", "--summary", "--timeout", "3s", jobID)
			if code != 1 || len(diag) > outcomeBytes ||
				!strings.Contains(diag, "191 more failed with exit code 7:") ||
				!strings.Contains(diag, "1 more failed with exit code 53. the fixture ran out of quota: piece-199") {
				t.Fatalf("exit %d, %d byte report:\n%s", code, len(diag), diag)
			}
			var snapshots, reads, logReads int
			for _, request := range f.requests {
				switch {
				case request == "POST /api/wait":
					snapshots++
				case strings.HasSuffix(request, "/logs"):
					logReads++
				case strings.HasPrefix(request, "GET /api/jobs/"):
					reads++
				}
			}
			wantLogs := readBack
			if logs == "none" {
				wantLogs = 0
			}
			if snapshots != 2 || reads != 1+readBack || logReads != wantLogs {
				t.Fatalf("requests: %d snapshots, %d jobs, %d logs", snapshots, reads, logReads)
			}
			if wantLogs == 0 && (strings.Contains(diag, "fixture log body") || strings.Contains(diag, "myce logs")) {
				t.Fatalf("logs disabled:\n%s", diag)
			}
			t.Log(diag)
		})
	}
}
