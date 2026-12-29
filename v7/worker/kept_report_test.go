package worker

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestFailedCommandReportsUnkeptFile(t *testing.T) {
	for _, tc := range []struct {
		name, reason  string
		mode          os.FileMode
		refusal       error
		privacy       string
		blockRecovery bool
	}{
		{name: "unreadable", mode: 0, reason: "permission denied"},
		{name: "storage refusal", mode: 0600, reason: "storage", refusal: &contract.APIError{Status: 413, Code: "file_too_large"}},
		{name: "policy changes before exit", mode: 0600, reason: "storage", privacy: "before", refusal: &contract.APIError{Status: 413, Code: "file_too_large"}},
		{name: "policy changes after release", mode: 0600, reason: "storage", privacy: "after", refusal: &contract.APIError{Status: 413, Code: "file_too_large"}},
		{name: "recovery storage unwritable", mode: 0600, reason: "storage", blockRecovery: true, refusal: &contract.APIError{Status: 413, Code: "file_too_large"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			h.xfer.refuse = tc.refusal
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
				l.KeepOnFailure = []contract.KeepFile{{Path: "report.txt"}, {Path: "absent.txt"}}
			})}})
			h.cycle()
			h.until(h.phase(ref1, contract.PhaseRunning), false)
			path := filepath.Join(h.runner.spec(0).Dirs.Work, "report.txt")
			if err := os.WriteFile(path, []byte("diagnostic"), tc.mode); err != nil {
				t.Fatal(err)
			}
			if tc.mode == 0 {
				if _, err := os.ReadFile(path); !errors.Is(err, os.ErrPermission) {
					t.Skipf("requires an unprivileged worker with Unix permissions on %s", runtime.GOOS)
				}
			}
			if tc.privacy == "before" {
				h.api.mu.Lock()
				h.api.noRetainedData = true
				h.api.mu.Unlock()
				h.cycle()
			}
			if tc.blockRecovery {
				if err := os.WriteFile(filepath.Join(h.root, "preserved"), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			h.runner.proc(0).exit(contract.Exit{Code: 37})
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			res, _ := h.api.result()
			if res.ExitCode == nil || *res.ExitCode != 37 || res.Cause == nil || res.Cause.Class != "command_exit" {
				t.Fatalf("lost the command's exit code: %+v", res)
			}
			if reason := res.Cause.Reason; !strings.Contains(reason, "report.txt") || !strings.Contains(reason, tc.reason) ||
				strings.Contains(reason, "absent.txt") || strings.Contains(reason, filepath.Dir(path)) {
				t.Errorf("missing or unsafe kept-file diagnostic: %q", reason)
			}
			if tc.refusal != nil {
				h.api.push(contract.CheckinReply{Directives: []contract.Directive{{Ref: ref1, Action: contract.ActRelease}}})
				h.cycle()
				h.untilReleased(ref1, false)
				h.cycle() // acknowledge release and forget the active attempt
				h.restart()
				h.api.mu.Lock()
				h.api.jobs = map[string]contract.Job{ref1.Job: {ID: ref1.Job, State: contract.StateFailed,
					ReleasedAttempts: map[int]string{ref1.Attempt: h.w.cfg.Node.Host}}}
				h.api.mu.Unlock()
				if tc.privacy == "after" {
					h.api.mu.Lock()
					h.api.noRetainedData = true
					h.api.mu.Unlock()
					h.cycle()
				}
				h.w.reclaimPreserved(h.ctx)
				dirs := h.runner.spec(0).Dirs
				if _, err := os.Stat(dirs.Root); !errors.Is(err, os.ErrNotExist) {
					t.Errorf("the attempt tree survived release: %v", err)
				}
				recovery := filepath.Join(h.root, "preserved", filepath.Base(dirs.Root)+".reports", "report.txt")
				data, err := os.ReadFile(recovery)
				switch {
				case tc.blockRecovery, tc.privacy != "":
					if err == nil || strings.Contains(res.Cause.Reason, "kept a local copy") && tc.privacy != "after" {
						t.Fatalf("retention should be denied: %q, %v, %q", data, err, res.Cause.Reason)
					}
				default:
					if err != nil || string(data) != "diagnostic" {
						t.Fatalf("readable local report after release: %q, %v", data, err)
					}
				}
			}
		})
	}
}

func TestRecoveredReportUploadClearsLocalCopy(t *testing.T) {
	h := newHarness(t)
	work := t.TempDir()
	report := "reports/report.txt"
	if err := os.MkdirAll(filepath.Join(work, "reports"), 0700); err != nil {
		t.Fatal(err)
	}
	local := filepath.Join(h.root, "preserved", "job-1-1.reports")
	if err := os.MkdirAll(filepath.Join(local, "reports"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{work, local} {
		if err := os.WriteFile(filepath.Join(dir, report), []byte("diagnostic"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	// Both copies exist if the first service stopped after saving the
	// recovery copy but before it recorded the result.
	h.restart()
	a := h.w.newAttempt(contract.Launch{Ref: ref1}, record{Dirs: contract.AttemptDirs{Work: work}})
	defer a.cancel()
	res := contract.AttemptResult{Outcome: contract.OutcomeJobFault}
	if !h.w.uploadKept(a, &res, []string{report}) || res.Kept[report].SHA256 == "" {
		t.Fatalf("successor did not upload the report: %+v", res)
	}
	if _, err := os.Stat(local); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("uploaded report still has a recovery directory: %v", err)
	}
}
