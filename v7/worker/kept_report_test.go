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
		name, reason string
		mode         os.FileMode
		refusal      error
	}{
		{name: "unreadable", mode: 0, reason: "permission denied"},
		{name: "storage refusal", mode: 0600, reason: "storage", refusal: &contract.APIError{Status: 413, Code: "file_too_large"}},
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
				h.w.reclaimPreserved(h.ctx)
				if data, err := os.ReadFile(path); err != nil || string(data) != "diagnostic" {
					t.Fatalf("readable local report after release: %q, %v", data, err)
				}
			}
		})
	}
}
