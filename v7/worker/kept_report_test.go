package worker

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

func TestFailedCommandSkipsOnlyEmptyReturnedFiles(t *testing.T) {
	for _, tc := range []struct {
		name, marker, edit string
		attempt            int
		wantArchive        bool
	}{
		{name: "nothing to return", attempt: 1},
		{name: "ignored output notice", attempt: 1, marker: "ignored/\n", wantArchive: true},
		{name: "empty edited file", attempt: 1, edit: "edited.txt", wantArchive: true},
		{name: "empty retry masks earlier archive", attempt: 2, wantArchive: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			ref := contract.AttemptRef{Job: ref1.Job, Attempt: tc.attempt}
			h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref, func(l *contract.Launch) {
				l.Outputs = map[string]string{contract.WrittenFiles: "results"}
				l.KeepOnFailure = []contract.KeepFile{{Path: contract.WrittenFiles}, {Path: "report.txt"}}
			})}})
			h.cycle()
			h.until(h.phase(ref, contract.PhaseRunning), false)
			dir := h.runner.spec(0).Dirs.Work
			var archive bytes.Buffer
			tw := tar.NewWriter(&archive)
			if tc.edit != "" {
				if err := tw.WriteHeader(&tar.Header{Name: tc.edit, Mode: 0600}); err != nil {
					t.Fatal(err)
				}
			}
			if err := tw.WriteHeader(&tar.Header{Name: ".myce-left", Mode: 0600, Size: int64(len(tc.marker))}); err != nil {
				t.Fatal(err)
			}
			if _, err := tw.Write([]byte(tc.marker)); err != nil {
				t.Fatal(err)
			}
			if err := tw.Close(); err != nil {
				t.Fatal(err)
			}
			for name, data := range map[string][]byte{contract.WrittenFiles: archive.Bytes(), "report.txt": nil} {
				if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			h.runner.proc(0).exit(contract.Exit{Code: 7})
			h.until(func() bool { _, ok := h.api.result(); return ok }, false)
			res, _ := h.api.result()
			_, keptArchive := res.Kept[contract.WrittenFiles]
			if keptArchive != tc.wantArchive || res.Kept["report.txt"].SHA256 == "" || res.ExitCode == nil || *res.ExitCode != 7 {
				t.Fatalf("unexpected failed attempt: %+v", res)
			}
		})
	}
}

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

type keptRetryQueue struct {
	*fakeAPI
	afterRefusal func() error
}

func (q *keptRetryQueue) Complete(ctx context.Context, r contract.AttemptResult) error {
	err := q.fakeAPI.Complete(ctx, r)
	var api *contract.APIError
	if errors.As(err, &api) && api.Code == contract.CodeFileStoreBusy {
		if err := q.afterRefusal(); err != nil {
			return err
		}
	}
	return err
}

func TestFailedCommandCompletesWhenKeptRecordCannotBeUpdated(t *testing.T) {
	h := makeHarness(t)
	h.api.busy = 1
	blocked := recordPath(h.root, ref1) + ".tmp"
	api := &keptRetryQueue{fakeAPI: h.api, afterRefusal: func() error {
		h.xfer.mu.Lock()
		h.xfer.refuse = &contract.APIError{Status: 413, Code: "file_too_large"}
		h.xfer.mu.Unlock()
		return os.Mkdir(blocked, 0700)
	}}
	cfg := h.config()
	cfg.API = api
	h.bootWith(cfg)
	h.api.push(contract.CheckinReply{Directives: []contract.Directive{start(ref1, func(l *contract.Launch) {
		l.KeepOnFailure = []contract.KeepFile{{Path: "report.txt"}}
	})}})
	h.cycle()
	h.until(h.phase(ref1, contract.PhaseRunning), false)
	if err := os.WriteFile(filepath.Join(h.runner.spec(0).Dirs.Work, "report.txt"), []byte("report"), 0600); err != nil {
		t.Fatal(err)
	}
	h.runner.proc(0).exit(contract.Exit{Code: 37})
	h.until(func() bool { _, ok := h.api.result(); return ok }, true)
	res, _ := h.api.result()
	if res.ExitCode == nil || *res.ExitCode != 37 || len(res.Kept) != 0 || res.Cause == nil || !strings.Contains(res.Cause.Reason, "report.txt") {
		t.Fatalf("wrong failure after lost upload: %+v", res)
	}
}

type keptReportNoRoom struct{ fakeSweeper }

func (keptReportNoRoom) Need(context.Context, string, uint64) (contract.DiskReservation, error) {
	return nil, files.ErrNoRoom
}

func TestKeptReportRecoveryRespectsFreeSpaceFloor(t *testing.T) {
	h := makeHarness(t)
	cfg := h.config()
	cfg.Sweeper = keptReportNoRoom{}
	h.bootWith(cfg)
	a := h.w.newAttempt(contract.Launch{Ref: ref1}, record{})
	defer a.cancel()
	path := filepath.Join(t.TempDir(), "report.txt")
	if err := os.WriteFile(path, []byte("report"), 0600); err != nil {
		t.Fatal(err)
	}
	source, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if note := h.w.saveKeptReport(a, "report.txt", source); !strings.Contains(note, "could not save") {
		t.Fatalf("expected a refused local copy: %q", note)
	}
	if _, err := os.Stat(h.w.keptReportDir(ref1)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("report consumed reserved space: %v", err)
	}
}
