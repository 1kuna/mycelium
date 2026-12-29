package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/v7/contract"
)

func TestCancelWaitSeesReleaseBeforeItsFirstJobRead(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		t.Run(map[bool]string{false: "by ID", true: "by key"}[keyed], func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/jobs/" + jobID + "/cancel", "/api/jobs/cancel":
					if r.URL.Path != "/api/jobs/cancel" && r.URL.Query().Get("project") != "demo" {
						t.Error("cancel by ID lost the project guard")
					}
					release := "confirmed"
					if calls.Add(1) == 1 {
						release = "pending"
					}
					_ = json.NewEncoder(w).Encode(contract.Cancellation{JobID: ptr(jobID), State: "cancelled", WillNotRun: true, Release: &release})
				case "/api/jobs/" + jobID:
					// The worker released the job before this revision was read.
					_ = json.NewEncoder(w).Encode(contract.Job{ID: jobID, Revision: 2, State: contract.StateCancelled, Spec: contract.Spec{Project: "demo"}})
				case "/api/wait":
					t.Error("wait requested an update after the release revision")
					_ = json.NewEncoder(w).Encode(contract.WaitReply{})
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			args := []string{"cancel", "--wait", "--timeout", "1s"}
			if keyed {
				args = append(args, "--project", "demo", "--key", "once")
			} else {
				args = append(args, jobID, "--project", "demo")
			}
			out, diagnostic, code := runCLI(t, srv.URL, "", args...)
			if code != 0 || !strings.Contains(out, `"release":"confirmed"`) {
				t.Fatalf("cancel exited %d: %s%s", code, out, diagnostic)
			}
		})
	}
}

func TestCancelPendingGivesRetryForAcknowledgedJob(t *testing.T) {
	for _, target := range [][]string{{jobID[:8], "--project", "demo"}, {"--project", "demo", "--key", "once"}} {
		t.Run(target[0], func(t *testing.T) {
			f, url := newFake(t)
			f.add(contract.Job{ID: jobID, Spec: contract.Spec{Project: "demo"}})
			f.cancel = contract.Cancellation{JobID: ptr(jobID), State: "cancelled", WillNotRun: true, Release: ptr("pending")}
			out, diagnostic, code := runCLI(t, url, "", append([]string{"cancel"}, target...)...)
			if code != 75 || !strings.Contains(out, `"release":"pending"`) {
				t.Fatalf("cancel exited %d: %s%s", code, out, diagnostic)
			}
			_, command, ok := strings.Cut(strings.TrimSpace(diagnostic), "Run myce ")
			if !ok {
				t.Fatalf("missing retry command: %s", diagnostic)
			}
			f.mu.Lock()
			f.cancel.Release = ptr("confirmed")
			f.mu.Unlock()
			out, diagnostic, code = runCLI(t, url, "", strings.Fields(command)...)
			if code != 0 || !strings.Contains(out, `"release":"confirmed"`) {
				t.Fatalf("retry %q exited %d: %s%s", command, code, out, diagnostic)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			if got := f.requests[len(f.requests)-1]; got != "POST /api/jobs/"+jobID+"/cancel" {
				t.Fatalf("retry targeted %s", got)
			}
		})
	}
}

func TestCancelChecksEveryJobProjectBeforeSending(t *testing.T) {
	home := project(t)
	unknown := t.TempDir()
	unnamed := t.TempDir()
	if err := os.WriteFile(filepath.Join(unnamed, "README"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	commitProject(t, unnamed)
	for _, tc := range []struct {
		name, dir, refusal string
		args, cancelled    []string
	}{
		{name: "own", dir: home, args: []string{"local"}, cancelled: []string{"local-job"}},
		{name: "foreign", dir: home, args: []string{"foreign-job"}, refusal: "myce cancel foreign-job --project other"},
		{name: "unknown checkout", dir: unknown, args: []string{"local-job"}, refusal: "myce cancel local-job --project example"},
		{name: "unnamed temporary checkout", dir: unnamed, args: []string{"default-job"}, refusal: "myce cancel default-job --project default"},
		{name: "explicit", dir: unknown, args: []string{"foreign-job", "--project", "other"}, cancelled: []string{"foreign-job"}},
		{name: "explicit mismatch", dir: home, args: []string{"foreign-job", "--project", "wrong"}, refusal: "myce cancel foreign-job --project other"},
		{name: "mixed batch", dir: home, args: []string{"local-job", "foreign-job"}, refusal: "myce cancel foreign-job --project other"},
		{name: "unknown job in batch", dir: home, args: []string{"local-job", "missing-job"}, refusal: contract.CodeJobUnknown},
		{name: "own batch", dir: home, args: []string{"local", "second-job", "local-job"}, cancelled: []string{"local-job", "second-job"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(tc.dir)
			f, url := newFake(t)
			for id, project := range map[string]string{"local-job": "example", "second-job": "example", "foreign-job": "other", "default-job": "default"} {
				f.add(contract.Job{ID: id, Spec: contract.Spec{Project: project}})
			}
			f.cancel = contract.Cancellation{WillNotRun: true, Release: ptr("confirmed")}
			out, diagnostic, code := runCLI(t, url, "", append([]string{"cancel"}, tc.args...)...)
			if tc.refusal != "" {
				if code == 0 || out != "" || !strings.Contains(diagnostic, tc.refusal) {
					t.Fatalf("exit %d: %q %q", code, out, diagnostic)
				}
			} else if code != 0 || strings.Count(out, "\n") != len(tc.cancelled) {
				t.Fatalf("exit %d: %q %q", code, out, diagnostic)
			}
			f.mu.Lock()
			defer f.mu.Unlock()
			var posted []string
			for _, request := range f.requests {
				if id, ok := strings.CutPrefix(request, "POST /api/jobs/"); ok && strings.HasSuffix(id, "/cancel") {
					posted = append(posted, strings.TrimSuffix(id, "/cancel"))
				}
			}
			if !slices.Equal(posted, tc.cancelled) {
				t.Fatalf("cancelled %v, want %v", posted, tc.cancelled)
			}
		})
	}
}

func TestPauseRequiresOwningProject(t *testing.T) {
	t.Chdir(project(t))
	f, url := newFake(t)
	f.add(contract.Job{ID: "foreign-job", Spec: contract.Spec{Project: "other"}})
	out, diagnostic, code := runCLI(t, url, "", "pause", "foreign-job", "--reason", "fixture")
	if code == 0 || out != "" || !strings.Contains(diagnostic, "--project other") {
		t.Fatalf("exit %d: %q %q", code, out, diagnostic)
	}
	f.mu.Lock()
	posted := slices.Contains(f.requests, "POST /api/jobs/foreign-job/pause")
	f.mu.Unlock()
	if posted {
		t.Fatal("sent a pause for another project")
	}
	out, diagnostic, code = runCLI(t, url, "", "pause", "foreign-job", "--reason", "fixture", "--project", "other")
	if code != 0 || !strings.Contains(out, `"project":"other"`) {
		t.Fatalf("explicit pause exited %d: %q %q", code, out, diagnostic)
	}
}

func TestCancelFindsProjectInWorktreeSubfolder(t *testing.T) {
	home := t.TempDir()
	if err := os.WriteFile(filepath.Join(home, ".gitignore"), []byte(".mycelium/\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	commitProject(t, home)
	adapter := filepath.Join(home, ".mycelium")
	if err := os.Mkdir(adapter, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(adapter, "adapter.yaml"), []byte("project: example\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	worktree := filepath.Join(t.TempDir(), "linked")
	if out, err := exec.Command("git", "-C", home, "worktree", "add", "--detach", worktree).CombinedOutput(); err != nil {
		t.Fatalf("add fixture worktree: %v %s", err, out)
	}
	subfolder := filepath.Join(worktree, "subfolder")
	if err := os.Mkdir(subfolder, 0o700); err != nil {
		t.Fatal(err)
	}
	t.Chdir(subfolder)
	f, url := newFake(t)
	f.add(contract.Job{ID: jobID, Spec: contract.Spec{Project: "example"}})
	f.cancel = contract.Cancellation{JobID: ptr(jobID), WillNotRun: true, Release: ptr("confirmed")}
	out, diagnostic, code := runCLI(t, url, "", "cancel", jobID)
	if code != 0 || !strings.Contains(out, `"release":"confirmed"`) {
		t.Fatalf("worktree cancellation exited %d: %q %q", code, out, diagnostic)
	}
}
