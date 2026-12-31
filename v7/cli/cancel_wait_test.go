package cli

import (
	"bytes"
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
	adapter := filepath.Join(unknown, "adapter")
	subfolder := filepath.Join(adapter, "subfolder")
	if err := os.MkdirAll(filepath.Join(adapter, ".mycelium"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(subfolder, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(adapter, ".mycelium", "adapter.yaml"), []byte("project: example\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, dir                string
		args, refusal, cancelled []string
	}{
		{name: "own", dir: home, args: []string{"local"}, cancelled: []string{"local-job"}},
		{name: "loose adapter subfolder", dir: subfolder, args: []string{"local"}, cancelled: []string{"local-job"}},
		{name: "foreign", dir: home, args: []string{"foreign-job"}, refusal: []string{"myce cancel foreign-job --project other"}},
		{name: "unknown folder", dir: unknown, args: []string{"local-job"}, refusal: []string{"myce cancel local-job --project example"}},
		{name: "default job from unknown folder", dir: unknown, args: []string{"default-job"}, refusal: []string{"myce cancel default-job --project default"}},
		{name: "explicit", dir: unknown, args: []string{"foreign-job", "--project", "other"}, cancelled: []string{"foreign-job"}},
		{name: "explicit mismatch", dir: home, args: []string{"foreign-job", "--project", "wrong"}, refusal: []string{"myce cancel foreign-job --project other"}},
		{name: "same-project batch refusal", dir: unknown, args: []string{"local", "second-job", "--wait", "--timeout", "30s"}, refusal: []string{
			"myce cancel local-job second-job --project example --timeout 30s --wait",
		}},
		{name: "mixed batch", dir: home, args: []string{"local-job", "foreign-job", "second-job", "--wait", "--timeout", "30s"}, refusal: []string{
			"myce cancel local-job second-job --project example --timeout 30s --wait",
			"myce cancel foreign-job --project other --timeout 30s --wait",
		}},
		{name: "unknown job in batch", dir: home, args: []string{"local-job", "missing-job"}, refusal: []string{contract.CodeJobUnknown}},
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
			if len(tc.refusal) != 0 {
				if code == 0 || out != "" {
					t.Fatalf("exit %d: %q %q", code, out, diagnostic)
				}
				for _, want := range tc.refusal {
					if !strings.Contains(diagnostic, want) {
						t.Fatalf("refusal %q is missing %q", diagnostic, want)
					}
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
	args := []string{"pause", "foreign-job", "--reason", "fixture reason\nsecond line", "--until", "2030-01-01T00:00:00Z", "--yield", "--confirm-restart"}
	out, diagnostic, code := runCLI(t, url, "", args...)
	want := "myce pause foreign-job --project other --confirm-restart --until '2030-01-01T00:00:00Z' --yield --reason TEXT"
	if code == 0 || out != "" || !strings.Contains(diagnostic, want) || strings.Contains(diagnostic, "fixture reason") {
		t.Fatalf("exit %d: %q %q", code, out, diagnostic)
	}
	f.mu.Lock()
	posted := slices.Contains(f.requests, "POST /api/jobs/foreign-job/pause")
	f.mu.Unlock()
	if posted {
		t.Fatal("sent a pause for another project")
	}
	out, diagnostic, code = runCLI(t, url, "", append(args, "--project", "other")...)
	if code != 0 || !strings.Contains(out, `"project":"other"`) {
		t.Fatalf("explicit pause exited %d: %q %q", code, out, diagnostic)
	}
}

func TestJobControlRecoveryCommands(t *testing.T) {
	for _, tc := range []struct {
		args                []string
		code, message, want string
	}{
		{[]string{"pause", "--reason", "fixture"}, "job_pause_conflict", "use --yield to pause a running job",
			"myce pause " + jobID + " --project demo --reason TEXT --yield"},
		{[]string{"pause", "--reason", "fixture", "--yield"}, "job_yield_confirmation_required", "confirm_restart is required",
			"myce pause " + jobID + " --project demo --yield --reason TEXT --confirm-restart"},
	} {
		t.Run(tc.code, func(t *testing.T) {
			for _, explicit := range []bool{false, true} {
				var retry atomic.Bool
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet {
						send(w, contract.Job{ID: jobID, State: contract.StateRunning, Spec: contract.Spec{Project: "demo"}})
						return
					}
					if retry.Load() {
						var req contract.PauseJobRequest
						if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Reason != "TEXT" ||
							!req.Yield || req.ConfirmRestart != (tc.code == "job_yield_confirmation_required") {
							t.Errorf("retry sent %+v (%v)", req, err)
						}
						send(w, struct{}{})
						return
					}
					w.WriteHeader(http.StatusConflict)
					send(w, contract.APIError{Code: tc.code, Message: tc.message})
				}))
				t.Cleanup(srv.Close)
				args := slices.Concat(tc.args, []string{jobID, "--project", "demo"})
				defaultQueue, want := srv.URL, tc.want
				if explicit {
					defaultQueue = "http://127.0.0.1:1"
					args = append(args, "--queue", srv.URL)
					want += " --queue " + shellWord(srv.URL)
				}
				_, diagnostic, code := runCLI(t, defaultQueue, "", args...)
				if code == 0 || !strings.HasSuffix(strings.TrimSpace(diagnostic), want) || strings.Contains(diagnostic, "fixture") {
					t.Fatalf("exit %d, diagnostic %q, want %q", code, diagnostic, want)
				}
				retry.Store(true)
				if _, diagnostic, code := runCLI(t, defaultQueue, "", recoveryArgs(t, want)...); code != 0 {
					t.Fatalf("printed retry exited %d: %s", code, diagnostic)
				}
			}
		})
	}
}

func TestLowPriorityRecoveryUsesSubmissionOrigin(t *testing.T) {
	for _, tc := range []struct{ origin, want string }{
		{"job_spec", "set submission_key: NEW, job_priority: low, and advanced.preemptible: true"},
		{"command", "--key NEW --priority low --preemptible"},
		{"adapter", "--key NEW --priority low --preemptible"},
		{"", "submit a replacement with a fresh key and allow it to restart from scratch"},
	} {
		t.Run(tc.origin, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					send(w, contract.Job{ID: jobID, Spec: contract.Spec{Project: "demo", AuthoringOrigin: tc.origin}})
					return
				}
				w.WriteHeader(http.StatusConflict)
				send(w, contract.APIError{Code: "job_priority_invalid"})
			}))
			t.Cleanup(srv.Close)
			_, diagnostic, code := runCLI(t, srv.URL, "", "priority", jobID, "--project", "demo", "--priority", "low")
			if code == 0 || !strings.Contains(diagnostic, "If restarting is safe") || !strings.Contains(diagnostic, tc.want) ||
				(tc.origin == "job_spec" || tc.origin == "") && strings.Contains(diagnostic, "--key") {
				t.Fatalf("exit %d, diagnostic %q, want %q", code, diagnostic, tc.want)
			}
		})
	}
}

// Let the shell parse exactly what the CLI printed, then replay those arguments
// through Main without invoking a system-installed Mycelium.
func recoveryArgs(t *testing.T, command string) []string {
	t.Helper()
	out, err := exec.Command("sh", "-c", `myce() { printf '%s\0' "$@"; }; `+command).Output()
	if err != nil {
		t.Fatalf("parse printed command %q: %v", command, err)
	}
	return strings.Split(string(bytes.TrimSuffix(out, []byte{0})), "\x00")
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
