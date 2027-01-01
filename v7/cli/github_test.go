package cli

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

func TestGitHubStatus(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fake gh is a shell script")
	}
	for _, tc := range []struct {
		name, status, skip string
	}{
		{"pass", "success", ""},
		{"fail", "failure", ""},
		{"cancel", "error", ""},
		{"outage", "success", "could not write"},
		{"no-pr", "", "open PR"},
		{"lookup-error", "", "could not check"},
		{"non-github", "", "origin must point"},
		{"reused", "success", ""},
		{"dirty", "", "must be clean"},
		{"archive", "", "fresh snapshot"},
		{"ignored-adapter", "", "adapter must match"},
		{"replacement", "", "local Git replacements"},
		{"local-attributes", "success", ""},
		{"ignored-lock", "", "fresh snapshot"},
		{"detached", "", "attached checkout"},
		{"no-opt-in", "", ""},
		{"automatic", "success", ""},
		{"automatic-dirty", "", ""},
		{"automatic-outage", "success", ""},
		{"automatic-args", "", ""},
		{"declared-explicit", "success", ""},
		{"declared-override", "", "reserved for the saved entry"},
		{"declared-other-entry", "", "reserved for its saved entry"},
		{"declared-command", "", "reserved for its saved entry"},
		{"alternate-declared", "", "reserved for its saved entry"},
		{"duplicate-status", "", ""},
		{"invalid-name", "", "short, public suite name"},
		{"credential", "", "short, public suite name"},
		{"command", "success", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(project(t))
			git := func(args ...string) string {
				t.Helper()
				out, err := exec.Command("git", args...).CombinedOutput()
				if err != nil {
					t.Fatalf("git: %v %s", err, out)
				}
				return strings.TrimSpace(string(out))
			}
			write := func(name, data string) {
				t.Helper()
				if err := os.WriteFile(name, []byte(data), 0600); err != nil {
					t.Fatal(err)
				}
			}
			git("remote", "add", "origin", "git@github.com:example/demo.git")
			dir := t.TempDir()
			log := filepath.Join(dir, "posts")
			t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("POSTS", log)
			t.Setenv("CASE", tc.name)
			write(filepath.Join(dir, "gh"), `#!/bin/sh
echo private-diagnostic >&2
if [ "$4" = "--method" ]; then
  echo "$*" >> "$POSTS"
  case "$CASE" in *outage) exit 1;; esac
else
  case "$CASE" in
    no-pr) exit 0;;
    lookup-error) exit 1;;
  esac
  printf '%s\n' "$TEST_SHA"
fi
`)
			if err := os.Chmod(filepath.Join(dir, "gh"), 0700); err != nil {
				t.Fatal(err)
			}
			args := []string{"run", "--github-status", "unit"}
			switch tc.name {
			case "non-github":
				git("remote", "set-url", "origin", "https://example.invalid/demo.git")
			case "ignored-adapter":
				git("rm", "--cached", ".mycelium/adapter.yaml")
				write(".gitignore", ".mycelium/\n")
				commitProject(t, ".")
			case "local-attributes":
				write(".git/info/attributes", "job.yaml export-ignore\n")
			case "replacement":
				old := git("rev-parse", "HEAD")
				write("job.yaml", "replacement")
				commitProject(t, ".")
				replacement := git("rev-parse", "HEAD")
				git("reset", "--hard", old)
				git("replace", old, replacement)
			case "ignored-lock":
				write(".gitignore", ".mycelium/receipts/\nrequirements.txt\n")
				write("requirements.txt", "example==1.0\n")
				write(".mycelium/adapter.yaml", "project: example\nentries:\n  report:\n    environment: {backend: uv, lock_file: requirements.txt}\n    run: {command: [\"true\"]}\n")
				commitProject(t, ".")
			case "archive":
				args = append(args, "--input", "source.tar=job.yaml")
			case "dirty":
				write("job.yaml", "edit")
			case "no-opt-in":
				args = args[:1]
			case "alternate-declared":
				write(".mycelium/alternate.yaml", "project: example\nentries:\n  report:\n    github_status: unit\n    run: {command: [echo, report]}\n")
				commitProject(t, ".")
				args = append(args, "--adapter", ".mycelium/alternate.yaml")
			case "invalid-name":
				args[2] = "Suite_private"
			case "credential":
				args[2] = token
			}
			automatic := strings.HasPrefix(tc.name, "automatic")
			if automatic || strings.HasPrefix(tc.name, "declared-") || tc.name == "duplicate-status" {
				if automatic {
					args = args[:1]
				}
				other := ""
				if tc.name == "duplicate-status" {
					other = "    github_status: unit\n"
				}
				write(".mycelium/adapter.yaml", "project: example\nentries:\n  report:\n    github_status: unit\n    inputs: {job.yaml: job.yaml}\n    run: {command: [echo, report]}\n  other:\n"+other+"    run: {command: [echo, other]}\n")
				commitProject(t, ".")
				if tc.name == "automatic-dirty" {
					write("untracked", "edit")
				}
			}
			sha := git("rev-parse", "HEAD")
			t.Setenv("TEST_SHA", sha)
			f, queue := newFake(t)
			f.finish = func(j *contract.Job) {
				j.State = contract.StateSucceeded
				switch tc.name {
				case "pass":
					if err := exec.Command("git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "commit", "-qm", "next", "--allow-empty").Run(); err != nil {
						t.Errorf("move HEAD: %v", err)
					}
				case "fail":
					j.State, j.ExitCode = contract.StateFailed, ptr(17)
				case "cancel":
					j.State = contract.StateCancelled
				}
			}
			switch tc.name {
			case "command", "declared-command":
				args = append(args, "--portable", "--wait", "--", "echo", "ok")
			case "detached":
				args = append(args, "--detach", "--entry", "report")
			case "declared-other-entry":
				args = append(args, "--summary", "--entry", "other")
			default:
				args = append(args, "--summary", "--entry", "report")
			}
			if tc.name == "automatic-args" || tc.name == "declared-override" {
				args = append(args, "--", "different")
			}
			if tc.name == "reused" {
				if _, diag, code := runCLI(t, queue, "", "run", "--summary", "--entry", "report"); code != 0 {
					t.Fatalf("first run exited %d: %s", code, diag)
				}
			}
			out, diag, code := runCLI(t, queue, "", args...)
			wantCode := 0
			switch tc.name {
			case "fail":
				wantCode = 17
			case "cancel":
				wantCode = 1
			case "duplicate-status":
				wantCode = exitUsage
				if !strings.Contains(diag, "different GitHub status names") {
					t.Fatalf("diagnostic: %s", diag)
				}
			}
			if code != wantCode {
				t.Fatalf("exit %d, want %d: %s %s", code, wantCode, out, diag)
			}
			if strings.Contains(out+diag, "private-diagnostic") || strings.Contains(out+diag, token) {
				t.Fatal("private output leaked")
			}
			if tc.skip == "" && strings.Contains(diag, "GitHub status skipped:") ||
				tc.skip != "" && (strings.Count(diag, "GitHub status skipped:") != 1 || !strings.Contains(diag, tc.skip)) {
				t.Fatalf("diagnostic: %s", diag)
			}
			got, _ := os.ReadFile(log)
			want := ""
			if tc.status != "" {
				want = "api --hostname github.com --method POST --silent repos/example/demo/statuses/" + sha + " -f state=" + tc.status + " -f context=mycelium/unit\n"
			}
			if string(got) != want {
				t.Fatalf("posts %q, want %q: %s", got, want, diag)
			}
		})
	}
}
