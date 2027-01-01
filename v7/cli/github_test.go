package cli

import (
	"archive/tar"
	"bytes"
	"io"
	"net/url"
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
		{"archive", "", "frozen files do not match"},
		{"piece-input", "", "per-piece inputs can replace checkout files"},
		{"automatic-piece-input", "", ""},
		{"ignored-adapter", "", "adapter must match"},
		{"replacement", "", "frozen files do not match"},
		{"local-attributes", "", "frozen files do not match"},
		{"global-smudge", "", "frozen files do not match"},
		{"lfs-filter", "", "frozen files do not match"},
		{"umask-group", "success", ""},
		{"umask-execute", "", "frozen files do not match"},
		{"partial-clone", "success", ""},
		{"ignored-lock", "", "frozen files do not match"},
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
		{"alternate-other-entry", "success", ""},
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
			checkArchive, scriptPrefix := false, ""
			switch tc.name {
			case "non-github":
				git("remote", "set-url", "origin", "https://example.invalid/demo.git")
			case "ignored-adapter":
				git("rm", "--cached", ".mycelium/adapter.yaml")
				write(".gitignore", ".mycelium/\n")
				commitProject(t, ".")
			case "local-attributes":
				write(".git/info/attributes", "job.yaml export-ignore\n")
			case "global-smudge", "lfs-filter", "umask-group", "umask-execute":
				checkArchive = true
				if err := os.Mkdir("tests", 0755); err != nil {
					t.Fatal(err)
				}
				write("tests/check.sh", "echo canonical\n")
				if err := os.Chmod("tests/check.sh", 0755); err != nil {
					t.Fatal(err)
				}
				switch tc.name {
				case "global-smudge", "lfs-filter":
					filter := "check"
					config := filepath.Join(dir, "gitconfig")
					t.Setenv("GIT_CONFIG_GLOBAL", config)
					scriptPrefix = "expanded\n"
					if tc.name == "lfs-filter" {
						filter = "lfs"
						if _, err := exec.LookPath("git-lfs"); err == nil {
							git("lfs", "install", "--skip-repo")
							scriptPrefix = "echo canonical\n"
							t.Log("using Git LFS installed in the test's global Git config")
						} else {
							write("tests/check.sh", "version https://git-lfs.github.com/spec/v1\noid sha256:0000000000000000000000000000000000000000000000000000000000000000\nsize 10\n")
							if err := os.Chmod("tests/check.sh", 0755); err != nil {
								t.Fatal(err)
							}
							t.Log("using an LFS pointer with a fixture filter")
						}
					}
					if scriptPrefix == "expanded\n" {
						write(config, "[filter \""+filter+"\"]\n    smudge = sed s/^.*$/expanded/\n")
					}
					write(".gitattributes", "tests/check.sh filter="+filter+"\n")
				case "umask-group":
					git("config", "tar.umask", "0077")
				case "umask-execute":
					git("config", "tar.umask", "0100")
				}
				commitProject(t, ".")
			case "partial-clone":
				checkArchive = true
				blob := git("rev-parse", "HEAD:job.yaml")
				git("config", "uploadpack.allowFilter", "true")
				source, err := os.Getwd()
				if err != nil {
					t.Fatal(err)
				}
				clone := filepath.Join(dir, "partial")
				git("clone", "-q", "--no-checkout", "--filter=blob:none", (&url.URL{Scheme: "file", Path: source}).String(), clone)
				t.Chdir(clone)
				git("remote", "rename", "origin", "promisor")
				git("remote", "add", "origin", "git@github.com:example/demo.git")
				git("sparse-checkout", "set", "--no-cone", "/.mycelium/adapter.yaml", "/.gitignore")
				git("checkout", "-q")
				check := exec.Command("git", "cat-file", "-e", blob)
				check.Env = append(check.Environ(), "GIT_ALLOW_PROTOCOL=")
				if err := check.Run(); err == nil {
					t.Fatal("partial clone already has the test blob")
				}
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
			case "alternate-declared", "alternate-other-entry":
				recipe := "project: example\nentries:\n  report:\n    run: {command: [echo, report]}\n"
				if tc.name == "alternate-other-entry" {
					recipe += "  other:\n    github_status: unit\n    run: {command: [echo, other]}\n"
				} else {
					recipe += "    github_status: unit\n"
				}
				write(".mycelium/alternate.yaml", recipe)
				commitProject(t, ".")
				args = append(args, "--adapter", ".mycelium/alternate.yaml")
			case "invalid-name":
				args[2] = "Suite_private"
			case "credential":
				args[2] = token
			}
			automatic := strings.HasPrefix(tc.name, "automatic")
			pieceInput := strings.HasSuffix(tc.name, "piece-input")
			if automatic {
				args = args[:1]
			}
			if automatic && !pieceInput || strings.HasPrefix(tc.name, "declared-") || tc.name == "duplicate-status" {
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
			if pieceInput {
				if err := os.MkdirAll(".myce-pieces/a", 0755); err != nil {
					t.Fatal(err)
				}
				write(".gitattributes", ".myce-pieces/a/check.sh export-ignore\n")
				write(".myce-pieces/a/check.sh", "exit 0\n")
				write("check.sh", "exit 17\n")
				recipe := "project: example\nentries:\n  report:\n    run: {command: [sh, check.sh]}\n    pieces: [{key: a, inputs: {check.sh: .myce-pieces/a/check.sh}}]\n"
				if automatic {
					recipe += "    github_status: unit\n"
				}
				write(".mycelium/adapter.yaml", recipe)
				commitProject(t, ".")
			}
			sha := git("rev-parse", "HEAD")
			t.Setenv("TEST_SHA", sha)
			f, queue := newFake(t)
			f.finish = func(j *contract.Job) {
				j.State = contract.StateSucceeded
				if pieceInput && j.Spec.Files[contract.PiecePrefix+"a/check.sh"].SHA256 == "" {
					t.Error("the per-piece input did not reach the queue")
				}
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
			if checkArchive {
				got := firstUploadedSource(t, f)
				plain, plainURL := newFake(t)
				plain.finish = f.finish
				if _, diag, code := runCLI(t, plainURL, "", "run", "--summary", "--entry", "report", "--key", "ordinary"); code != 0 {
					t.Fatalf("ordinary run exited %d: %s", code, diag)
				}
				if want := firstUploadedSource(t, plain); !bytes.Equal(got, want) {
					t.Fatal("enabling reporting changed the frozen archive")
				}
				if scriptPrefix != "" {
					tr := tar.NewReader(bytes.NewReader(got))
					for {
						h, err := tr.Next()
						if err != nil {
							t.Fatalf("missing smudged script: %v", err)
						}
						if h.Name == "tests/check.sh" {
							data, err := io.ReadAll(tr)
							if err != nil || !strings.HasPrefix(string(data), scriptPrefix) {
								t.Fatalf("archive did not apply the global smudge filter: %q, %v", data, err)
							}
							break
						}
					}
				}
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

func firstUploadedSource(t *testing.T, f *fakeAPI) []byte {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, job := range f.jobs {
		if data := f.blobs[job.Spec.Files[contract.SourceBundle].SHA256]; len(data) > 0 {
			return data
		}
	}
	t.Fatal("no source bundle reached the queue")
	return nil
}
