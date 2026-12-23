package author

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func checkout(t *testing.T, files map[string]string) (string, func(...string) string) {
	t.Helper()
	dir := t.TempDir()
	run := func(args ...string) string {
		t.Helper()
		out, err := exec.Command("git", append([]string{"-C", dir, "-c", "user.name=t", "-c", "user.email=t@example.invalid"}, args...)...).CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v %s", args, err, out)
		}
		return string(out)
	}
	run("init", "-q")
	writeFiles(t, dir, files)
	run("add", "-A")
	run("commit", "-qm", "fixture")
	return dir, run
}

func writeFiles(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, data := range files {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
}

// A project needs no commit at all.
func TestWorktreeWithoutCommit(t *testing.T) {
	dir := t.TempDir()
	if out, err := exec.Command("git", "init", "-q", dir).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	writeFiles(t, dir, map[string]string{"a.py": "1"})
	tree, sent, err := worktree(context.Background(), dir, source{}, false)
	if err != nil || tree == "" || sent.Base != "" || !slices.Equal(sent.Added, []string{"a.py"}) {
		t.Fatalf("%q %+v %v", tree, sent, err)
	}
}

// A job gets the files on disk, whatever is staged, and never an ignored
// file, a credential or a nested repository. The checkout stays as it was.
func TestSnapshotWorktree(t *testing.T) {
	ctx := context.Background()
	dir, run := checkout(t, map[string]string{".gitignore": "*.log\n", "keep.py": "1", "edit.py": "1", "staged.py": "1", "gone.py": "1"})
	clean, sent, err := worktree(ctx, dir, source{}, true)
	if err != nil || sent.Uncommitted() || clean != strings.TrimSpace(run("rev-parse", "HEAD^{tree}")) || len(sent.Added)+len(sent.Changed)+len(sent.Deleted)+len(sent.Left) != 0 {
		t.Fatalf("clean tree: %s %+v %v", clean, sent, err)
	}
	writeFiles(t, dir, map[string]string{"edit.py": "2", "staged.py": "2", "new dir/new.py": "3", "ignored.log": "x",
		"nested/a.py": "1", ".mycelium/receipts/x/receipt.json": "{}"})
	run("add", "staged.py")
	writeFiles(t, dir, map[string]string{"staged.py": "3"})
	if err := os.Remove(filepath.Join(dir, "gone.py")); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("git", "init", "-q", filepath.Join(dir, "nested")).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	before := run("status", "--porcelain")
	tree, sent, err := worktree(ctx, dir, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Fields(strings.ReplaceAll(run("ls-tree", "-r", "--name-only", tree), "new dir", "new_dir")); !slices.Equal(got, []string{".gitignore", "edit.py", "keep.py", "new_dir/new.py", "staged.py"}) {
		t.Fatalf("sent %v", got)
	}
	if run("cat-file", "blob", tree+":staged.py") != "3" || run("status", "--porcelain") != before {
		t.Fatal("sent a stale edit or changed the caller's index")
	}
	if !slices.Equal(sent.Changed, []string{"edit.py", "staged.py"}) || !slices.Equal(sent.Added, []string{"new dir/new.py"}) || !slices.Equal(sent.Deleted, []string{"gone.py"}) ||
		!slices.Equal(sent.Left, []string{"nested/ (a separate Git repository)"}) || sent.Base != strings.TrimSpace(run("rev-parse", "HEAD")) {
		t.Fatalf("report: %+v", sent)
	}
	if _, _, err := worktree(ctx, dir, source{}, true); err == nil || !strings.Contains(err.Error(), "production") || !strings.Contains(err.Error(), "edit.py") {
		t.Fatalf("production took uncommitted source: %v", err)
	}
	// Selected paths and the adapter file bound what is sent and reported.
	if _, sent, err = worktree(ctx, dir, source{Paths: []string{"new dir", "keep.py"}, AdapterFile: "edit.py"}, false); err != nil || len(sent.Changed)+len(sent.Deleted) != 0 || len(sent.Added) != 1 {
		t.Fatalf("selected: %+v %v", sent, err)
	}
	for name, data := range map[string]string{".env": "A=1", "deploy.txt": "-----BEGIN RSA PRIVATE KEY-----\n"} {
		writeFiles(t, dir, map[string]string{name: data})
		if _, _, err := worktree(ctx, dir, source{}, false); err == nil || !strings.Contains(err.Error(), name+" is new and looks like a credential") {
			t.Fatalf("sent %s: %v", name, err)
		}
		os.Remove(filepath.Join(dir, name))
	}
	if got := Unsent(ctx, dir, []string{"ignored.log", "edit.py", "missing.log", ".env", "ignored.log"}); !slices.Equal(got, []string{"ignored.log"}) {
		t.Fatalf("unsent: %v", got)
	}
}

func TestSuiteTools(t *testing.T) {
	ctx := context.Background()
	bin := t.TempDir()
	for name, body := range map[string]string{
		"node": "echo v26.8.1", "npm": "echo 11.2.0", "ffmpeg": "echo ffmpeg version 8.1", "uv": "echo uv 0.9.27",
		"pixi": `printf 'version: 6\n' > "${3%/*}/pixi.lock"`,
	} {
		if err := os.WriteFile(filepath.Join(bin, name), []byte("#!/bin/sh\n"+body+"\n"), 0755); err != nil {
			t.Fatal(err)
		}
	}
	git, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(git, filepath.Join(bin, "git")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+":/usr/bin:/bin")
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", "")
	suiteFor := func(dir string, command ...string) suite {
		t.Helper()
		tree, _, err := worktree(ctx, dir, source{}, false)
		if err != nil {
			t.Fatal(err)
		}
		s, err := suiteEnvironment(ctx, dir, tree, command, "", "")
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	// A test that skips without ffmpeg must find it. Prose and a tool this
	// machine lacks add nothing.
	dir, _ := checkout(t, map[string]string{"run.sh": "set -e\nnpm test\n", "tests/test_a.py": "shutil.which('ffmpeg')\nshutil.which('deno')\n", "README.md": "'jq'"})
	s := suiteFor(dir, "bash", "run.sh")
	if !slices.Equal(s.supplied, []string{"ffmpeg 8", "nodejs 26"}) || s.git || s.environment.LockFile != "pixi.lock" {
		t.Fatalf("generated: %+v", s)
	}
	// A script without an extension names an exact Python.
	dir, _ = checkout(t, map[string]string{"tools/run": "uv run --python 3.12.15 pytest\n", "a.py": "'python'"})
	if s = suiteFor(dir, "tools/run", "pytest"); !slices.Equal(s.supplied, []string{"python 3.12.15", "uv 0.9"}) {
		t.Fatalf("exact Python: %+v", s.supplied)
	}
	// The lock beside the script wins over another one in the repository.
	pixi := "[workspace]\nplatforms = ['linux-64', 'osx-arm64']\n"
	dir, _ = checkout(t, map[string]string{"ci/pixi.lock": "a", "ci/pixi.toml": pixi, "qa/env/pixi.lock": "b", "qa/env/pixi.toml": pixi, "qa/run.sh": "git status\nffmpeg -version\n"})
	s = suiteFor(dir, "bash", "qa/run.sh")
	if s.environment.LockFile != "qa/env/pixi.lock" || !slices.Equal(s.targets, []target{{OS: "linux", Arch: "amd64"}, {OS: "darwin", Arch: "arm64"}}) || !s.git || !slices.Equal(s.undeclared, []string{"ffmpeg (package ffmpeg)"}) {
		t.Fatalf("declared: %+v", s)
	}
	if mac, err := narrowTargets(s.targets, "macos"); err != nil || !slices.Equal(mac, []target{{OS: "darwin", Arch: "arm64"}}) {
		t.Fatalf("macos: %v %v", mac, err)
	}
	if _, err := narrowTargets(s.targets, "linux/arm64"); err == nil {
		t.Fatal("accepted a system the project's lock doesn't cover")
	}
}

func TestLeadingVariables(t *testing.T) {
	values, command, err := leadingVariables([]string{"PYTHONPATH=src", "A=", "pytest", "B=1"})
	if err != nil || values["PYTHONPATH"] != "src" || len(values) != 2 || !slices.Equal(command, []string{"pytest", "B=1"}) {
		t.Fatalf("%v %v %v", values, command, err)
	}
	for _, refused := range []string{"HF_TOKEN=abc", "DATA=/Users/me/data"} {
		if _, _, err := leadingVariables([]string{refused, "pytest"}); err == nil || strings.Contains(err.Error(), "abc") {
			t.Fatalf("%s: %v", refused, err)
		}
	}
}

// The staged source, but not an --input file, becomes a repository even without the caller's Git
// identity, and the command keeps its arguments and exit code.
func TestGitCheckout(t *testing.T) {
	dir := t.TempDir()
	writeFiles(t, dir, map[string]string{"a b.py": "1", ".gitignore": "a*\n", ".myce-inputs/x": "1", ".mycelium/adapter.yaml": "1", "data/it's [1]": "1"})
	argv := gitCheckout([]string{"sh", "-c", `git ls-files; git log --format=%s; echo "$1"; exit 7`, "x", "two words"}, []string{"data/it's [1]"})
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir = dir
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir(), "TMPDIR=" + t.TempDir()}
	out, err := cmd.CombinedOutput()
	if cmd.ProcessState.ExitCode() != 7 || string(out) != ".gitignore\n.mycelium/adapter.yaml\na b.py\nSubmitted working tree\ntwo words\n" {
		t.Fatalf("%v %q", err, out)
	}
}
