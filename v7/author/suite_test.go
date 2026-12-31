package author

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"

	"gopkg.in/yaml.v3"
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

func TestLooseNamedInputsOver100MiB(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, name := range []string{"one.bin", "two.bin"} {
		writeFiles(t, ".", map[string]string{name: ""})
		if err := os.Truncate(name, 60<<20); err != nil {
			t.Fatal(err)
		}
	}
	discovery := &Discovery{}
	sub, _, err := Portable(t.Context(), PortableOptions{
		Command: []string{"wc", "-c", "one.bin", "two.bin"}, Resolve: true, Discovery: discovery,
	}, contract.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	if sub.Spec.Files["one.bin"].SizeBytes != 60<<20 || sub.Spec.Files["two.bin"].SizeBytes != 60<<20 ||
		!slices.Equal(discovery.Named, []string{"one.bin (62.9 MB)", "two.bin (62.9 MB)"}) {
		t.Fatalf("inputs: %+v, named: %v", sub.Spec.Files, discovery.Named)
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

func TestWorktreeRechecksSameSizeEdits(t *testing.T) {
	dir, run := checkout(t, map[string]string{"run.py": "print(0)"})
	// Simulate a filesystem where a second write has indistinguishable
	// stat data, without depending on the clock or Git's timestamp precision.
	run("config", "core.trustctime", "false")
	stamp := time.Unix(1234567890, 0)
	touch := func(name string) {
		t.Helper()
		if err := os.Chtimes(filepath.Join(dir, name), stamp, stamp); err != nil {
			t.Fatal(err)
		}
	}
	writeFiles(t, dir, map[string]string{"run.py": "print(1)"})
	touch("run.py")
	run("add", "run.py")
	touch(".git/index")
	writeFiles(t, dir, map[string]string{"run.py": "print(2)"})
	touch("run.py")
	for _, extra := range []bool{false, true} {
		if extra {
			writeFiles(t, dir, map[string]string{"new.py": "pass"})
		}
		tree, _, err := worktree(t.Context(), dir, source{}, false)
		if err != nil {
			t.Fatal(err)
		}
		if got := run("cat-file", "blob", tree+":run.py"); got != "print(2)" {
			t.Errorf("new file %t: sent %q instead of the edit", extra, got)
		}
		if extra && run("cat-file", "blob", tree+":new.py") != "pass" {
			t.Fatal("missing new file")
		}
	}
	if got := run("cat-file", "blob", ":run.py"); got != "print(1)" {
		t.Fatalf("changed staged contents to %q", got)
	}
}

func TestGitArchiveRejectsInvalidSourceWithoutWaitingForMoreOutput(t *testing.T) {
	dir, run := checkout(t, map[string]string{
		".myce-source.tar": "reserved name",
		"data.txt":         strings.Repeat("data", 512<<10),
	})
	pl := plan{root: dir, selected: selected{Source: source{Git: strings.TrimSpace(run("rev-parse", "HEAD^{tree}"))}}}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, _, _, err := pl.writeSource(ctx, t.TempDir(), "")
	if ctx.Err() != nil || err == nil || !strings.Contains(err.Error(), "clean relative file names") {
		t.Fatalf("rejected archive: %v (context: %v)", err, ctx.Err())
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
	if got := Unsent(ctx, dir, "", []string{"ignored.log", "edit.py", "missing.log", ".env", "ignored.log"}); !slices.Equal(got, []string{"ignored.log"}) {
		t.Fatalf("unsent: %v", got)
	}
}

// A linked worktree runs under its project's name, declared or not.
func TestWorktreeProject(t *testing.T) {
	made, _ := checkout(t, map[string]string{"a.py": "print(1)\n", ".gitignore": ".mycelium/\n"})
	home, tree := filepath.Join(t.TempDir(), "My App"), filepath.Join(t.TempDir(), "t3-0abc")
	if err := os.Rename(made, home); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("git", "-C", home, "worktree", "add", "-q", tree).CombinedOutput(); err != nil {
		t.Fatalf("%v %s", err, out)
	}
	roots, from := temporaryFolders, senders
	t.Cleanup(func() { temporaryFolders, senders = roots, from })
	temporaryFolders = nil // where the fixtures are
	t.Chdir(tree)
	project := func() string {
		t.Helper()
		sub, _, err := Portable(context.Background(), PortableOptions{Command: []string{"python3", "a.py"}, Discovery: &Discovery{}, Resolve: true}, contract.Overrides{})
		if err != nil {
			t.Fatal(err)
		}
		if status := CheckoutProject(t.Context()); status != sub.Spec.Project {
			t.Fatalf("submitted as %q, status looks for %q", sub.Spec.Project, status)
		}
		return sub.Spec.Project
	}
	if got := project(); got != "my-app" {
		t.Fatalf("inferred %q", got)
	}
	writeFiles(t, home, map[string]string{".mycelium/adapter.yaml": "project: declared\n"})
	if got := project(); got != "declared" {
		t.Fatalf("declared %q", got)
	}

	// A clone goes by what it was cloned from, whatever its folder is called.
	// A copy in a temporary folder that says nothing goes by who sent it, and
	// never by its folder.
	source, _ := checkout(t, map[string]string{"a.py": "print(1)\n"})
	scratch, setOrigin := checkout(t, map[string]string{"a.py": "print(1)\n"})
	setOrigin("remote", "add", "origin", "https://example.invalid/me/Real-App.git")
	t.Chdir(scratch)
	temporaryFolders, senders = []string{scratch, source}, func() []string { return []string{scratch, source, tree} }
	for _, tc := range []struct{ url, want string }{
		{"https://example.invalid/me/Real-App.git", "real-app"},
		{"git@example.invalid:Real-App.git", "real-app"},
		{"file://" + filepath.ToSlash(home) + "/.git", "declared"},
		{home, "declared"},
		{source, "declared"}, // itself a temporary copy
	} {
		setOrigin("remote", "set-url", "origin", tc.url)
		if got := project(); got != tc.want {
			t.Errorf("clone of %s filed under %q, want %q", tc.url, got, tc.want)
		}
	}
	setOrigin("remote", "remove", "origin")
	if got := project(); got != "declared" {
		t.Errorf("a temporary copy filed under %q", got)
	}
	if got := KnownCheckoutProject(t.Context()); got != "declared" {
		t.Errorf("a temporary copy's known sender project is %q", got)
	}
	senders = func() []string { return []string{scratch, t.TempDir()} }
	if got := project(); got != "default" {
		t.Errorf("an unknown temporary folder filed under %q", got)
	}
	if got := KnownCheckoutProject(t.Context()); got != "" {
		t.Errorf("an unknown temporary folder claimed project %q", got)
	}

	// A sender on a share that stalled is left behind.
	asked, share := make(chan bool, 1), make(chan bool)
	defer close(share)
	senders = func() []string { asked <- true; <-share; return nil }
	if got, _ := projectName(scratch); got != "default" {
		t.Errorf("beside a stalled share it is filed under %q", got)
	}
	<-asked
}

func TestTrackedOnlyWorktreeInheritance(t *testing.T) {
	const adapter = ".mycelium/adapter.yaml"
	const config = "project: fixture\nentries:\n  check:\n    run: {command: [sh, probe.sh]}\n"
	home, git := checkout(t, map[string]string{adapter: config + "tracked_only: false\n", "probe.sh": "echo ok\n"})
	linked := filepath.Join(t.TempDir(), "linked")
	git("worktree", "add", "-q", "--detach", linked)
	t.Chdir(linked)
	ctx := t.Context()
	o := contract.Overrides{}
	check := func(t *testing.T, trackedOnly bool) {
		for _, resolve := range []bool{false, true} {
			for _, trials := range [][]string{nil, {"one", "two"}} {
				d := &Discovery{}
				_, release, err := Portable(ctx, PortableOptions{
					Command: []string{"sh", "probe.sh"}, Trials: trials, Lock: "none", Discovery: d, Resolve: resolve,
				}, o)
				if err != nil {
					t.Fatal(err)
				}
				if release != nil {
					release()
				}
				if added := slices.Contains(d.Observed.Added, "notes.txt"); added == trackedOnly {
					t.Errorf("portable resolve=%t trials=%v added=%v, tracked_only=%t", resolve, trials, d.Observed.Added, trackedOnly)
				}
			}
		}
		sub, release, err := LockEntry(ctx, adapter, "check", o)
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		if sub.LeftUntracked != trackedOnly {
			t.Errorf("saved entry left files behind=%t, tracked_only=%t", sub.LeftUntracked, trackedOnly)
		}
		preview, err := PreviewEntry(ctx, adapter, "check", o)
		if err != nil {
			t.Fatal(err)
		}
		if preview.Spec.Files[contract.SourceBundle] != sub.Spec.Files[contract.SourceBundle] {
			t.Error("entry preview and submission froze different source")
		}
	}
	writeFiles(t, linked, map[string]string{"notes.txt": "local"})
	t.Run("main checkout", func(t *testing.T) {
		writeFiles(t, home, map[string]string{adapter: config + "tracked_only: true\n"})
		check(t, true)
	})
	t.Run("linked checkout", func(t *testing.T) {
		writeFiles(t, home, map[string]string{adapter: config})
		writeFiles(t, linked, map[string]string{adapter: config + "tracked_only: true\n"})
		check(t, true)
	})
	t.Run("neither checkout", func(t *testing.T) {
		writeFiles(t, linked, map[string]string{adapter: config})
		check(t, false)
	})
}

func TestPortableTrackedOnlyAdapterSettings(t *testing.T) {
	const adapter = ".mycelium/adapter.yaml"
	root, _ := checkout(t, map[string]string{"probe.sh": "echo ok\n"})
	t.Chdir(root)
	writeFiles(t, root, map[string]string{"notes.txt": "local"})
	for _, tc := range []struct {
		name, settings string
		omits, invalid bool
	}{
		{name: "absent"},
		{name: "off", settings: "tracked_only: false\n"},
		{name: "on", settings: "tracked_only: true\n", omits: true},
		{name: "first document only", settings: "tracked_only: true\n---\ntracked_only: false\n", omits: true},
		{name: "legacy yes", settings: "tracked_only: yes\n", omits: true},
		{name: "legacy on", settings: "tracked_only: on\n", omits: true},
		{name: "empty", settings: "tracked_only:\n"},
		{name: "null", settings: "tracked_only: null\n"},
		{name: "malformed", settings: "tracked_only: [\n", invalid: true},
		{name: "string", settings: "tracked_only: maybe\n", invalid: true},
		{name: "list", settings: "tracked_only: [true]\n", invalid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeFiles(t, root, map[string]string{adapter: "project: fixture\nmetadata: {owner: fixture}\n" + tc.settings})
			d := &Discovery{}
			_, _, err := Portable(t.Context(), PortableOptions{Command: []string{"sh", "probe.sh"}, Lock: "none", Discovery: d, Resolve: true}, contract.Overrides{})
			if tc.invalid {
				var r *Refusal
				if !errors.As(err, &r) || r.Code != 64 || !strings.Contains(r.Message, "cannot parse .mycelium/adapter.yaml") {
					t.Fatalf("expected adapter refusal, got %v", err)
				}
			} else if err != nil || slices.Contains(d.Observed.Added, "notes.txt") == tc.omits {
				t.Fatalf("added %v, want notes.txt omitted=%t: %v", d.Observed.Added, tc.omits, err)
			}
		})
	}
}

func TestTrackedOnlyImportAdviceFromSubfolder(t *testing.T) {
	root, _ := checkout(t, map[string]string{".mycelium/adapter.yaml": "project: fixture\ntracked_only: true\n", "sub/report.py": "import helper\n"})
	writeFiles(t, root, map[string]string{"sub/helper.py": "pass\n"})
	t.Chdir(filepath.Join(root, "sub"))
	cmd := PortableOptions{Command: []string{"python3", "report.py"}, Lock: "none", Resolve: true}
	_, _, err := Portable(t.Context(), cmd, contract.Overrides{})
	if err == nil || !strings.HasSuffix(err.Error(), "--input helper.py") {
		t.Fatalf("expected a path relative to subfolder, got %v", err)
	}
	cmd.Files = []string{"helper.py"}
	if sub, _, err := Portable(t.Context(), cmd, contract.Overrides{}); err != nil || sub.Spec.Files["sub/helper.py"].SizeBytes == 0 {
		t.Fatalf("retry didn't freeze helper.py: %v", err)
	}
}

func TestAdapterAncestorKeepsLooseProjectIdentity(t *testing.T) {
	root := t.TempDir()
	child := filepath.Join(root, "scripts", "one-off")
	if err := os.MkdirAll(filepath.Join(root, ".mycelium"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, ".mycelium", "adapter.yaml"), []byte("project: protected\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(child, 0755); err != nil {
		t.Fatal(err)
	}
	if got := adapterAncestor(child); got != root {
		t.Fatalf("owner %q, want %q", got, root)
	}
	name, _, _, err := commandProject(child, true)
	if err != nil || name != "protected" {
		t.Fatalf("loose project %q, %v", name, err)
	}
}

func TestNamedFilesKeepExternalOwnershipAndSkipEscapingLinks(t *testing.T) {
	root, _ := checkout(t, map[string]string{"run.py": "pass\n", "data/keep.txt": "keep\n"})
	other, _ := checkout(t, map[string]string{"run.py": "pass\n", ".mycelium/adapter.yaml": "project: restricted\n"})
	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("private\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(root, "data", "outside.txt")); err != nil {
		t.Fatal(err)
	}
	tree, _, err := worktree(t.Context(), root, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	n, err := nameFiles(t.Context(), root, tree, [][]string{{"python3", filepath.Join(other, "run.py")}}, nil, nil, []string{"data"}, false, "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(slices.Collect(maps.Values(n.projects)), func(owner FileOwner) bool { return owner.Project == "restricted" }) {
		t.Fatalf("external project evidence missing: %v", n.projects)
	}
	if _, ok := n.inputs["data/outside.txt"]; ok {
		t.Fatal("external symlink target was sent")
	}
	if !strings.Contains(strings.Join(n.notes, "\n"), "which stay here") {
		t.Fatalf("missing skipped-link note: inputs=%v sent=%v notes=%v", n.inputs, n.sent, n.notes)
	}
}

func TestSuiteTools(t *testing.T) {
	ctx := context.Background()
	bin := t.TempDir()
	for name, body := range map[string]string{
		"node": "echo v26.8.1", "npm": "echo 11.2.0", "ffmpeg": "echo ffmpeg version 8.1", "uv": "echo uv 0.9.27",
		"rg": "echo ripgrep 15.1.0", "zstd": "echo '*** Zstandard CLI (64-bit) v1.6.0, by Yann Collet ***'",
		"jq":   "echo jq-1.7.1",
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
		s, err := suiteEnvironment(ctx, dir, tree, command, nil, "", "", "")
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	// The script and what it starts count. Other code, and a tool this machine
	// lacks, add nothing.
	dir, _ := checkout(t, map[string]string{"run.sh": "set -e\nnpm test\n\"$root/setup.py\" # go\n", "setup.py": "shutil.which('ffmpeg')\nshutil.which('deno')\nx = 'jq'\n", "tests/test_a.py": "FileNotFoundError('uv')\nshutil.which('uv')\n"})
	if s := suiteFor(dir, "python3", "-c", "pass"); s.supplied != nil || s.environment.LockFile != "" {
		t.Fatalf("guessed: %+v", s)
	}
	s := suiteFor(dir, "bash", "run.sh")
	if !slices.Equal(s.supplied, []string{"ffmpeg 8", "nodejs 26"}) || s.git || s.environment.LockFile != "pixi.lock" {
		t.Fatalf("generated: %+v", s)
	}
	// A script sent beside the project counts too, and so does one it starts.
	tree, _, err := worktree(ctx, dir, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	sent := t.TempDir()
	writeFiles(t, sent, map[string]string{"a": "bash part.sh\n", "b": "ffmpeg -version\n", "c": "npm test\n"})
	if s, err = suiteEnvironment(ctx, dir, tree, []string{"sh", "-c", "bash all.sh"}, map[string]string{"all.sh": sent + "/a", "part.sh": sent + "/b", "other.sh": sent + "/c"}, "", "", ""); err != nil || !slices.Equal(s.supplied, []string{"ffmpeg 8"}) {
		t.Fatalf("sent scripts: %+v, %v", s, err)
	}
	// go.mod decides, even where this machine has an older Go. With no way to
	// supply it, nothing is sent.
	mod, _ := checkout(t, map[string]string{"go.mod": "module x\n\ngo 1.26.7\n", "tools.sh": "go test ./...\n"})
	if s := suiteFor(mod, "bash", "tools.sh"); !slices.Equal(s.supplied, []string{"go >=1.26.7,<1.27.0 (go.mod)"}) {
		t.Fatalf("go.mod: %+v", s.supplied)
	}
	// A tool that can't be locked doesn't stop the command.
	if err := errors.Join(os.Rename(filepath.Join(bin, "pixi"), filepath.Join(bin, "pixi-ok")), os.WriteFile(filepath.Join(bin, "pixi"), []byte("#!/bin/sh\necho no solution\nexit 1\n"), 0755)); err != nil {
		t.Fatal(err)
	}
	if s = suiteFor(dir, "npm", "test"); s.environment.LockFile != "" || !strings.HasPrefix(s.note, "npm can't be supplied") || !strings.Contains(s.note, "no solution") {
		t.Fatalf("unsolvable: %+v", s)
	}
	writeFiles(t, mod, map[string]string{"go.mod": "module x\n\ngo 1.99.0\n"})
	if tree, _, err := worktree(ctx, mod, source{}, false); err != nil {
		t.Fatal(err)
	} else if _, err = suiteEnvironment(ctx, mod, tree, []string{"go", "test"}, nil, "", "", ""); err == nil || !strings.Contains(err.Error(), "nothing was sent: go.mod asks for go >=1.99.0") {
		t.Fatalf("impossible version: %v", err)
	}
	if err := os.Rename(filepath.Join(bin, "pixi-ok"), filepath.Join(bin, "pixi")); err != nil {
		t.Fatal(err)
	}
	// Workers have no launchers, so --lock none and a saved entry get one too.
	// Any other tool stays the worker's own.
	bare, _ := checkout(t, map[string]string{"a.py": "print(1)\n"})
	t.Run("portable declared tools", func(t *testing.T) {
		t.Chdir(bare)
		d := &Discovery{}
		sub, _, err := Portable(t.Context(), PortableOptions{Command: []string{"uv", "run", "a.py"}, OS: "macos", Project: "p", Discovery: d, Resolve: true, Needs: "{tools: [rg, deno, zstd, xcodebuild]}"}, contract.Overrides{})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(sub.Spec.Needs.Tools, []string{"xcodebuild"}) || !slices.Equal(d.Inferred.Supplied, []string{"deno *", "ripgrep 15", "uv 0.9", "zstd 1.6"}) {
			t.Fatalf("supplied %v, host tools %v", d.Inferred.Supplied, sub.Spec.Needs.Tools)
		}
	})
	t.Run("portable declared tool uses the command version", func(t *testing.T) {
		t.Chdir(bare)
		var supplied, declared Discovery
		for _, cmd := range []PortableOptions{
			{Command: []string{"jq", "--version"}, Discovery: &supplied},
			{Command: []string{"sh", "-c", "true"}, Discovery: &declared, Needs: "{tools: [jq]}"},
		} {
			cmd.Project, cmd.Resolve = "p", true
			if _, _, err := Portable(t.Context(), cmd, contract.Overrides{}); err != nil {
				t.Fatal(err)
			}
		}
		if !slices.Equal(supplied.Inferred.Supplied, []string{"jq 1.7"}) || !slices.Equal(supplied.Inferred.Supplied, declared.Inferred.Supplied) {
			t.Fatalf("command supplied %v, declaration supplied %v", supplied.Inferred.Supplied, declared.Inferred.Supplied)
		}
	})
	for _, tc := range []struct{ name, solver, command string }{
		{"no pixi", "", "sh -c true"},
		{"unsolvable version", "if /usr/bin/grep -q nodejs \"$3\"; then exit 1; fi", "uv run a.py"},
		{"unavailable on macos", "if /usr/bin/grep -q nodejs \"$3\" && /usr/bin/grep -q osx-arm64 \"$3\"; then exit 1; fi", "uv run a.py"},
	} {
		t.Run("portable declared tool falls back with "+tc.name, func(t *testing.T) {
			dir, _ := checkout(t, map[string]string{".node-version": "22.14.0\n", "a.py": "print(1)\n"})
			t.Chdir(dir)
			tools := t.TempDir()
			for _, name := range []string{"git", "node", "uv"} {
				if err := os.Symlink(filepath.Join(bin, name), filepath.Join(tools, name)); err != nil {
					t.Fatal(err)
				}
			}
			if tc.solver != "" {
				script := "#!/bin/sh\n" + tc.solver + "\nprintf 'version: 6\\n' > \"${3%/*}/pixi.lock\"\n"
				if err := os.WriteFile(filepath.Join(tools, "pixi"), []byte(script), 0755); err != nil {
					t.Fatal(err)
				}
			}
			t.Setenv("PATH", tools)
			t.Setenv("XDG_CACHE_HOME", t.TempDir())
			d := &Discovery{}
			sub, _, err := Portable(t.Context(), PortableOptions{Command: strings.Fields(tc.command), Needs: "{tools: [node]}", Project: "p", OS: "macos", Discovery: d, Resolve: true}, contract.Overrides{})
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"node"}
			if tc.solver == "" {
				want = append(want, "sh")
			} else if !slices.Equal(d.Inferred.Supplied, []string{"uv 0.9"}) {
				t.Fatalf("fallback dropped the command tools: %v", d.Inferred.Supplied)
			}
			if !slices.Equal(sub.Spec.Needs.Tools, want) || !slices.Equal(d.Notes, []string{"could not supply node, so the job needs these tools on the worker"}) {
				t.Fatalf("host tools %v, notes %v", sub.Spec.Needs.Tools, d.Notes)
			}
		})
	}
	tree, _, err = worktree(ctx, bare, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ command, supplied string }{{"uv run a.py", "uv 0.9"}, {"ffmpeg -version", ""}} {
		s, err := suiteEnvironment(ctx, bare, tree, strings.Fields(tc.command), nil, "none", "", "")
		if err != nil || strings.Join(s.supplied, ",") != tc.supplied || s.note != "" {
			t.Fatalf("--lock none %s: %+v %v", tc.command, s, err)
		}
	}
	e := contract.Spec{Run: contract.RunSpec{Command: []string{"sh", "-c", "uv run a.py"}}, Needs: contract.ResourceNeeds{Tools: []string{"uv", "ffmpeg"}}}
	if err := supplyTools(ctx, &e, bare); err != nil || e.Environment.LockFile != "pixi.lock" || !slices.Equal(e.Needs.Tools, []string{"ffmpeg"}) {
		t.Fatalf("entry: %+v %v", e, err)
	}
	// An entry's own folder decides, for the script it names and for versions.
	sub, _ := checkout(t, map[string]string{".nvmrc": "24\n", "web/.nvmrc": "26\n", "web/test.sh": "npm test\n"})
	e = contract.Spec{Run: contract.RunSpec{Command: []string{"sh", "test.sh"}, Workdir: "web"}}
	if err := supplyTools(ctx, &e, sub); err != nil || !strings.Contains(string(e.Environment.Files["pixi.toml"]), ">=26") {
		t.Fatalf("entry in a folder: %s %v", e.Environment.Files["pixi.toml"], err)
	}
	t.Run("entry advice shares the launcher lock", func(t *testing.T) {
		t.Chdir(bare)
		const adapter = "adapter.yaml"
		writeFiles(t, bare, map[string]string{adapter: "project: fixture\nentries:\n  check:\n    run: {command: [uv, run, a.py]}\n    needs: {tools: [uv, ffmpeg]}\n"})
		resolved, err := Advice(t.Context(), adapter, "check", nil)
		if err != nil {
			t.Fatal(err)
		}
		sub, _ := freezeEntry(t, adapter, "check", contract.Overrides{})
		if resolved.Spec.Environment.LockFile != sub.Spec.Environment.LockFile ||
			resolved.Spec.SubmissionKey != sub.Spec.SubmissionKey ||
			!slices.Equal(resolved.Spec.Needs.Tools, sub.Spec.Needs.Tools) {
			t.Fatalf("resolve: %q %v; submit: %q %v", resolved.Spec.Environment.LockFile,
				resolved.Spec.Needs.Tools, sub.Spec.Environment.LockFile, sub.Spec.Needs.Tools)
		}
	})
	// A script without an extension names an exact Python.
	dir, _ = checkout(t, map[string]string{"tools/run": "#!/bin/sh\nexec uv run --python 3.12.15 pytest\n", "a.py": "'python'"})
	if s = suiteFor(dir, "tools/run", "pytest"); !slices.Equal(s.supplied, []string{"python 3.12.15", "uv 0.9"}) {
		t.Fatalf("exact Python: %+v", s.supplied)
	}
	if s = suiteFor(dir, "uv", "run", "--python", "3.11.2", "python", "a.py"); !slices.Equal(s.supplied, []string{"python 3.11.2", "uv 0.9"}) {
		t.Fatalf("Python named by the command: %+v", s.supplied)
	}
	// The lock beside the script wins over another one in the repository.
	pixi := "[workspace]\nplatforms = ['linux-64', 'osx-arm64']\n"
	dir, _ = checkout(t, map[string]string{"ci/pixi.lock": "a", "ci/pixi.toml": pixi, "qa/env/pixi.lock": "b", "qa/env/pixi.toml": pixi, "qa/run.sh": "git status\nffmpeg -version\n"})
	s = suiteFor(dir, "bash", "qa/run.sh")
	if s.environment.LockFile != "qa/env/pixi.lock" || !slices.Equal(s.targets, []contract.ExecutionTarget{{OS: "linux", Arch: "amd64"}, {OS: "darwin", Arch: "arm64"}}) || !s.git {
		t.Fatalf("declared: %+v", s)
	}
	if mac, err := narrowTargets(s.targets, "macos"); err != nil || !slices.Equal(mac, []contract.ExecutionTarget{{OS: "darwin", Arch: "arm64"}}) {
		t.Fatalf("macos: %v %v", mac, err)
	}
	if _, err := narrowTargets(s.targets, "linux/arm64"); err == nil {
		t.Fatal("accepted a system the project's lock doesn't cover")
	}
	// What the project's lock installs is never asked of the machine, wherever
	// the lock is. A launcher it lacks is added to it, another tool is asked for.
	lock := func(tools string) string {
		return "version: 6\nenvironments:\n  default:\n    channels: []\n    packages:\n      linux-64:\n" + tools + "packages: []\n"
	}
	const conda = "      - conda: https://conda.anaconda.org/conda-forge/linux-64/"
	for _, tc := range []struct{ dir, lock, command, supplied, asked string }{
		{"ci/", lock(conda + "uv-0.9.30-h6dd6661_0.conda\n"), "uv run --isolated python -c print(1)", "", ""},
		{"", lock(conda + "uv-0.9.30-h6dd6661_0.conda\n"), "uv run --isolated python -c print(1)", "", ""},
		{"ci/", lock(conda + "xz-5.8.5-h82af818_0.conda\n"), "uv run --isolated python -c print(1)", "uv 0.9", ""},
		{"", lock(conda + "xz-5.8.5-h82af818_0.conda\n"), "uv run --isolated python -c print(1)", "uv 0.9", ""},
		{"ci/", lock(conda + "xz-5.8.5-h82af818_0.conda\n"), "ffmpeg -version", "", "ffmpeg"},
		// Another system's packages don't count, and nor do another environment's.
		{"ci/", lock(conda + "uv-0.9.30-h6dd6661_0.conda\n      osx-arm64: []\n"), "uv run --isolated python -c print(1)", "", ""},
		{"ci/", strings.Replace(lock(conda+"xz-5.8.5-h82af818_0.conda\n"), "packages: []", "  gpu:\n    channels: []\n    packages:\n      linux-64:\n"+conda+"ffmpeg-8.1-h82af818_0.conda\npackages: []", 1), "ffmpeg -version", "", "ffmpeg"},
		// Either platform may be the one that is installed.
		{"ci/", "platforms: [{name: a, subdir: linux-64}, {name: b, subdir: linux-64}]\n" + lock(conda+"xz-5.8.5-h82af818_0.conda\n      a:\n"+conda+"ffmpeg-8.1-h82af818_0.conda\n      b: []\n"), "ffmpeg -version", "", "ffmpeg"},
		{"ci/", lock(conda + "ffmpeg-8.1-h82af818_0.conda\n"), "ffmpeg -version", "", ""},
	} {
		dir, _ := checkout(t, map[string]string{tc.dir + "pixi.lock": tc.lock, tc.dir + "pixi.toml": "[workspace]\nchannels = ['conda-forge']\nplatforms = ['linux-64']\n[dependencies]\nxz = '*'\n"})
		t.Chdir(dir)
		d := &Discovery{}
		sub, _, err := Portable(ctx, PortableOptions{Command: strings.Fields(tc.command), OS: "linux", Project: "p", Discovery: d, Resolve: true}, contract.Overrides{})
		if err != nil {
			t.Fatalf("%+v: %v", tc, err)
		}
		made := string(sub.Spec.Environment.Files["pixi.toml"])
		if strings.Join(d.Inferred.Supplied, ",") != tc.supplied || strings.Join(sub.Spec.Needs.Tools, ",") != tc.asked || len(d.Notes) != 0 ||
			!strings.Contains(made, "xz") || strings.Contains(made, "uv") != (tc.supplied != "") {
			t.Fatalf("%+v: supplied %v, asked for %v, notes %v, manifest %s", tc, d.Inferred.Supplied, sub.Spec.Needs.Tools, d.Notes, made)
		}
	}
	for _, pkg := range []string{"ripgrep", "xz"} {
		t.Run("declared tool with project lock containing "+pkg, func(t *testing.T) {
			dir, _ := checkout(t, map[string]string{
				"pixi.lock": lock(conda + pkg + "-1.2.3-h82af818_0.conda\n"),
				"pixi.toml": "[workspace]\nchannels = ['conda-forge']\nplatforms = ['linux-64']\n",
			})
			t.Chdir(dir)
			d := &Discovery{}
			sub, _, err := Portable(ctx, PortableOptions{Command: []string{"sh", "-c", "true"}, OS: "linux", Project: "p", Discovery: d, Resolve: true, Needs: "{tools: [rg, xcodebuild]}"}, contract.Overrides{})
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"xcodebuild"}
			var notes []string
			if pkg == "xz" {
				want = []string{"rg", "xcodebuild"}
				notes = []string{"pixi.lock does not supply rg, so the job needs these tools on the worker"}
			}
			if !slices.Equal(sub.Spec.Needs.Tools, want) || !slices.Equal(d.Notes, notes) || len(d.Inferred.Supplied) != 0 {
				t.Fatalf("supplied %v, host tools %v, notes %v", d.Inferred.Supplied, sub.Spec.Needs.Tools, d.Notes)
			}
		})
	}
}

// A settings file stops a job only when it holds a secret. The tests' secrets
// are made up.
func TestSecretSetting(t *testing.T) {
	for text, want := range map[string]bool{
		"fund=false\naudit=false\ncache=.npm-cache\nalways-auth=true\n; token helper\n": false,
		"//registry.example/:_authToken=${NPM_TOKEN}\n_password=\nemail=a@b.c\n":        false,
		"//registry.example/:_authToken=abc123\n":                                       true,
		"_auth = YTpi\n": true,
		"[pypi]\nusername = __token__\nrepository = https://example.org/simple\n": false,
		"[pypi]\nusername = __token__\npassword = pypi-abc\n":                     true,
		"index = https://me:pw@example.org/simple\n":                              true,
		"machine example.org login me\n":                                          false,
		"machine example.org login me password pw\n":                              true,
		`{"auths":{"example.org":{"auth":"YTpi"}}}`:                               true,
		`{"credsStore":"desktop","auths":{"example.org":{}}}`:                     false,
		`{"tokens":{"access_token":"abc"}}`:                                       true,
		"users:\n- user:\n    client-key-data: YWJj\n":                            true,
	} {
		if got := secretSetting([]byte(text)); got != want {
			t.Errorf("%v for %q", got, text)
		}
	}
	ctx := context.Background()
	dir, _ := checkout(t, map[string]string{"web/.npmrc": "fund=false\n", "a.py": "1"})
	t.Chdir(dir)
	resolve := func() error {
		_, _, err := Portable(ctx, PortableOptions{Command: []string{"python3", "a.py"}, Resolve: true}, contract.Overrides{})
		return err
	}
	if err := resolve(); err != nil {
		t.Fatal(err)
	}
	writeFiles(t, dir, map[string]string{"web/.npmrc": "_authToken=abc\n"})
	if err := resolve(); err == nil || !strings.Contains(err.Error(), "web/.npmrc holds a password or token") || !strings.Contains(err.Error(), "/web/.npmrc export-ignore") || strings.Contains(err.Error(), "abc") {
		t.Fatalf("%v", err)
	}
	writeFiles(t, dir, map[string]string{".gitattributes": "/web/.npmrc export-ignore\n"})
	if err := resolve(); err != nil {
		t.Fatalf("the remedy: %v", err)
	}
}

func TestLeadingVariables(t *testing.T) {
	values, command, err := leadingVariables([]string{"PYTHONPATH=src", "A=", "pytest", "B=1"})
	if err != nil || values["PYTHONPATH"] != "src" || len(values) != 2 || !slices.Equal(command, []string{"pytest", "B=1"}) {
		t.Fatalf("%v %v %v", values, command, err)
	}
	for _, refused := range []string{"HF_TOKEN=abc"} {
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

func TestGitCheckoutWithThousandsOfInputs(t *testing.T) {
	dir, run := checkout(t, map[string]string{"source.txt": "source"})
	inputs := make([]string, 4000)
	for i := range inputs {
		inputs[i] = fmt.Sprintf("inputs/one-of-many-small-files-with-a-long-name-%04d.txt", i)
	}
	inputs[0] = "inputs/a file's [name].txt"
	plan := plan{root: dir, selected: selected{
		Source:    source{Git: strings.TrimSpace(run("rev-parse", "HEAD^{tree}"))},
		discovery: &Discovery{suite: suite{git: true}},
		Spec:      contract.Spec{Inputs: make(map[string]string, len(inputs))},
	}}
	for _, name := range inputs {
		plan.Inputs[name] = name
	}
	stage, work := t.TempDir(), t.TempDir()
	manifest, _, _, err := plan.writeSource(t.Context(), stage, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := files.UntarFile(t.Context(), filepath.Join(stage, stagedSource), work, false, manifest[contract.SourceBundle].SizeBytes); err != nil {
		t.Fatal(err)
	}
	writeFiles(t, work, map[string]string{inputs[0]: "input"})
	argv := gitCheckout([]string{"git", "ls-files"}, inputs)
	cmd := exec.CommandContext(t.Context(), argv[0], argv[1:]...)
	cmd.Dir = work
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir(), "TMPDIR=" + t.TempDir()}
	if out, err := cmd.CombinedOutput(); err != nil || string(out) != "source.txt\n" {
		t.Fatalf("git checkout tracked %q: %v", out, err)
	}
}

// Keep the previous command beside the required result. This also lets the
// same fixtures run against the baseline author without the fix.
func TestInlinePathCompatibility(t *testing.T) {
	dir, _ := checkout(t, map[string]string{"README": "checkout", "one.txt": "one"})
	parent := t.TempDir()
	outside := filepath.Join(parent, "logs")
	writeFiles(t, outside, map[string]string{
		"data.json": "input", "private notes.txt": "wanted", "private\\ notes.txt": "wrong",
		"private\nnotes.txt": "newline",
	})
	tree, _, err := worktree(t.Context(), dir, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	type result struct {
		script string
		inputs string
		home   bool
	}
	type testCase struct {
		name, program, script string
		main, fixed           result
	}
	cases := []testCase{
		{"missing container path", "sh", "container-tool --workdir OUT/project",
			result{"container-tool --workdir outside-logs/project", "", true},
			result{"container-tool --workdir OUT/project", "", false}},
		{"missing shell command", "sh", "OUT/project",
			result{"outside-logs/project", "", true}, result{"OUT/project", "", false}},
		{"existing external directory", "sh", "container-tool --workdir OUT",
			result{"", "", false}, result{"container-tool --workdir OUT", "", false}},
		{"checkout cd", "sh", "cd 'ROOT' && cat README",
			result{"cd '.' && cat README", "", false}, result{"cd '.' && cat README", "", false}},
		{"local input", "bash", "cat 'OUT/data.json'",
			result{"cat 'data.json'", "data.json", false}, result{"cat 'data.json'", "data.json", false}},
		{"container path matching a local file", "sh", "container-tool --workdir OUT/data.json",
			result{"container-tool --workdir data.json", "data.json", false},
			result{"container-tool --workdir data.json", "data.json", false}},
		{"quoted local input with spaces", "sh", "cat 'OUT/private notes.txt'",
			result{"cat 'outside-logs/private notes.txt'", "", true},
			result{"cat 'OUT/private notes.txt'", "", false}},
		{"outer redirect", "sh", "printf log > 'OUT/worker.log'",
			result{"printf log > 'outside-logs/worker.log'", "", true},
			result{"printf log > 'outside-logs/worker.log'", "", true}},
		{"tee", "sh", "printf hi | tee 'OUT/new.log'",
			result{"printf hi | tee 'outside-logs/new.log'", "", true},
			result{"printf hi | tee 'outside-logs/new.log'", "", true}},
		{"nested script redirect", "sh", "container-tool sh -c 'printf ok > OUT/worker.log'",
			result{"container-tool sh -c 'printf ok > outside-logs/worker.log'", "", true},
			result{"container-tool sh -c 'printf ok > OUT/worker.log'", "", false}},
		{"here document", "sh", "cat <<'EOF'\nprintf ok > OUT/worker.log\nEOF\n",
			result{"cat <<'EOF'\nprintf ok > outside-logs/worker.log\nEOF\n", "", true},
			result{"cat <<'EOF'\nprintf ok > OUT/worker.log\nEOF\n", "", false}},
		{"existing path in here document", "sh", "cat <<'EOF'\nOUT/data.json\nEOF\n",
			result{"cat <<'EOF'\ndata.json\nEOF\n", "data.json", false},
			result{"cat <<'EOF'\nOUT/data.json\nEOF\n", "", false}},
		{"dynamic redirection", "sh", `printf ok > "OUT/$file"`,
			result{"", "", false}, result{`printf ok > "OUT/$file"`, "", false}},
		{"escaped file name", "sh", `cat OUT/private\ notes.txt`,
			result{`cat outside-logs/private\ notes.txt`, "", true}, result{`cat OUT/private\ notes.txt`, "", false}},
		{"printed file name", "sh", `printf "%s
" "OUT/private notes.txt"`,
			result{`printf "%s
" "outside-logs/private notes.txt"`, "", true},
			result{`printf "%s
" "OUT/private notes.txt"`, "", false}},
		{"newline in file name", "sh", "cat 'OUT/private\nnotes.txt'",
			result{"cat 'outside-logs/private\nnotes.txt'", "", true},
			result{"cat 'OUT/private\nnotes.txt'", "", false}},
		{"nested shell checkout", "bash", "bash -c 'cat ROOT/README'",
			result{"bash -c 'cat README'", "", false}, result{"bash -c 'cat README'", "", false}},
		{"fish checkout", "fish", "cat ROOT/README",
			result{"cat README", "", false}, result{"cat README", "", false}},
		{"checkout glob", "sh", "cat ROOT/*.txt",
			result{"cat *.txt", "", false}, result{"cat *.txt", "", false}},
		{"checkout variable", "sh", `cat "ROOT/README$suffix"`,
			result{`cat "README$suffix"`, "", false}, result{`cat "README$suffix"`, "", false}},
		{"python inline checkout", "python3", "print(open('ROOT/README').read())",
			result{"print(open('README').read())", "", false}, result{"print(open('README').read())", "", false}},
		{"unsupported shell syntax", "fish", "for f in ROOT/README; cat $f; end",
			result{"for f in README; cat $f; end", "", false}, result{"for f in README; cat $f; end", "", false}},
		{"parser fallback", "sh", "if true; then printf hi > OUT/worker.log",
			result{"if true; then printf hi > outside-logs/worker.log", "", true},
			result{"if true; then printf hi > outside-logs/worker.log", "", true}},
	}
	for _, redirect := range []struct{ name, program, script string }{
		{"and", "sh", "true && printf hi > OUT/worker.log"},
		{"semicolon", "sh", "printf setup; printf hi > OUT/worker.log"},
		{"or", "sh", "false || printf hi > OUT/worker.log"},
		{"pipeline", "sh", "printf hi | cat > OUT/worker.log"},
		{"background", "sh", "true & printf hi > OUT/worker.log; wait"},
		{"newline", "sh", "true\nprintf hi > OUT/worker.log"},
		{"then", "sh", "if true; then printf hi > OUT/worker.log; fi"},
		{"do", "sh", "for item in one; do printf hi > OUT/worker.log; done"},
		{"subshell", "sh", "(printf hi > OUT/worker.log)"},
		{"group", "sh", "{ printf hi > OUT/worker.log; }"},
		{"append", "sh", "printf hi >> OUT/worker.log"},
		{"stderr", "sh", "sh -c 'printf hi >&2' 2> OUT/worker.log"},
		{"combined", "bash", "printf hi &> OUT/worker.log"},
		{"continued target", "sh", "printf hi > \\\nOUT/worker.log"},
		{"command tee", "sh", "printf hi | command tee OUT/worker.log >/dev/null"},
		{"absolute tee", "sh", "printf hi | /usr/bin/tee OUT/worker.log >/dev/null"},
		{"assignment before tee", "sh", "printf hi | LC_ALL=C tee OUT/worker.log >/dev/null"},
		{"after ANSI-quoted here document", "bash", "cat <<$'EOF' >/dev/null\nprintf body > /literal\nEOF\nprintf hi > OUT/worker.log"},
		{"after here document", "sh", "cat <<-'EOF' >/dev/null\n\tprintf \"body > /literal\n\tEOF\nprintf \"hi\" > OUT/worker.log"},
	} {
		want := result{strings.ReplaceAll(redirect.script, "OUT/worker.log", "outside-logs/worker.log"), "", true}
		cases = append(cases, testCase{"redirect " + redirect.name, redirect.program, redirect.script, want, want})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spell := strings.NewReplacer("ROOT", dir, "OUT", outside)
			commands := [][]string{{tc.program, "-c", spell.Replace(tc.script)}}
			n, err := nameFiles(t.Context(), dir, tree, commands, nil, nil, nil, false, "", "", false)
			want := tc.fixed
			if want.script == "" {
				if err == nil {
					t.Fatal("expected path discovery to refuse the command")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if got := commands[0][2]; got != spell.Replace(want.script) {
				t.Errorf("command = %q; want %q", got, spell.Replace(want.script))
			}
			if inputs := strings.Join(slices.Sorted(maps.Keys(n.inputs)), ","); inputs != want.inputs {
				t.Errorf("inputs = %q; want %q", inputs, want.inputs)
			}
			if home := n.homes()["outside-logs"]; (home != "") != want.home {
				t.Errorf("return paths = %v; want output home: %t", n.homes(), want.home)
			}
			output, run := map[string]string{
				"checkout cd": "checkout", "local input": "input", "outer redirect": "", "tee": "hi",
				"nested shell checkout": "checkout", "checkout glob": "one", "checkout variable": "checkout",
				"python inline checkout": "checkout\n",
			}[tc.name]
			wantLog := ""
			if strings.HasPrefix(tc.name, "redirect ") {
				run, wantLog = true, "hi"
				if tc.name == "redirect semicolon" {
					output = "setup"
				}
			}
			if tc.name == "outer redirect" {
				wantLog = "log"
			}
			if !run || t.Failed() {
				return
			}
			if tc.program == "python3" {
				// The author test runner only requires Go and the system shells.
				if _, err := exec.LookPath(tc.program); err != nil {
					return
				}
			}
			worker := t.TempDir()
			writeFiles(t, worker, map[string]string{"README": "checkout", "one.txt": "one"})
			for dest, source := range n.inputs {
				data, err := os.ReadFile(source)
				if err != nil {
					t.Fatal(err)
				}
				writeFiles(t, worker, map[string]string{dest: string(data)})
			}
			for dest := range n.makes {
				if err := os.MkdirAll(filepath.Join(worker, dest), 0755); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.CommandContext(t.Context(), tc.program, commands[0][1:]...)
			cmd.Dir = worker
			cmd.Env = append(os.Environ(), "suffix=")
			if got, err := cmd.CombinedOutput(); err != nil || string(got) != output {
				t.Fatalf("worker output = %q, error = %v; want %q", got, err, output)
			}
			if wantLog != "" {
				if got, err := os.ReadFile(filepath.Join(worker, "outside-logs", "worker.log")); err != nil || string(got) != wantLog {
					t.Fatalf("worker log = %q, error = %v", got, err)
				}
			}
		})
	}
}

// Naming a file sends it, whether Git ignores it or it lies elsewhere.
func TestNameFiles(t *testing.T) {
	ctx := context.Background()
	dir, _ := checkout(t, map[string]string{".gitignore": "local-only/\nout\n*.npz\n.env*\n", "lib.py": "1", "data/readme": "1"})
	other := t.TempDir()
	writeFiles(t, dir, map[string]string{"data/c.npz": "3", "local-only/try.py": "import lib\nopen('out/log')\nopen('data/c.npz')\n", "local-only/broken.py": "from helper import x\n",
		"local-only/helper.py": "x = 1\n", "data/a.npz": "1", "data/b.npz": "2", ".env.local": "A=1"})
	writeFiles(t, other, map[string]string{"scene.json": "{}", "set/one.txt": "1", "set/deep/two.txt": "2", "tool.sh": "#!/usr/bin/env bash\n", "lib.py": "3", "runs/other.json": "1",
		"home/.ssh/config": "1", "home/api_token.txt": "1", "home/prod.env": "1", "home/openai_api_key.txt": "1", "home/id_rsa_work": "1", "home/id_rsa_work.pub": "1"})
	other, err := filepath.EvalSymlinks(other)
	if err != nil {
		t.Fatal(err)
	}
	name := func(production bool, inputs map[string]string, bare []string, command ...string) (*named, []string, error) {
		t.Helper()
		tree, _, err := worktree(ctx, dir, source{}, false)
		if err != nil {
			t.Fatal(err)
		}
		commands := [][]string{command}
		n, err := nameFiles(ctx, dir, tree, commands, nil, inputs, bare, production, "", "", false)
		return n, commands[0], err
	}
	n, command, err := name(false, nil, []string{other + "/set"}, "python", "local-only/try.py", "--scene="+other+"/scene.json", other+"/set/one.txt",
		dir+"/data/a.npz", "-c", "cat scene.json > out/r.json", "--out", "data/b.npz", "/dev/null")
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"python", "local-only/try.py", "--scene=scene.json", "set/one.txt", "data/a.npz", "-c", "cat scene.json > out/r.json", "--out", "data/b.npz", "/dev/null"}; !slices.Equal(command, want) {
		t.Fatalf("command %q", command)
	}
	if got := slices.Sorted(maps.Keys(n.inputs)); !slices.Equal(got, []string{"data/a.npz", "data/b.npz", "local-only/try.py", "scene.json", "set/deep/two.txt", "set/one.txt"}) {
		t.Fatalf("inputs %q", got)
	}
	if got := n.places([]string{"report/"}); !slices.Equal(got, []string{"data/a.npz", "data/b.npz", "data/c.npz", "local-only", "out", "scene.json", "set", "report"}) {
		t.Fatalf("places %q", got)
	}
	if !slices.ContainsFunc(n.notes, func(note string) bool { return strings.Contains(note, "add --input data/c.npz") }) {
		t.Fatalf("notes %q", n.notes)
	}
	writeFiles(t, dir, map[string]string{"local-only/w.sh": "echo hi > out/log\n"})
	if n, _, err = name(false, nil, nil, "sh", "local-only/w.sh"); err != nil || !slices.Contains(n.places(nil), "out") {
		t.Fatalf("unquoted path in a shell script: %v", err)
	}
	if _, command, err = name(false, nil, nil, other+"/tool.sh", "x"); err != nil || !slices.Equal(command, []string{"bash", "tool.sh", "x"}) {
		t.Fatalf("outside program %q %v", command, err)
	}
	for _, python := range []string{".venv/bin/python", "/opt/any/bin/python"} {
		if _, command, err = name(false, nil, nil, python, "lib.py"); err != nil || command[0] != "python" {
			t.Fatalf("%s: %q %v", python, command, err)
		}
	}
	for _, tc := range []struct {
		production bool
		inputs     map[string]string
		bare       []string
		command    []string
		want       string
	}{
		{command: []string{"python", "local-only/broken.py"}, want: "Add --input local-only/helper.py"},
		{command: []string{"python", other + "/set"}, want: "add --input " + other + "/set"},
		{command: []string{"cat", ".env.local"}, want: "looks like a credential"},
		{bare: []string{".env.local"}, command: []string{"true"}, want: "looks like a credential"},
		{bare: []string{other + "/lib.py"}, command: []string{"true"}, want: "--input NAME="},
		{bare: []string{other + "/home"}, command: []string{"true"}, want: "add --input home/.ssh/config="},
		{command: []string{"cat", other + "/home/prod.env"}, want: "--input prod.env="},
		{command: []string{"cat", other + "/home/openai_api_key.txt"}, want: "credentials stay"},
		{command: []string{"cat", other + "/home/id_rsa_work"}, want: "credentials stay"},
		{production: true, command: []string{"python", "local-only/try.py"}, want: "committed source"},
		{production: true, command: []string{"cat", other + "/scene.json"}, want: "committed source"},
	} {
		if _, _, err := name(tc.production, tc.inputs, tc.bare, tc.command...); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%q: %v", tc.command, err)
		}
	}
	// A result outside the project has one stand-in, whether or not an earlier
	// one is there, and the file goes back to the path named.
	for range 2 {
		n, command, err = name(false, nil, nil, "python", "lib.py", "--out", other+"/runs/r.json", "log="+other+"/runs/new/log", "in="+other+"/lib.py", "/dev/null")
		if err != nil {
			t.Fatal(err)
		}
		if want := []string{"python", "lib.py", "--out", "outside-runs/r.json", "log=outside-runs/new/log", "in=2-lib.py", "/dev/null"}; !slices.Equal(command, want) {
			t.Fatalf("outside result %q", command)
		}
		if homes := n.homes(); homes["outside-runs"] != other+"/runs" || homes["2-lib.py"] != other+"/lib.py" {
			t.Fatalf("homes %v", homes)
		}
		writeFiles(t, other, map[string]string{"runs/r.json": "old"})
	}
	// A folder says what it sends, and what in it is really elsewhere.
	if err := errors.Join(os.Symlink(other+"/scene.json", other+"/set/link.json"), os.Symlink(other+"/set/deep", other+"/set/again"), os.Symlink(other+"/set", other+"/set/loop")); err != nil {
		t.Fatal(err)
	}
	if n, _, err = name(false, nil, []string{other + "/set"}, "true"); err != nil || len(n.inputs) != 3 ||
		len(n.notes) != 1 || !strings.Contains(n.notes[0], "link.json -> "+other+"/scene.json") {
		t.Fatalf("folder %v: %v", n, err)
	}
	if sent, _ := n.reportNamed(); !slices.Equal(sent, []string{other + "/set (3 files, 1 KB)"}) {
		t.Fatalf("folder notice: %q", sent)
	}
	if _, _, err = name(false, map[string]string{"prod.env": other + "/home/prod.env"}, nil, "cat", other+"/home/prod.env"); err != nil {
		t.Fatalf("a file sent on purpose: %v", err)
	}
	if err := os.Symlink(other+"/set", filepath.Join(dir, "out")); err != nil {
		t.Fatal(err)
	}
	if n, command, err = name(false, nil, nil, "true", "--out", "out/r.json"); err != nil || command[2] != "out/r.json" || !slices.Contains(n.places(nil), "out") || !n.makes["out"] {
		t.Fatalf("ignored link: %q %v", command, err)
	}
	if n, _, err = name(true, map[string]string{"scene.json": other + "/scene.json"}, nil, "cat", other+"/scene.json"); err != nil || len(n.inputs) != 1 {
		t.Fatalf("production data: %v", err)
	}
}

func TestReturnReportsUnavailableIgnoredPaths(t *testing.T) {
	dir, _ := checkout(t, map[string]string{".gitignore": "out/\n"})
	n := named{ctx: t.Context(), root: dir, keep: []string{"out", "tracked"}}
	if got := n.places([]string{"declared"}); !slices.Equal(got, []string{"out", "declared"}) || len(n.notes) != 0 {
		t.Fatalf("normal discovery: places=%q notes=%q", got, n.notes)
	}
	n.keep = []string{"tracked"}
	if got := n.places([]string{"declared"}); !slices.Equal(got, []string{"declared"}) || len(n.notes) != 0 {
		t.Fatalf("no ignored paths: places=%q notes=%q", got, n.notes)
	}
	n.keep = []string{"out"}
	if err := os.RemoveAll(filepath.Join(dir, ".git")); err != nil {
		t.Fatal(err)
	}
	if got := n.places([]string{"declared"}); !slices.Equal(got, []string{"declared"}) ||
		len(n.notes) != 1 || !strings.Contains(n.notes[0], "could not find ignored return paths") {
		t.Fatalf("failed discovery: places=%q notes=%q", got, n.notes)
	}
}

func TestTrials(t *testing.T) {
	commands := trialCommands(t.TempDir(), []string{"python", "try.py", "--out", "r{}.json", "{}"}, []string{"1", "--seed 2", "1"})
	pieces, err := trialPieces(commands, []string{"1", "--seed 2", "1"})
	if err != nil || len(pieces) != 3 || pieces[1].Key != "seed-2" || pieces[2].Key != "1-2" || !slices.Equal(pieces[1].Args, []string{"r--seed 2.json", "--seed", "2"}) {
		t.Fatalf("%+v %v", pieces, err)
	}
	if got := trialCommands(t.TempDir(), []string{"echo"}, []string{"a b"}); !slices.Equal(got[0], []string{"echo", "a", "b"}) {
		t.Fatalf("appended %q", got)
	}
	if _, err := trialPieces([][]string{{"a"}, {"b"}}, []string{"a", "b"}); err == nil {
		t.Fatal("trials with no shared program")
	}
}

func TestReturnFilesFailsWhenItCannotWriteStartMarkers(t *testing.T) {
	for _, name := range []string{".myce-start", ".myce-tick"} {
		t.Run(name, func(t *testing.T) {
			work := t.TempDir()
			if err := os.Mkdir(filepath.Join(work, name), 0700); err != nil {
				t.Fatal(err)
			}
			checkReturnFilesMarkerFailure(t, work, name)
		})
	}
	t.Run("comparison", func(t *testing.T) {
		bin := t.TempDir()
		// A search can emit a match before reporting a traversal error.
		const find = `#!/bin/sh
if [ "$1" = .myce-tick ]; then
	printf '%s\n' .myce-tick
	printf '%s\n' 'fixture: marker comparison failed' >&2
	exit 1
fi
`
		if err := os.WriteFile(filepath.Join(bin, "find"), []byte(find), 0700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
		checkReturnFilesMarkerFailure(t, t.TempDir(), "fixture: marker comparison failed")
	})
}

func checkReturnFilesMarkerFailure(t *testing.T, work, diagnostic string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	argv := returnFiles([]string{"sh", "-c", "touch ran"}, nil, nil, nil)
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Dir = work
	out, err := cmd.CombinedOutput()
	if _, err := os.Stat(filepath.Join(work, "ran")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("command ran after marker failure: %v", err)
	}
	if ctx.Err() != nil || err == nil || !strings.Contains(string(out), diagnostic) {
		t.Fatalf("marker failure: %v (context: %v), output %q", err, ctx.Err(), out)
	}
}

// The files a command writes come back, from a failure too, and never replace
// a newer copy here.
func TestReturnFiles(t *testing.T) {
	ctx := context.Background()
	files := map[string]string{".gitignore": "out/\nother/\ncache/\n", "edit.txt": "old", "mine.txt": "old", "still.txt": "same"}
	dir, _ := checkout(t, files)
	tree, sent, err := worktree(ctx, dir, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	job := func(script string) string {
		t.Helper()
		work := t.TempDir()
		writeFiles(t, work, files)
		writeFiles(t, work, map[string]string{"out/before.txt": "1", "cache/CACHEDIR.TAG": ""})
		time.Sleep(20 * time.Millisecond) // a job's files are in place well before it starts
		argv := returnFiles([]string{"sh", "-c", script}, []string{"it's", "new dir", "out"}, []string{"empty dir"}, nil)
		cmd := exec.Command(argv[0], argv[1:]...)
		cmd.Dir = work
		if out, err := cmd.CombinedOutput(); cmd.ProcessState.ExitCode() != 3 || len(out) > 0 {
			t.Fatalf("%v %s", err, out)
		}
		return filepath.Join(work, WrittenFiles)
	}
	write := "[ -d 'empty dir' ] || exit 9; echo new > edit.txt; echo new > mine.txt; echo r > out/r.txt; ln out/r.txt out/same.txt; mkdir -p 'new dir' other __pycache__; echo n > 'new dir/-n.txt'; echo o > other/o; echo c > cache/c; echo p > __pycache__/p; "
	one := job(write + "echo $PWD > differs.txt; exit 3")
	two := job(write + "echo $PWD > differs.txt; exit 3")
	t.Chdir(dir)
	writeFiles(t, dir, map[string]string{"mine.txt": "edited since"})
	r := receipt{JobID: "job-1", Source: sent}
	if tree != sent.Tree || ownFolder(filepath.Join(".mycelium", "receipts")) != nil || os.Mkdir(filepath.Join(".mycelium", "receipts", "x"), 0700) != nil ||
		writeJSON(filepath.Join(".mycelium", "receipts", "x", "receipt.json"), r) != nil {
		t.Fatal("receipt")
	}
	for range 2 { // a second wait changes nothing
		l, err := Land(ctx, "job-1", map[string]string{"a": one, "b": two}, true)
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(l.Files, []string{"edit.txt", "new dir/-n.txt", "out/r.txt", "out/same.txt"}) || !slices.Equal(l.Aside, []string{"a/differs.txt", "b/differs.txt", "a/mine.txt", "b/mine.txt"}) || !slices.Equal(l.Left, []string{"other/"}) {
			t.Fatalf("%+v", l)
		}
	}
	mine, _ := os.ReadFile("mine.txt")
	edit, _ := os.ReadFile("edit.txt")
	if string(mine) != "edited since" || string(edit) != "new\n" {
		t.Fatalf("mine %q edit %q", mine, edit)
	}
	if err := os.Remove("edit.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := Land(ctx, "job-1", map[string]string{"a": one, "b": two}, true); err != nil {
		t.Fatal(err)
	}
	if edit, err := os.ReadFile("edit.txt"); err != nil || string(edit) != "new\n" {
		t.Fatalf("explicit return after deletion: %q, %v", edit, err)
	}
	if out, err := exec.Command("git", "status", "--porcelain").Output(); err != nil || strings.Contains(string(out), ".mycelium") {
		t.Fatalf("%s %v", out, err)
	}
}

// A rerun replaces what an earlier run left, here or outside the project. An
// older run collected late doesn't, and an edit always stays.
func TestLandAgain(t *testing.T) {
	t.Setenv("COPYFILE_DISABLE", "1") // Keep macOS extended attributes out of the fixture.
	ctx := context.Background()
	dir, _ := checkout(t, map[string]string{".gitignore": "out/\n"})
	other := t.TempDir()
	t.Chdir(dir)
	_, sent, err := worktree(ctx, dir, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	sent.Homes = map[string]string{"outside-x": other}
	work, again := t.TempDir(), true
	run := func(id, text string) Landed {
		t.Helper()
		receipts := filepath.Join(".mycelium", "receipts", id)
		if _, err := os.Stat(receipts); err != nil {
			if err := errors.Join(os.MkdirAll(receipts, 0700), writeJSON(filepath.Join(receipts, "receipt.json"), receipt{JobID: id, Source: sent})); err != nil {
				t.Fatal(err)
			}
			time.Sleep(5 * time.Millisecond)
		}
		writeFiles(t, work, map[string]string{"out/a.txt": text, "outside-x/r.json": text, leftFile: ""})
		archive := filepath.Join(work, "w.tar")
		if out, err := exec.Command("tar", "-C", work, "-cf", archive, leftFile, "out", "outside-x").CombinedOutput(); err != nil {
			t.Fatalf("%v %s", err, out)
		}
		l, err := Land(ctx, id, map[string]string{"": archive}, again)
		if err != nil {
			t.Fatal(err)
		}
		return l
	}
	read := func() string {
		a, _ := os.ReadFile("out/a.txt")
		b, _ := os.ReadFile(filepath.Join(other, "r.json"))
		return string(a) + " " + string(b)
	}
	run("one", "partial")
	if l := run("two", "good"); read() != "good good" || !slices.Equal(l.Files, []string{"out/a.txt", filepath.Join(other, "r.json")}) {
		t.Fatalf("rerun: %q %+v", read(), l)
	}
	if l := run("one", "partial"); read() != "good good" || len(l.Aside) != 2 {
		t.Fatalf("older run: %q %+v", read(), l)
	}
	writeFiles(t, dir, map[string]string{"out/a.txt": "mine"})
	if l := run("three", "better"); read() != "mine better" || !slices.Equal(l.Aside, []string{"out/a.txt"}) {
		t.Fatalf("edit: %q %+v", read(), l)
	}
	if runtime.GOOS == "windows" {
		return
	}
	alias := filepath.Join(other, "alias")
	if err := os.Link(filepath.Join(other, "r.json"), alias); err != nil {
		t.Fatal(err)
	}
	if l := run("linked", "new"); len(l.Locked) != 0 || !slices.Equal(l.HardLinked, []string{"outside-x/r.json"}) || read() != "mine better" {
		t.Fatalf("hard links: %+v %q", l, read())
	}
	if err := os.Remove(alias); err != nil {
		t.Fatal(err)
	}
	// A returned file keeps the mode of the one it replaces, and one that is
	// write-protected stays as it is.
	r := filepath.Join(other, "r.json")
	if err := errors.Join(os.Chmod(r, 0700), os.Remove("out/a.txt")); err != nil {
		t.Fatal(err)
	}
	run("four", "best")
	if info, err := os.Stat(r); err != nil || info.Mode().Perm() != 0700 || read() != "best best" {
		t.Fatalf("mode: %v %v %q", info, err, read())
	}
	if err := errors.Join(os.Chmod(r, 0400), os.Chmod("out/a.txt", 0400)); err != nil {
		t.Fatal(err)
	}
	if l := run("five", "next"); read() != "best best" || !slices.Equal(l.Locked, []string{"out/a.txt", "outside-x/r.json"}) {
		t.Fatalf("write-protected: %q %+v", read(), l)
	}
	// Waiting again for a finished job doesn't redo what it put back.
	if err := errors.Join(os.Chmod(r, 0600), os.WriteFile(r, []byte("better"), 0600), os.Chmod("out/a.txt", 0600), os.Remove("out/a.txt")); err != nil {
		t.Fatal(err)
	}
	again = false
	if l := run("four", "best"); read() != " better" || len(l.Earlier) != 2 || len(l.Files)+len(l.Aside) != 0 {
		t.Fatalf("second wait: %q %+v", read(), l)
	}
}

func TestLandSameBytesKeepsNewerReceipt(t *testing.T) {
	t.Chdir(t.TempDir())
	work := t.TempDir()
	archive := filepath.Join(work, "result.tar")
	first := time.Date(2026, time.January, 1, 0, 0, 0, 0, time.UTC)
	for i, id := range []string{"early", "middle", "late"} {
		name := filepath.Join(".mycelium", "receipts", id, "receipt.json")
		if err := os.MkdirAll(filepath.Dir(name), 0700); err != nil {
			t.Fatal(err)
		}
		if err := writeJSON(name, receipt{JobID: id, Source: &Sent{}}); err != nil {
			t.Fatal(err)
		}
		when := first.Add(time.Duration(i) * time.Hour)
		if err := os.Chtimes(name, when, when); err != nil {
			t.Fatal(err)
		}
	}

	land := func(id, content string) Landed {
		t.Helper()
		writeFiles(t, work, map[string]string{"answer": content})
		if out, err := exec.Command("tar", "-C", work, "-cf", archive, "answer").CombinedOutput(); err != nil {
			t.Fatalf("tar: %s: %v", out, err)
		}
		got, err := Land(t.Context(), id, map[string]string{"": archive}, false)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	land("late", "newest")
	land("early", "newest")
	got := land("middle", "older")
	if data, err := os.ReadFile("answer"); err != nil || string(data) != "newest" || !slices.Equal(got.Aside, []string{"answer"}) {
		t.Fatalf("the middle job displaced the newest result: answer=%q, aside=%v, error=%v", data, got.Aside, err)
	}
}

func TestPortableXcrunDeclaresToolRequirements(t *testing.T) {
	fixture, err := os.ReadFile("testdata/xcrun.json")
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Args  []string
		Needs string
	}
	if err := json.Unmarshal(fixture, &cases); err != nil {
		t.Fatal(err)
	}
	dir, _ := checkout(t, map[string]string{"sample": "fixture"})
	t.Chdir(dir)
	for _, c := range cases {
		sub, _, err := Portable(t.Context(), PortableOptions{Command: append([]string{"xcrun"}, c.Args...), OS: "macos", Project: "p", Discovery: &Discovery{}, Resolve: true}, contract.Overrides{})
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"xcrun"}
		if c.Needs != "" {
			want = append(want, c.Needs)
		}
		if got := sub.Spec.Needs.Tools; !slices.Equal(got, want) {
			t.Fatalf("xcrun %v requires %v, want %v", c.Args, got, want)
		}
	}
	alternate := []string{"DEVELOPER_DIR=/Applications/Alternate.app", "xcrun", "--find", "metal"}
	sub, _, err := Portable(t.Context(), PortableOptions{Command: alternate, OS: "macos", Project: "p", Discovery: &Discovery{}, Resolve: true}, contract.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(sub.Spec.Needs.Tools, []string{"xcrun"}) {
		t.Fatalf("explicit Xcode incorrectly requires the host's Metal compiler: %v", sub.Spec.Needs.Tools)
	}
}

func TestCommandNamedResultSurvivesSizeSelection(t *testing.T) {
	// Only the command line names model.pt. Its size alone exceeds the
	// scaled-down budget. A replaced source file is an edit by path.
	files := map[string]string{"train.py": `import sys, os
open(sys.argv[-1], "w").write("m" * 32)
open("log.txt", "w").write("ok")
for name in ["edit", "replace", "temporary"]:
    path = name + ".dat"
    if name == "replace":
        os.unlink(path)
    open(path, "w").write("x" * 32)
`, "edit.dat": "original", "replace.dat": "original"}
	dir, _ := checkout(t, files)
	t.Chdir(dir)
	sub, _, err := Portable(t.Context(), PortableOptions{
		Command: []string{"python", "train.py", "--out", "model.pt"},
		Outputs: []string{"log.txt"}, Project: "p", Return: true, Resolve: true,
	}, contract.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	if _, required := sub.Spec.Outputs["model.pt"]; required {
		t.Fatal("inference made model.pt a required output")
	}
	work := t.TempDir()
	writeFiles(t, work, files)
	argv := sub.Spec.Run.Command
	argv[2] = strings.Replace(argv[2], "104857600", "18", 1)
	// Some test hosts have only the versioned interpreter.
	if _, err := exec.LookPath("python"); err != nil {
		argv[slices.Index(argv, "python")] = "python3"
	}
	cmd := exec.Command(argv[0], argv[1:]...)
	cmd.Dir = work
	if log, err := cmd.CombinedOutput(); err != nil || !strings.Contains(string(log), "--output temporary.dat") {
		t.Fatalf("command: %v, %s", err, log)
	}
	names, _, err := Unpack(filepath.Join(work, WrittenFiles), t.TempDir())
	if err != nil || !slices.Equal(names, []string{"edit.dat", "log.txt", "model.pt", "replace.dat"}) {
		t.Fatalf("returned %q: %v", names, err)
	}
}

func TestScriptCommand(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	for name, want := range map[string]string{"hello.py": "python3", "hello.sh": "sh", "hello.js": "node", "hello.ts": "node"} {
		writeFiles(t, dir, map[string]string{name: "hello"})
		for _, mode := range []os.FileMode{0644, 0755} {
			if err := os.Chmod(name, mode); err != nil {
				t.Fatal(err)
			}
			if got := scriptCommand([]string{name, "arg"}); !slices.Equal(got, []string{want, name, "arg"}) {
				t.Fatal(got)
			}
		}
	}
	if err := os.WriteFile(filepath.Join(bin, "hello.py"), []byte("ok"), 0755); err != nil {
		t.Fatal(err)
	}
	if got := scriptCommand([]string{"hello.py"}); got[0] != "hello.py" {
		t.Fatal(got)
	}
}

func TestLooseScript(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("HOME", dir)
	writeFiles(t, dir, map[string]string{"hello.py": "import helper\nprint('omit.py', 'big/data')", "helper.py": "from pkg import other", "pkg/__init__.py": "", "pkg/other.py": "import helper", "pkg/private.py": "pass", ".env": "secret", ".gitignore": "omit.py\n", "omit.py": "pass", "private": "local", "big/data": "data"})
	for _, command := range [][]string{{"hello.py"}, {"python3", "hello.py"}} {
		d := &Discovery{}
		sub, release, err := Portable(t.Context(), PortableOptions{Command: command, Project: "example", Return: true, Discovery: d}, contract.Overrides{})
		if err != nil {
			t.Fatal(err)
		}
		release()
		if len(d.Notes) != 0 {
			t.Fatalf("unexpected advice for excluded inputs: %v", d.Notes)
		}
		var sent []string
		for name := range sub.Spec.Files {
			if !contract.SourcePart(name) {
				sent = append(sent, name)
			}
		}
		slices.Sort(sent)
		if !slices.Equal(sent, []string{"hello.py", "helper.py", "pkg/__init__.py", "pkg/other.py"}) || d.Observed.SourceFiles != 0 || !slices.Contains(sub.Spec.Run.Command, "python3") {
			t.Fatalf("inputs %v, source %d", sent, d.Observed.SourceFiles)
		}
	}
	for _, name := range []string{"omit.py", ".env"} {
		_, release, err := Portable(t.Context(), PortableOptions{Command: []string{"hello.py", name}, Return: true}, contract.Overrides{})
		if err == nil {
			release()
			t.Fatalf("sent %s", name)
		}
	}
}

func TestRunFromSubfolder(t *testing.T) {
	dir, _ := checkout(t, map[string]string{"root.txt": "top", "a b/hello.py": "print(1)", ".mycelium/adapter.yaml": "project: example\n"})
	t.Chdir(filepath.Join(dir, "a b"))
	d := &Discovery{}
	sub, release, err := Portable(t.Context(), PortableOptions{Command: []string{"hello.py"}, Return: true, Discovery: d}, contract.Overrides{})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	cmd := sub.Spec.Run.Command
	if sub.Spec.Project != "example" || !slices.Contains(d.Observed.Files, "a b/hello.py") || !slices.Equal(cmd[len(cmd)-3:], []string{"./a b", "python3", "hello.py"}) {
		t.Fatalf("project=%s files=%v command=%v", sub.Spec.Project, d.Observed.Files, cmd)
	}
}

func TestPlainCommandHostHold(t *testing.T) {
	hold := contract.HostHold{Only: []string{"example", "other/eval"}}
	root, _ := checkout(t, map[string]string{".mycelium/adapter.yaml": "project: example\n", "sub/hello.py": "pass"})
	loose := t.TempDir()
	writeFiles(t, loose, map[string]string{".mycelium/adapter.yaml": "project: other\n", "hello.py": "pass"})
	eval := "eval"
	for _, tc := range []struct {
		dir     string
		command []string
		class   *string
		blocked bool
	}{
		{filepath.Join(root, "sub"), []string{"hello.py"}, nil, false},
		{loose, []string{"python3", "hello.py"}, nil, true},
		{loose, []string{"hello.py"}, &eval, false},
	} {
		t.Chdir(tc.dir)
		sub, release, err := Portable(t.Context(), PortableOptions{Command: tc.command, Return: true}, contract.Overrides{Class: tc.class})
		if err != nil {
			t.Fatal(err)
		}
		release()
		if hold.Blocks(sub.Spec.Project, sub.Spec.Class) != tc.blocked {
			t.Errorf("%v sent as %s/%s, want blocked=%v", tc.command, sub.Spec.Project, sub.Spec.Class, tc.blocked)
		}
	}
}

func TestSuppliedGoFlags(t *testing.T) {
	ctx := t.Context()
	dir, gitRun := checkout(t, map[string]string{"go.mod": "module x\n", "main.go": `package x
// Caller holds the lock.
var myCaller int
`})
	tree := strings.TrimSpace(gitRun("rev-parse", "HEAD^{tree}"))
	for _, tc := range []struct {
		name, class, data string
		env, want         map[string]string
	}{
		{"ordinary", "experiment", "", nil, map[string]string{"GOFLAGS": "-trimpath -count=1"}},
		{"production", "production", "", nil, nil},
		{"private", "test", contract.WorkerDataEphemeral, nil, nil},
		{"explicit", "test", "", map[string]string{"GOFLAGS": "-race"}, map[string]string{"GOFLAGS": "-race"}},
		{"empty", "test", "", map[string]string{"GOFLAGS": ""}, map[string]string{"GOFLAGS": ""}},
	} {
		var e entry
		e.Class, e.WorkerData, e.Run.Env = tc.class, tc.data, tc.env
		e.defaultGoFlags(ctx, dir, tree, nil)
		if !maps.Equal(e.Run.Env, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, e.Run.Env, tc.want)
		}
	}
	// A new file in the frozen checkout or an extra input can use an alias.
	file := "package x\nimport rt \"runtime\"\nvar where = rt.Ca" + "ller\n"
	writeFiles(t, dir, map[string]string{"where_test.go": file})
	edited, _, err := worktree(ctx, dir, source{}, false)
	if err != nil {
		t.Fatal(err)
	}
	for snapshot, inputs := range map[string]map[string]string{edited: nil, tree: {"x.go": "where_test.go"}, "missing-tree": nil} {
		var e entry
		e.defaultGoFlags(ctx, dir, snapshot, inputs)
		if e.Run.Env["GOFLAGS"] != "-count=1" {
			t.Errorf("%s: %v", snapshot, e.Run.Env)
		}
	}
}

func TestRunSpecKeepsArgumentsThatStartWithALineBreak(t *testing.T) {
	for _, command := range [][]string{
		{"python3", "-c", "\nimport os\nif True:\n    print(\"a: b\")\n"},
		{"sh", "-c", "\n  echo a: b\n\n", "\n", "\\n", "\t\u00e9'\""},
		{"echo", "one\ntwo"},
	} {
		run := contract.RunSpec{Command: command, Env: map[string]string{"A": "1"}, MemoryGB: 2}
		var node yaml.Node
		if err := node.Encode(struct {
			Run contract.RunSpec `yaml:"run"`
		}{run}); err != nil {
			t.Errorf("%q: %v", command, err)
			continue
		}
		data, err := yaml.Marshal(&node)
		if err != nil {
			t.Fatal(err)
		}
		var back struct {
			Run contract.RunSpec `yaml:"run"`
		}
		if err := yaml.Unmarshal(data, &back); err != nil || !reflect.DeepEqual(back.Run, run) {
			t.Errorf("%q came back as %q: %v", command, back.Run.Command, err)
		}
	}
}
