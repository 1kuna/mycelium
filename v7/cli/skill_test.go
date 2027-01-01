package cli

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"mycelium/v7/localfs"
)

func TestSkillHelpAndFlagScope(t *testing.T) {
	t.Chdir(t.TempDir())
	for _, flag := range []string{"--replace", "--dry-run"} {
		t.Run("status "+flag, func(t *testing.T) {
			_, diagnostic, code := runCLI(t, "", "", "skill", "status", flag, "fixture")
			if code == 0 || !strings.Contains(diagnostic, "flag provided but not defined") {
				t.Fatalf("exit %d: %q", code, diagnostic)
			}
		})
	}
	t.Run("show help", func(t *testing.T) {
		out, diagnostic, code := runCLI(t, "", "", "skill", "show", "--help")
		if code != 0 || !strings.Contains(out+diagnostic, "myce skill show [FILE]") {
			t.Fatalf("exit %d: %q %q", code, out, diagnostic)
		}
	})
	t.Run("status JSON", func(t *testing.T) {
		out, diagnostic, code := runCLI(t, "", "", "skill", "status", "--json", "fixture")
		if code != 0 || !strings.Contains(out, `"missing"`) {
			t.Fatalf("exit %d: %q %q", code, out, diagnostic)
		}
	})
}

func TestSkillStatusReportsUnreadablePath(t *testing.T) {
	parent := filepath.Join(t.TempDir(), "regular-file")
	if err := os.WriteFile(parent, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err := skill(t.Context(), stdio{out: &out, err: io.Discard}, []string{"status", "--json", filepath.Join(parent, "mycelium")})
	if err == nil || out.Len() != 0 {
		t.Fatalf("skill status = %q, %v; want a path error and no report", out.String(), err)
	}
}

func TestSkillStatusAndDryRunDoNotWrite(t *testing.T) {
	home := useSkillTestHome(t)
	dir := filepath.Join(home, ".agents", "skills", "mycelium")
	for _, args := range [][]string{{"status", "--json", dir}, {"install", "--replace", "--dry-run", dir}} {
		if err := skill(t.Context(), stdio{out: io.Discard, err: io.Discard}, args); err != nil {
			t.Fatal(err)
		}
	}
	if entries, err := os.ReadDir(home); err != nil || len(entries) != 0 {
		t.Fatalf("status or dry run wrote to home: %v (%v)", entries, err)
	}
}

func TestSkillDefaultCodexMigration(t *testing.T) {
	for _, mode := range []string{"untouched", "edited", "extra", "explicit", "custom", "shared blocked"} {
		t.Run(mode, func(t *testing.T) {
			home := useSkillTestHome(t)
			t.Setenv("CODEX_HOME", "")
			legacy := filepath.Join(home, ".codex", "skills", "mycelium")
			shared := filepath.Join(home, ".agents", "skills", "mycelium")
			if err := writeSkill(legacy, bundled()); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			install := func(args ...string) error {
				out.Reset()
				return skill(t.Context(), stdio{out: &out, err: io.Discard}, append([]string{"install"}, args...))
			}
			expected := string(bundled()["SKILL.md"])
			switch mode {
			case "edited":
				expected = "local edit"
				writeTestSkillFile(t, legacy, "SKILL.md", expected)
			case "extra":
				writeTestSkillFile(t, legacy, "notes.md", "personal notes")
			case "explicit":
				dir := filepath.Join(home, "manual", "mycelium")
				if err := install(dir); err != nil {
					t.Fatal(err)
				}
				checkSkillFile(t, legacy, "SKILL.md", expected)
				checkSkillFile(t, dir, "SKILL.md", expected)
				if err := install(); err != nil {
					t.Fatal(err)
				}
				checkSkillFile(t, dir, "SKILL.md", expected)
				return
			case "custom":
				custom := filepath.Join(home, "custom")
				customSkill := filepath.Join(custom, "skills", "mycelium")
				t.Setenv("CODEX_HOME", custom)
				if err := writeSkill(customSkill, bundled()); err != nil {
					t.Fatal(err)
				}
				if err := writeSkill(shared, map[string][]byte{"SKILL.md": []byte("outdated shared copy")}); err != nil {
					t.Fatal(err)
				}
				writeTestSkillFile(t, custom, "config.toml", "# custom settings")
				if err := install(); err != nil {
					t.Fatal(err)
				}
				checkSkillFile(t, shared, "SKILL.md", expected)
				checkSkillFile(t, custom, "config.toml", "# custom settings")
				for _, dir := range []string{legacy, customSkill} {
					if _, err := os.Stat(dir); !os.IsNotExist(err) {
						t.Fatalf("legacy copy in %s still active: %v", dir, err)
					}
					saved := skillBackups(t, dir, "retired-")
					if len(saved) != 1 {
						t.Fatalf("retired copies of %s: %v", dir, saved)
					}
					checkSkillFile(t, saved[0], "SKILL.md", expected)
				}
				return
			case "shared blocked":
				if err := os.MkdirAll(shared, 0o755); err != nil {
					t.Fatal(err)
				}
				if err := install(); err == nil {
					t.Fatal("installed over an unmanaged shared copy")
				}
				checkSkillFile(t, legacy, "SKILL.md", expected)
				return
			}
			if err := install("--dry-run"); err != nil {
				t.Fatal(err)
			}
			checkSkillFile(t, legacy, "SKILL.md", expected)
			if _, err := os.Stat(shared); !os.IsNotExist(err) {
				t.Fatalf("dry run created the shared copy: %v", err)
			}
			if _, err := os.Stat(filepath.Join(home, ".local")); !os.IsNotExist(err) {
				t.Fatalf("dry run created backup state: %v", err)
			}
			if err := install(); err != nil {
				t.Fatal(err)
			}
			checkSkillFile(t, shared, "SKILL.md", string(bundled()["SKILL.md"]))
			if mode != "untouched" {
				checkSkillFile(t, legacy, "SKILL.md", expected)
				if mode == "extra" {
					checkSkillFile(t, legacy, "notes.md", "personal notes")
				}
				if !strings.Contains(out.String(), "kept legacy Codex skill because") {
					t.Fatalf("missing reason for leaving the legacy copy: %q", out.String())
				}
				return
			}
			if _, err := os.Stat(legacy); !os.IsNotExist(err) {
				t.Fatalf("legacy copy still active: %v", err)
			}
			saved := skillBackups(t, legacy, "retired-")
			if len(saved) != 1 {
				t.Fatalf("retired backups: %v", saved)
			}
			checkSkillFile(t, saved[0], "SKILL.md", expected)
		})
	}
}

func TestSkillRefreshBacksUpWholeFolder(t *testing.T) {
	useSkillTestHome(t)
	dir := filepath.Join(t.TempDir(), "skills", "mycelium")
	old := map[string][]byte{"SKILL.md": []byte("old"), "references/retired.md": []byte("retired")}
	next := map[string][]byte{"SKILL.md": []byte("next")}
	last := map[string][]byte{"SKILL.md": []byte("last")}
	install := func(want map[string][]byte, replace bool, rename func(string, string) error) {
		t.Helper()
		if err := installSkill(t.Context(), io.Discard, dir, want, replace, false, rename); err != nil {
			t.Fatal(err)
		}
	}
	install(old, false, os.Rename)
	install(next, false, os.Rename)
	latest := skillBackups(t, dir, "auto-")
	if len(latest) != 1 {
		t.Fatalf("automatic backups: %v", latest)
	}
	checkSkillFile(t, latest[0], "references/retired.md", "retired")
	if _, err := os.Lstat(filepath.Join(dir, "references/retired.md")); !os.IsNotExist(err) {
		t.Fatalf("retired page in active folder: %v", err)
	}
	install(last, false, os.Rename)
	if newer := skillBackups(t, dir, "auto-"); len(newer) != 1 || newer[0] == latest[0] {
		t.Fatalf("after rotation: %v", newer)
	}

	for name, content := range map[string]string{"personal.md": "my own notes", "SKILL.md": "edited"} {
		writeTestSkillFile(t, dir, name, content)
	}
	if err := installSkill(t.Context(), io.Discard, dir, next, false, false, os.Rename); err == nil {
		t.Fatal("automatic refresh accepted an edited folder")
	}
	checkSkillFile(t, dir, "SKILL.md", "edited")
	var out bytes.Buffer
	if err := installSkill(t.Context(), &out, dir, next, true, true, os.Rename); err != nil {
		t.Fatal(err)
	}
	checkSkillFile(t, dir, "personal.md", "my own notes")
	install(next, true, os.Rename)
	install(last, false, os.Rename)
	replaced := skillBackups(t, dir, "replaced-")
	if len(replaced) != 1 {
		t.Fatalf("explicit backups: %v", replaced)
	}
	checkSkillFile(t, replaced[0], "SKILL.md", "edited")
	checkSkillFile(t, replaced[0], "personal.md", "my own notes")
}

func TestSkillRefreshKeepsLateEdits(t *testing.T) {
	useSkillTestHome(t)
	dir := filepath.Join(t.TempDir(), "mycelium")
	const retired = "references/retired.md"
	old := map[string][]byte{"SKILL.md": []byte("old"), retired: []byte("retired")}
	next := map[string][]byte{"SKILL.md": []byte("next")}
	if err := installSkill(t.Context(), io.Discard, dir, old, false, false, os.Rename); err != nil {
		t.Fatal(err)
	}
	rename := func(from, to string) error {
		if from == dir {
			writeTestSkillFile(t, dir, retired, "edited during refresh")
			writeTestSkillFile(t, dir, "SKILL.md", "edited during refresh")
		}
		return os.Rename(from, to)
	}
	if err := installSkill(t.Context(), io.Discard, dir, next, false, false, rename); err != nil {
		t.Fatal(err)
	}
	checkSkillFile(t, dir, "SKILL.md", "next")
	checkSkillFile(t, skillBackups(t, dir, "auto-")[0], retired, "edited during refresh")
	if err := installSkill(t.Context(), io.Discard, dir, old, false, false, os.Rename); err != nil {
		t.Fatal(err)
	}
	if got := skillBackups(t, dir, "auto-"); len(got) != 1 {
		t.Fatalf("automatic backups: %v", got)
	}
	saved := skillBackups(t, dir, "saved-")
	if len(saved) != 1 {
		t.Fatalf("preserved backups: %v", saved)
	}
	checkSkillFile(t, saved[0], retired, "edited during refresh")
	checkSkillFile(t, saved[0], "SKILL.md", "edited during refresh")
}

func TestSkillRefreshWithExtraFiles(t *testing.T) {
	useSkillTestHome(t)
	for _, personal := range []bool{false, true} {
		t.Run(fmt.Sprintf("personal files %t", personal), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "mycelium")
			old := map[string][]byte{"SKILL.md": []byte("old"), "scripts/helper.py": []byte("old helper")}
			next := map[string][]byte{"SKILL.md": []byte("next")}
			if err := installSkill(t.Context(), io.Discard, dir, old, false, false, os.Rename); err != nil {
				t.Fatal(err)
			}
			writeTestSkillFile(t, dir, ".DS_Store", "Finder metadata")
			if err := os.Mkdir(filepath.Join(dir, "scripts", "__pycache__"), 0o755); err != nil {
				t.Fatal(err)
			}
			writeTestSkillFile(t, dir, "scripts/__pycache__/helper.pyc", "Python bytecode")
			if personal {
				writeTestSkillFile(t, dir, "scripts/personal.md", "my notes")
			}
			var out bytes.Buffer
			if err := installSkill(t.Context(), &out, dir, next, false, false, os.Rename); err != nil {
				t.Fatal(err)
			}
			checkSkillFile(t, dir, "SKILL.md", "next")
			if err := installSkill(t.Context(), io.Discard, dir, old, false, false, os.Rename); err != nil {
				t.Fatal(err)
			}
			saved := skillBackups(t, dir, "saved-")
			if !personal {
				if len(saved) != 0 || strings.Contains(out.String(), "extra files") {
					t.Fatalf("ignorable extras triggered retention: %v, %q", saved, out.String())
				}
				return
			}
			if len(saved) != 1 || !strings.Contains(out.String(), "saved previous copy with extra files in "+saved[0]) {
				t.Fatalf("personal file backup: %v, %q", saved, out.String())
			}
			checkSkillFile(t, saved[0], "scripts/personal.md", "my notes")
		})
	}
}

func TestSkillRefreshCanRetryAfterEachRename(t *testing.T) {
	useSkillTestHome(t)
	t.Run("while staging", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "mycelium")
		old := map[string][]byte{"SKILL.md": []byte("old")}
		next := map[string][]byte{"SKILL.md": []byte("next")}
		if err := installSkill(t.Context(), io.Discard, dir, old, false, false, os.Rename); err != nil {
			t.Fatal(err)
		}
		backups, err := skillBackupDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		abandoned, err := os.MkdirTemp(backups, "stage-")
		if err != nil {
			t.Fatal(err)
		}
		writeTestSkillFile(t, abandoned, "SKILL.md", "partially staged")
		checkSkillFile(t, dir, "SKILL.md", "old")
		if err := installSkill(t.Context(), io.Discard, dir, next, false, false, os.Rename); err != nil {
			t.Fatal(err)
		}
		checkSkillFile(t, dir, "SKILL.md", "next")
		if _, err := os.Lstat(abandoned); !os.IsNotExist(err) {
			t.Fatalf("abandoned stage survived retry: %v", err)
		}
	})
	for _, step := range []int{1, 2, 3} {
		t.Run(fmt.Sprintf("before operation %d", step), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "mycelium")
			old := map[string][]byte{"SKILL.md": []byte("old")}
			next := map[string][]byte{"SKILL.md": []byte("next")}
			last := map[string][]byte{"SKILL.md": []byte("last")}
			for _, want := range []map[string][]byte{old, next} {
				if err := installSkill(t.Context(), io.Discard, dir, want, false, false, os.Rename); err != nil {
					t.Fatal(err)
				}
			}
			interrupted := errors.New("interrupted")
			restoreFailed := errors.New("restore failed")
			moves := 0
			rename := func(from, to string) error {
				moves++
				switch {
				case step == 3 && moves == 3:
					return restoreFailed
				case moves == step || moves == 2 && step == 3:
					return interrupted
				}
				return os.Rename(from, to)
			}
			if err := installSkill(t.Context(), io.Discard, dir, last, false, false, rename); !errors.Is(err, interrupted) {
				t.Fatalf("interrupt: %v", err)
			} else if step == 1 && !strings.Contains(err.Error(), "move existing skill") {
				t.Fatalf("failed rename was not identified: %v", err)
			} else if step == 3 && !errors.Is(err, restoreFailed) {
				t.Fatalf("failed restore was not reported: %v", err)
			}
			state, err := skillState(dir, last)
			if expected := []string{"outdated", "outdated", "missing"}[step-1]; err != nil || state != expected {
				t.Fatalf("after interruption got %q (%v), expected %q", state, err, expected)
			}
			if step == 2 {
				checkSkillFile(t, dir, "SKILL.md", "next")
			}
			if err := installSkill(t.Context(), io.Discard, dir, last, false, false, os.Rename); err != nil {
				t.Fatal(err)
			}
			checkSkillFile(t, dir, "SKILL.md", "last")
			if got := skillBackups(t, dir, "auto-"); len(got) != 1 {
				t.Fatalf("after retry backups: %v", got)
			}
		})
	}
}

func TestSkillRefreshSerializesConcurrentInstalls(t *testing.T) {
	useSkillTestHome(t)
	dir := filepath.Join(t.TempDir(), "mycelium")
	old := map[string][]byte{"SKILL.md": []byte("old")}
	next := map[string][]byte{"SKILL.md": []byte("next")}
	if err := installSkill(t.Context(), io.Discard, dir, old, false, false, os.Rename); err != nil {
		t.Fatal(err)
	}
	firstSwapping := make(chan struct{})
	allowSwap := make(chan struct{})
	first := make(chan error, 1)
	go func() {
		first <- installSkill(t.Context(), io.Discard, dir, next, false, false, func(from, to string) error {
			if from == dir {
				close(firstSwapping)
				<-allowSwap
			}
			return os.Rename(from, to)
		})
	}()
	<-firstSwapping
	second := make(chan error, 1)
	go func() {
		second <- installSkill(t.Context(), io.Discard, dir, next, false, false, func(from, to string) error {
			return fmt.Errorf("second installer attempted to move %s to %s", from, to)
		})
	}()
	var early error
	returned := false
	select {
	case early = <-second:
		returned = true
	case <-time.After(150 * time.Millisecond):
	}
	close(allowSwap)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if returned {
		t.Fatalf("second installer returned while the first held the lock: %v", early)
	}
	if err := <-second; err != nil {
		t.Fatal(err)
	}
	checkSkillFile(t, dir, "SKILL.md", "next")
	backups := skillBackups(t, dir, "auto-")
	if len(backups) != 1 {
		t.Fatalf("automatic backups: %v", backups)
	}
	checkSkillFile(t, backups[0], "SKILL.md", "old")
}

func TestSkillRefreshThroughLinkedParent(t *testing.T) {
	useSkillTestHome(t)
	parent := t.TempDir()
	target := filepath.Join(t.TempDir(), "dotfiles")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(parent, "skills")
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("symlink unavailable: %v", err)
	}
	dir := filepath.Join(link, "mycelium")
	for _, content := range []string{"first", "second"} {
		want := map[string][]byte{"SKILL.md": []byte(content)}
		if err := installSkill(t.Context(), io.Discard, dir, want, false, false, os.Rename); err != nil {
			t.Fatal(err)
		}
	}
	checkSkillFile(t, filepath.Join(target, "mycelium"), "SKILL.md", "second")
	checkSkillFile(t, skillBackups(t, dir, "auto-")[0], "SKILL.md", "first")

	alias := filepath.Join(link, "alias")
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	if err := installSkill(t.Context(), io.Discard, alias+string(filepath.Separator), nil, false, false, os.Rename); err == nil {
		t.Fatal("silently installed over a symlinked skill folder")
	}
	checkSkillFile(t, dir, "SKILL.md", "second")
}

func TestSkillRefreshAcrossFilesystems(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("uses the Linux shared-memory filesystem")
	}
	home := useSkillTestHome(t)
	other, err := os.MkdirTemp("/dev/shm", "myce-skill-")
	if err != nil {
		t.Skipf("second filesystem unavailable: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(other) })
	from, err := localfs.Device(home)
	if err != nil {
		t.Fatal(err)
	}
	to, err := localfs.Device(other)
	if err != nil {
		t.Fatal(err)
	}
	if from == to {
		t.Skip("test home is already on the shared-memory filesystem")
	}
	target := filepath.Join(other, "skills")
	if err := os.Mkdir(target, 0755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(home, "skills")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(link, "mycelium")
	for _, text := range []string{"first", "second"} {
		if err := installSkill(t.Context(), io.Discard, dir, map[string][]byte{"SKILL.md": []byte(text)}, false, false, os.Rename); err != nil {
			t.Fatal(err)
		}
	}
	checkSkillFile(t, dir, "SKILL.md", "second")
	backups := skillBackups(t, dir, "auto-")
	if len(backups) != 1 || !strings.HasPrefix(backups[0], other+string(filepath.Separator)) ||
		strings.HasPrefix(backups[0], target+string(filepath.Separator)) {
		t.Fatalf("expected one backup outside the skill search folder on the second filesystem: %v", backups)
	}
	checkSkillFile(t, backups[0], "SKILL.md", "first")
}

func TestSkillRefreshMigratesOnlyVerifiedSiblingBackups(t *testing.T) {
	home := useSkillTestHome(t)
	dir := filepath.Join(home, ".agents", "skills", "mycelium")
	want := map[string][]byte{"SKILL.md": []byte("active")}
	if err := installSkill(t.Context(), io.Discard, dir, want, false, false, os.Rename); err != nil {
		t.Fatal(err)
	}
	const stamp = "20261231T010203Z"
	legacy := dir + ".replaced-" + stamp
	if err := writeSkill(legacy, want); err != nil {
		t.Fatal(err)
	}
	writeTestSkillFile(t, legacy, "SKILL.md", "user edit")
	unmarked := dir + ".replaced-20261231T010204Z"
	if err := os.Mkdir(unmarked, 0o755); err != nil {
		t.Fatal(err)
	}
	writeTestSkillFile(t, unmarked, "SKILL.md", "user folder")
	wrongName := dir + ".replaced-manual"
	if err := writeSkill(wrongName, want); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"status", dir}, {"install", "--dry-run", dir}} {
		if err := skill(t.Context(), stdio{out: io.Discard, err: io.Discard}, args); err != nil {
			t.Fatal(err)
		}
		checkSkillFile(t, legacy, "SKILL.md", "user edit")
	}
	if err := installSkill(t.Context(), io.Discard, dir, want, false, false, os.Rename); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(legacy); !os.IsNotExist(err) {
		t.Fatalf("managed sibling survived migration: %v", err)
	}
	saved := skillBackups(t, dir, "replaced-legacy-")
	if len(saved) != 1 || filepath.Base(saved[0]) != "replaced-legacy-"+stamp {
		t.Fatalf("migrated backups: %v", saved)
	}
	state := filepath.Join(home, ".local", "share", "mycelium", "skill-backups", ".agents")
	if relative, err := filepath.Rel(state, saved[0]); err != nil || !filepath.IsLocal(relative) || strings.HasPrefix(relative, "..") {
		t.Fatalf("backup %q outside agent state %q", saved[0], state)
	}
	checkSkillFile(t, saved[0], "SKILL.md", "user edit")
	checkSkillFile(t, unmarked, "SKILL.md", "user folder")
	checkSkillFile(t, wrongName, "SKILL.md", "active")
	checkSkillFile(t, dir, "SKILL.md", "active")
}

func useSkillTestHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	return home
}

func skillBackups(t *testing.T, dir, prefix string) []string {
	t.Helper()
	root, err := skillBackupDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	var matches []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), prefix) {
			matches = append(matches, filepath.Join(root, entry.Name()))
		}
	}
	return matches
}

func checkSkillFile(t *testing.T, dir, name, expected string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil || string(data) != expected {
		t.Fatalf("%s = %q (%v), expected %q", name, data, err, expected)
	}
}

func writeTestSkillFile(t *testing.T, dir, name, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}
