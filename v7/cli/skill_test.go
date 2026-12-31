package cli

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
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

func TestSkillUpgradePrunesOnlyUnchangedRetiredFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "mycelium")
	const removed = "references/retired.md"
	const edited = "references/edited.md"
	const gone = "references/gone.md"
	const personal = "references/personal.md"
	want := bundled()
	old := bundled()
	for _, name := range []string{removed, edited, gone} {
		old[name] = []byte("former documentation")
	}
	if err := writeSkill(dir, old, nil); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{edited: "my notes", personal: "mine"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Remove(filepath.Join(dir, gone)); err != nil {
		t.Fatal(err)
	}
	// When the existing bundle shrinks, the marker's extra files alone are
	// enough to trigger an update.
	var out bytes.Buffer
	if err := installSkill(&out, dir, want, false, true); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), removed) || strings.Contains(out.String(), edited) {
		t.Fatalf("dry run: %s", &out)
	}
	if _, err := os.Stat(filepath.Join(dir, removed)); err != nil {
		t.Fatal(err)
	}
	if err := installSkill(io.Discard, dir, want, false, false); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{removed, gone} {
		if _, err := os.Lstat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Fatalf("retired path %s: %v", name, err)
		}
	}
	for name, data := range map[string]string{edited: "my notes", personal: "mine"} {
		if b, err := os.ReadFile(filepath.Join(dir, name)); err != nil || string(b) != data {
			t.Fatalf("kept path %s: %q (%v)", name, b, err)
		}
	}
	state, rec, err := skillState(dir, want)
	if err != nil || state != "current" || len(rec.Files) != len(want)+1 {
		t.Fatalf("after refresh: %s, %d recorded files, %v", state, len(rec.Files), err)
	}
	if rec.Preserved[edited] != digest(old[edited]) || rec.Files[edited] == digest([]byte("my notes")) {
		t.Fatalf("rollback marker for edited path: %+v", rec.Preserved)
	}
	if err := installSkill(io.Discard, dir, want, false, false); err != nil {
		t.Fatal(err)
	}
}

func TestSkillPruneIgnoresAliasedPaths(t *testing.T) {
	dir := t.TempDir()
	outside := t.TempDir()
	target := filepath.Join(outside, "personal.md")
	if err := os.WriteFile(target, []byte("same bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	for name, destination := range map[string]string{"linked": outside, "link.md": target} {
		if err := os.Symlink(destination, filepath.Join(dir, name)); err != nil {
			t.Skipf("symlink unavailable: %v", err)
		}
	}
	rec := skillRecord{Files: map[string]string{}}
	original := digest([]byte("same bytes"))
	for _, name := range []string{"../personal.md", "link.md", "linked/personal.md"} {
		rec.Files[name] = original
	}
	preserved, err := pruneSkill(io.Discard, dir, rec, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(preserved) != 2 || preserved["link.md"] != original || preserved["linked/personal.md"] != original {
		t.Fatalf("preserved aliases: %+v", preserved)
	}
	if err := writeSkill(dir, nil, preserved); err != nil {
		t.Fatal(err)
	}
	state, rec, err := skillState(dir, nil)
	if err != nil || state != "current" || rec.Files["link.md"] == original {
		t.Fatalf("alias rollback guard: %q, %q, %v", state, rec.Files["link.md"], err)
	}
	alias := filepath.Join(t.TempDir(), "skill")
	if err := os.Symlink(dir, alias); err != nil {
		t.Fatal(err)
	}
	if _, err := pruneSkill(io.Discard, alias, rec, nil, false); err == nil {
		t.Fatal("pruned through a symlinked skill directory")
	}
	aliasWithSlash := alias + string(filepath.Separator)
	if err := installSkill(io.Discard, aliasWithSlash, nil, false, false); err == nil {
		t.Fatal("installed through a symlinked skill directory with a trailing slash")
	}
	for _, name := range []string{target, filepath.Join(dir, "link.md")} {
		if data, err := os.ReadFile(name); err != nil || string(data) != "same bytes" {
			t.Fatalf("untouched path %s: %q (%v)", name, data, err)
		}
	}
}
