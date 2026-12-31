package cli

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/skills"
)

const skillUsage = `usage: myce skill install [--replace] [--dry-run] [DIR...]
       myce skill status [--json] [DIR...]
       myce skill show [FILE]
DIR is a skill folder such as ~/.claude/skills/mycelium. Without DIR, myce uses
the mycelium folder under each agent home that exists: ~/.claude/skills,
~/.agents/skills and $CODEX_HOME/skills (default ~/.codex/skills).`

// skillMarker records which release installed a skill copy and each file's
// digest, so an edited copy is never overwritten silently.
const skillMarker = ".myce-skill.json"

type skillRecord struct {
	Version string            `json:"version"`
	Files   map[string]string `json:"files"`
}

func skill(ctx context.Context, s stdio, args []string) error {
	if len(args) == 0 {
		return fail(2, skillUsage)
	}
	if args[0] == "--help" || args[0] == "-h" || args[0] == "help" {
		_, err := fmt.Fprintln(s.out, skillUsage)
		return err
	}
	if args[0] == "show" {
		if len(args) == 2 && (args[1] == "--help" || args[1] == "-h") {
			_, err := fmt.Fprintln(s.out, "usage: myce skill show [FILE]")
			return err
		}
		if len(args) > 2 {
			return fail(2, skillUsage)
		}
		name := "SKILL.md"
		if len(args) == 2 {
			name = strings.TrimPrefix(args[1], "./")
		}
		data, err := skills.Mycelium.ReadFile("mycelium/" + name)
		if err != nil {
			return fmt.Errorf("no skill file %q", name)
		}
		_, err = s.out.Write(data)
		return err
	}
	if args[0] != "install" && args[0] != "status" {
		return fail(2, "unknown skill command %q\n%s", args[0], skillUsage)
	}
	f := flag.NewFlagSet("skill "+args[0], flag.ContinueOnError)
	f.SetOutput(s.err)
	var replace, dry, asJSON bool
	if args[0] == "status" {
		f.BoolVar(&asJSON, "json", false, "status as JSON")
	} else {
		f.BoolVar(&replace, "replace", false, "replace an edited or unmanaged copy (the old one is moved aside)")
		f.BoolVar(&dry, "dry-run", false, "print what would change")
	}
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	dirs := f.Args()
	if len(dirs) == 0 {
		dirs = skillDirs()
	}
	if len(dirs) == 0 {
		return errors.New("no agent home found (~/.claude, ~/.agents, ~/.codex); pass the skill folder, e.g. myce skill install ~/.claude/skills/mycelium")
	}
	want := bundled()
	report := map[string]string{}
	var installErr error
	for _, dir := range dirs {
		if args[0] == "install" {
			installErr = errors.Join(installErr, installSkill(s.out, dir, want, replace, dry))
			continue
		}
		state, _, err := skillState(dir, want)
		if err != nil {
			return err
		}
		report[dir] = state
		if !asJSON {
			fmt.Fprintf(s.out, "%s: %s (binary %s)\n", dir, state, Version)
		}
	}
	if installErr != nil {
		return installErr
	}
	if args[0] == "status" && asJSON {
		return printJSON(s.out, report)
	}
	return nil
}

func skillDirs() []string {
	home, _ := os.UserHomeDir()
	codex := cmpOr(os.Getenv("CODEX_HOME"), filepath.Join(home, ".codex"))
	var dirs []string
	for _, agent := range []string{filepath.Join(home, ".claude"), filepath.Join(home, ".agents"), codex} {
		if info, err := os.Stat(agent); err == nil && info.IsDir() {
			dirs = append(dirs, filepath.Join(agent, "skills", "mycelium"))
		}
	}
	return dirs
}

func bundled() map[string][]byte {
	files := map[string][]byte{}
	fs.WalkDir(skills.Mycelium, "mycelium", func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			files[strings.TrimPrefix(p, "mycelium/")], _ = skills.Mycelium.ReadFile(p)
		}
		return err
	})
	return files
}

func digest(b []byte) string { sum := sha256.Sum256(b); return hex.EncodeToString(sum[:]) }

func installSkill(out io.Writer, dir string, want map[string][]byte, replace, dry bool) error {
	state, rec, err := skillState(dir, want)
	if err != nil || state == "current" {
		return err
	}
	if (state == "edited" || state == "unmanaged") && !replace {
		return fmt.Errorf("%s is %s; rerun with --replace to move it aside and install %s", dir, state, Version)
	}
	fmt.Fprintf(out, "%s: install %s (was %s)\n", dir, Version, state)
	if state == "edited" || state == "unmanaged" {
		if !dry {
			if err := os.Rename(dir, dir+".replaced-"+time.Now().UTC().Format("20060102T150405Z")); err != nil {
				return err
			}
		}
	} else if state == "outdated" {
		if err := pruneSkill(out, dir, rec, want, dry); err != nil {
			return err
		}
	}
	if dry {
		return nil
	}
	return writeSkill(dir, want)
}

// skillState is missing, current, outdated (safe to refresh), edited or unmanaged.
// Only paths the new release needs can block a refresh.
func skillState(dir string, want map[string][]byte) (string, skillRecord, error) {
	var rec skillRecord
	info, err := os.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return "missing", rec, nil
	}
	if err != nil {
		return "", rec, err
	}
	if !info.IsDir() {
		return "unmanaged", rec, nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", rec, err
	}
	defer root.Close()
	data, err := readSkillFile(root, skillMarker)
	if err != nil || json.Unmarshal(data, &rec) != nil || rec.Files == nil {
		return "unmanaged", rec, nil
	}
	current := len(rec.Files) == len(want)
	for name, b := range want {
		sum, managed := rec.Files[name]
		local, err := readSkillFile(root, name)
		if managed && (err != nil || digest(local) != sum) {
			return "edited", rec, nil
		}
		if !managed && !errors.Is(err, fs.ErrNotExist) {
			return "unmanaged", rec, nil
		}
		current = current && sum == digest(b)
	}
	if current {
		return "current", rec, nil
	}
	return "outdated", rec, nil
}

// Reject symlinks even when they would resolve inside the skill directory.
// A retired path could now point to a file the installer never managed.
func readSkillFile(root *os.Root, name string) ([]byte, error) {
	path, err := filepath.Localize(name)
	if err != nil || path == "." {
		return nil, fs.ErrInvalid
	}
	parts := strings.Split(path, string(filepath.Separator))
	for i := 1; i < len(parts); i++ {
		info, err := root.Lstat(filepath.Join(parts[:i]...))
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fs.ErrInvalid
		}
	}
	info, err := root.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fs.ErrInvalid
	}
	return root.ReadFile(path)
}

func pruneSkill(out io.Writer, dir string, rec skillRecord, want map[string][]byte, dry bool) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, name := range slices.Sorted(maps.Keys(rec.Files)) {
		if _, keep := want[name]; keep || name == skillMarker {
			continue
		}
		path, err := filepath.Localize(name)
		if err != nil || path == "." {
			continue
		}
		data, err := readSkillFile(root, name)
		if err != nil || digest(data) != rec.Files[name] {
			continue
		}
		fmt.Fprintf(out, "%s: remove retired file %s\n", dir, name)
		if !dry {
			if err := root.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

func writeSkill(dir string, want map[string][]byte) error {
	rec := skillRecord{Version: Version, Files: map[string]string{}}
	for name, b := range want {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return err
		}
		if err := writeSkillFile(p, b, 0o644); err != nil {
			return err
		}
		rec.Files[name] = digest(b)
	}
	var marker bytes.Buffer
	if err := printJSON(&marker, rec); err != nil {
		return err
	}
	return writeSkillFile(filepath.Join(dir, skillMarker), marker.Bytes(), 0o600)
}

func writeSkillFile(path string, data []byte, mode fs.FileMode) error {
	f, err := os.CreateTemp(filepath.Dir(path), ".myce-skill-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err := f.Chmod(mode); err != nil {
		f.Close()
		return err
	}
	_, err = f.Write(data)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}
