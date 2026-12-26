package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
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
	for _, dir := range dirs {
		state, err := skillState(dir, want)
		if err != nil {
			return err
		}
		report[dir] = state
		if args[0] == "status" {
			if !asJSON {
				fmt.Fprintf(s.out, "%s: %s (binary %s)\n", dir, state, Version)
			}
			continue
		}
		if state == "current" {
			continue
		}
		if (state == "edited" || state == "unmanaged") && !replace {
			return fmt.Errorf("%s is %s; rerun with --replace to move it aside and install %s", dir, state, Version)
		}
		fmt.Fprintf(s.out, "%s: install %s (was %s)\n", dir, Version, state)
		if dry {
			continue
		}
		if state == "edited" || state == "unmanaged" {
			if err := os.Rename(dir, dir+".replaced-"+time.Now().UTC().Format("20060102T150405Z")); err != nil {
				return err
			}
		}
		if err := writeSkill(dir, want); err != nil {
			return err
		}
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

// skillState is missing, current, outdated (an untouched older copy),
// edited or unmanaged.
func skillState(dir string, want map[string][]byte) (string, error) {
	info, err := os.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return "missing", nil
	}
	if err != nil {
		return "", err
	}
	var rec skillRecord
	data, err := os.ReadFile(filepath.Join(dir, skillMarker))
	if info.Mode()&fs.ModeSymlink != 0 || err != nil || json.Unmarshal(data, &rec) != nil {
		return "unmanaged", nil
	}
	for name, sum := range rec.Files {
		if b, err := os.ReadFile(filepath.Join(dir, name)); err != nil || digest(b) != sum {
			return "edited", nil
		}
	}
	for name, b := range want {
		if rec.Files[name] != digest(b) {
			return "outdated", nil
		}
	}
	return "current", nil
}

func writeSkill(dir string, want map[string][]byte) error {
	rec := skillRecord{Version: Version, Files: map[string]string{}}
	for name, b := range want {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(p, b, 0o644); err != nil {
			return err
		}
		rec.Files[name] = digest(b)
	}
	return writeJSON(filepath.Join(dir, skillMarker), rec)
}
