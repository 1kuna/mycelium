package cli

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"mycelium/skills"
	"mycelium/v7/localfs"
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
			installErr = errors.Join(installErr, installSkill(ctx, s.out, dir, want, replace, dry, os.Rename))
			continue
		}
		state, err := skillState(dir, want)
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

// Work beside the destination on the same filesystem. The active folder is
// either complete or absent, so a rerun can always install a missing copy.
func installSkill(ctx context.Context, out io.Writer, dir string, want map[string][]byte, replace, dry bool, rename func(string, string) error) error {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	var backups string
	if !dry {
		backups, err = skillBackupDir(dir)
		if err != nil {
			return err
		}
		lock, err := lockSkillRefresh(ctx, backups)
		if err != nil {
			return err
		}
		defer lock.Close()
	}
	state, err := skillState(dir, want)
	if err != nil {
		return err
	}
	explicit := state == "edited" || state == "unmanaged"
	if explicit && !replace {
		return fmt.Errorf("%s is %s; rerun with --replace to move it aside and install %s", dir, state, Version)
	}
	if state != "current" {
		fmt.Fprintf(out, "%s: install %s (was %s)\n", dir, Version, state)
	}
	if dry {
		return nil
	}
	if state != "current" {
		stage, err := os.MkdirTemp(backups, "stage-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(stage)
		if err := writeSkill(stage, want); err != nil {
			return err
		}
		if err := os.Chmod(stage, 0o755); err != nil {
			return err
		}
		if state != "missing" {
			prefix := "auto-"
			if replace {
				prefix = "replaced-"
			}
			backup := filepath.Join(backups, prefix+time.Now().UTC().Format("20060102T150405.000000000Z"))
			if err := rename(dir, backup); err != nil {
				return fmt.Errorf("move existing skill %s to backup: %w", dir, err)
			}
			fmt.Fprintf(out, "%s: saved previous copy in %s\n", dir, backup)
		}
		if err := rename(stage, dir); err != nil {
			return fmt.Errorf("publish staged skill %s: %w", dir, err)
		}
	}
	return trimSkillBackups(backups)
}

// Follow the configured skill parent (including a dotfiles symlink), but do
// not follow aliases in the installer-owned backup path. The hidden directory
// keeps old copies out of the agent's skill list.
func skillBackupDir(dir string) (string, error) {
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", err
	}
	backup := parent
	for _, part := range []string{".myce-skill-backups", filepath.Base(dir)} {
		backup = filepath.Join(backup, part)
		if err := os.Mkdir(backup, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return "", err
		}
		info, err := os.Lstat(backup)
		if err != nil {
			return "", err
		}
		if !info.IsDir() {
			return "", fmt.Errorf("%s: expected a skill backup directory", backup)
		}
	}
	return backup, nil
}

func lockSkillRefresh(ctx context.Context, backups string) (*localfs.HeldLock, error) {
	lock, err := os.OpenFile(filepath.Join(backups, "refresh.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	// Leave the lock file in place so every waiter uses the same inode.
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		err := localfs.TryLockCurrent(lock)
		if err == nil {
			return &localfs.HeldLock{File: lock}, nil
		}
		if !localfs.LockBusy(err) {
			lock.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
			lock.Close()
			return nil, ctx.Err()
		case <-tick.C:
		}
	}
}

// Keep the newest automatic copy. If a late edit traveled with an older copy,
// give that backup a permanent name. Explicit replacements are never swept.
func trimSkillBackups(dir string) error {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer root.Close()
	entries, err := fs.ReadDir(root.FS(), ".")
	if err != nil {
		return err
	}
	newest := true
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		name := entry.Name()
		if entry.IsDir() && strings.HasPrefix(name, "stage-") {
			if err := root.RemoveAll(name); err != nil {
				return err
			}
		}
		if !strings.HasPrefix(name, "auto-") {
			continue
		}
		if newest {
			newest = false
			continue
		}
		state, err := skillState(filepath.Join(dir, name), nil)
		if err != nil {
			return err
		}
		if state == "edited" || state == "unmanaged" {
			if err := root.Rename(name, "saved-"+strings.TrimPrefix(name, "auto-")); err != nil {
				return err
			}
			continue
		}
		if err := root.RemoveAll(name); err != nil {
			return err
		}
	}
	return nil
}

// A folder is eligible for automatic replacement only if it still contains
// exactly the files the marker describes. Unknown files, missing files and
// symlinks all require an explicit replacement.
func skillState(dir string, want map[string][]byte) (string, error) {
	dir = filepath.Clean(dir)
	info, err := os.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return "missing", nil
	}
	if err != nil {
		return "", err
	}
	if !info.IsDir() {
		return "unmanaged", nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	defer root.Close()
	marker, err := root.Lstat(skillMarker)
	if err != nil || !marker.Mode().IsRegular() {
		return "unmanaged", nil
	}
	var rec skillRecord
	data, err := root.ReadFile(skillMarker)
	if err != nil || json.Unmarshal(data, &rec) != nil || rec.Files == nil {
		return "unmanaged", nil
	}
	dirs := map[string]bool{".": true}
	for name := range rec.Files {
		if !fs.ValidPath(name) || name == "." || name == skillMarker {
			return "unmanaged", nil
		}
		for parent := path.Dir(name); !dirs[parent]; parent = path.Dir(parent) {
			dirs[parent] = true
		}
	}
	count := 0
	edited := false
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if name == skillMarker || (entry.IsDir() && dirs[name]) {
			return nil
		}
		sum, managed := rec.Files[name]
		if managed && entry.Type().IsRegular() {
			data, err := root.ReadFile(name)
			if err == nil && digest(data) == sum {
				count++
				return nil
			}
		}
		edited = true
		return fs.SkipAll
	})
	if err != nil {
		return "", err
	}
	if edited || count != len(rec.Files) {
		return "edited", nil
	}
	if len(rec.Files) == len(want) {
		for name, data := range want {
			if rec.Files[name] != digest(data) {
				return "outdated", nil
			}
		}
		return "current", nil
	}
	return "outdated", nil
}

// writeSkill writes only inside an unpublished staging directory.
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
