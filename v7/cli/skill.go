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
~/.claude/skills for Claude and ~/.agents/skills for Codex and other agents.`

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
	var targets []skillTarget
	for _, dir := range f.Args() {
		targets = append(targets, skillTarget{dir: dir})
	}
	if len(targets) == 0 {
		targets = skillTargets()
	}
	if len(targets) == 0 {
		return errors.New("no agent home found (~/.claude, ~/.agents, ~/.codex); pass the skill folder, e.g. myce skill install ~/.claude/skills/mycelium")
	}
	want := bundled()
	report := map[string]string{}
	var installErr error
	for _, target := range targets {
		dir := target.dir
		if args[0] == "install" {
			err := installSkill(ctx, s.out, dir, want, replace, dry, os.Rename)
			if err == nil {
				for _, legacy := range target.retire {
					err = errors.Join(err, retireSkill(ctx, s.out, legacy, dir, dry))
				}
			}
			installErr = errors.Join(installErr, err)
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

type skillTarget struct {
	dir    string
	retire []string
}

func skillTargets() []skillTarget {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil
	}
	skillDir := func(agentHome string) string {
		return filepath.Join(agentHome, "skills", "mycelium")
	}
	var targets []skillTarget
	claude := filepath.Join(home, ".claude")
	if skillHomeExists(claude) {
		targets = append(targets, skillTarget{dir: skillDir(claude)})
	}
	codex := filepath.Join(home, ".codex")
	legacy := []string{skillDir(codex)}
	codexExists := skillHomeExists(codex)
	if custom := os.Getenv("CODEX_HOME"); custom != "" {
		if custom, err := filepath.Abs(custom); err == nil && custom != codex && skillHomeExists(custom) {
			legacy = append(legacy, skillDir(custom))
			codexExists = true
		}
	}
	shared := filepath.Join(home, ".agents")
	if skillHomeExists(shared) || codexExists {
		targets = append(targets, skillTarget{dir: skillDir(shared), retire: legacy})
	}
	return targets
}

func skillHomeExists(dir string) bool {
	info, err := os.Stat(dir)
	return err == nil && info.IsDir()
}

func retireSkill(ctx context.Context, out io.Writer, dir, preferred string, dry bool) error {
	parent, err := os.Stat(filepath.Dir(dir))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	preferredParent, err := os.Stat(filepath.Dir(preferred))
	if err != nil && (!dry || !errors.Is(err, fs.ErrNotExist)) {
		return err
	}
	if preferredParent != nil && os.SameFile(parent, preferredParent) {
		return nil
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
		if err := migrateSkillBackups(out, dir, backups, os.Rename); err != nil {
			return err
		}
	}
	state, extra, err := inspectSkill(dir, nil)
	if err != nil || state == "missing" {
		return err
	}
	if state == "edited" || state == "unmanaged" {
		fmt.Fprintf(out, "%s: kept legacy Codex skill because it is %s\n", dir, state)
		return nil
	}
	if extra {
		fmt.Fprintf(out, "%s: kept legacy Codex skill because it contains extra files\n", dir)
		return nil
	}
	if dry {
		fmt.Fprintf(out, "%s: move legacy Codex skill to a backup\n", dir)
		return nil
	}
	backup := filepath.Join(backups, "retired-"+time.Now().UTC().Format("20060102T150405.000000000Z"))
	if err := os.Rename(dir, backup); err != nil {
		return fmt.Errorf("move legacy Codex skill %s to backup: %w", dir, err)
	}
	fmt.Fprintf(out, "%s: moved legacy Codex skill to %s\n", dir, backup)
	return nil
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

// Stage outside the agent's skill search tree. The active folder is either
// complete or absent, so a rerun can always install a missing copy.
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
		if err := migrateSkillBackups(out, dir, backups, rename); err != nil {
			return err
		}
	}
	state, extra, err := inspectSkill(dir, want)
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
		var backup string
		if state != "missing" {
			prefix := "auto-"
			if replace {
				prefix = "replaced-"
			} else if extra {
				prefix = "saved-"
			}
			backup = filepath.Join(backups, prefix+time.Now().UTC().Format("20060102T150405.000000000Z"))
			if err := rename(dir, backup); err != nil {
				return fmt.Errorf("move existing skill %s to backup: %w", dir, err)
			}
		}
		if err := rename(stage, dir); err != nil {
			publishErr := fmt.Errorf("publish staged skill %s: %w", dir, err)
			if backup != "" {
				if err := rename(backup, dir); err != nil {
					return errors.Join(publishErr, fmt.Errorf("restore previous skill from %s: %w", backup, err))
				}
			}
			return publishErr
		}
		if backup != "" {
			if extra && !replace {
				fmt.Fprintf(out, "%s: saved previous copy with extra files in %s\n", dir, backup)
			} else {
				fmt.Fprintf(out, "%s: saved previous copy in %s\n", dir, backup)
			}
		}
	}
	return trimSkillBackups(backups)
}

// Key the shared lock and backups by the physical skill parent so two paths
// through a symlink still refer to the same install.
func skillBackupDir(dir string) (string, error) {
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return "", err
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	backup := filepath.Join(home, ".local", "share", "mycelium")
	if err := os.MkdirAll(backup, 0o700); err != nil {
		return "", err
	}
	skillDevice, err := localfs.Device(parent)
	if err != nil {
		return "", err
	}
	backupDevice, err := localfs.Device(backup)
	if err != nil {
		return "", err
	}
	if skillDevice != backupDevice {
		backup = filepath.Dir(parent)
		device, err := localfs.Device(backup)
		if err != nil {
			return "", err
		}
		if device != skillDevice {
			return "", fmt.Errorf("%s: need a backup location on the same filesystem outside the skills folder", parent)
		}
	}
	agent := filepath.Base(filepath.Dir(parent))
	name := filepath.Base(dir)
	key := digest([]byte(filepath.Join(parent, name)))[:16]
	for _, part := range []string{"skill-backups", agent, name + "-" + key} {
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

// Earlier installers made verbatim sibling backups. Migrate only names with
// the old timestamp format and a valid install record. Edits inside the
// backup are expected, so move the whole folder and keep it permanently.
func migrateSkillBackups(out io.Writer, dir, backups string, rename func(string, string) error) error {
	parent := filepath.Dir(dir)
	entries, err := os.ReadDir(parent)
	if err != nil {
		return err
	}
	prefix := filepath.Base(dir) + ".replaced-"
	const layout = "20060102T150405Z"
	for _, entry := range entries {
		stamp, candidate := strings.CutPrefix(entry.Name(), prefix)
		if !candidate || !entry.IsDir() {
			continue
		}
		when, err := time.Parse(layout, stamp)
		if err != nil || when.Format(layout) != stamp {
			continue
		}
		from := filepath.Join(parent, entry.Name())
		root, err := os.OpenRoot(from)
		if err != nil {
			continue
		}
		rec, err := readSkillRecord(root)
		root.Close()
		if err != nil || !validSkillRecord(rec) {
			continue
		}
		to := filepath.Join(backups, "replaced-legacy-"+stamp)
		if _, err := os.Lstat(to); !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("move legacy skill backup %s: destination %s is not available", from, to)
		}
		if err := rename(from, to); err != nil {
			return fmt.Errorf("move legacy skill backup %s outside the skill search path: %w", from, err)
		}
		fmt.Fprintf(out, "%s: moved previous skill backup to %s\n", from, to)
	}
	return nil
}

func validSkillRecord(rec skillRecord) bool {
	if rec.Version == "" || rec.Files["SKILL.md"] == "" {
		return false
	}
	for name, sum := range rec.Files {
		_, err := hex.DecodeString(sum)
		if !fs.ValidPath(name) || name == "." || name == skillMarker || len(sum) != sha256.Size*2 || err != nil {
			return false
		}
	}
	return true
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
		state, extra, err := inspectSkill(filepath.Join(dir, name), nil)
		if err != nil {
			return err
		}
		if state == "edited" || state == "unmanaged" || extra {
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

func skillState(dir string, want map[string][]byte) (string, error) {
	state, _, err := inspectSkill(dir, want)
	return state, err
}

// A folder is eligible for automatic replacement if the files in its marker
// are intact. A second result flags extra files that need a permanent backup.
func inspectSkill(dir string, want map[string][]byte) (string, bool, error) {
	dir = filepath.Clean(dir)
	info, err := os.Lstat(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return "missing", false, nil
	}
	if err != nil {
		return "", false, err
	}
	if !info.IsDir() {
		return "unmanaged", false, nil
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return "", false, err
	}
	defer root.Close()
	rec, err := readSkillRecord(root)
	if err != nil || !validSkillRecord(rec) {
		return "unmanaged", false, nil
	}
	dirs := map[string]bool{".": true}
	for name := range rec.Files {
		for parent := path.Dir(name); !dirs[parent]; parent = path.Dir(parent) {
			dirs[parent] = true
		}
	}
	count := 0
	edited, extra := false, false
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if name == skillMarker || (entry.IsDir() && dirs[name]) {
			return nil
		}
		sum, managed := rec.Files[name]
		if managed {
			if entry.Type().IsRegular() {
				data, err := root.ReadFile(name)
				if err == nil && digest(data) == sum {
					count++
					return nil
				}
			}
			edited = true
			return fs.SkipAll
		}
		if entry.IsDir() && entry.Name() == "__pycache__" {
			return fs.SkipDir
		}
		if entry.Name() == ".DS_Store" && entry.Type().IsRegular() {
			return nil
		}
		extra = true
		if entry.IsDir() {
			return fs.SkipDir
		}
		return nil
	})
	if err != nil {
		return "", false, err
	}
	if edited || count != len(rec.Files) {
		return "edited", extra, nil
	}
	if len(rec.Files) == len(want) {
		for name, data := range want {
			if rec.Files[name] != digest(data) {
				return "outdated", extra, nil
			}
		}
		return "current", extra, nil
	}
	return "outdated", extra, nil
}

func readSkillRecord(root *os.Root) (skillRecord, error) {
	var rec skillRecord
	marker, err := root.Lstat(skillMarker)
	if err != nil {
		return rec, err
	}
	if !marker.Mode().IsRegular() {
		return rec, fs.ErrInvalid
	}
	data, err := root.ReadFile(skillMarker)
	if err != nil {
		return rec, err
	}
	if err := json.Unmarshal(data, &rec); err != nil {
		return rec, err
	}
	if rec.Files == nil {
		return rec, fs.ErrInvalid
	}
	return rec, nil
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
