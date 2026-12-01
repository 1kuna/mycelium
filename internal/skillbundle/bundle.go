package skillbundle

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"golang.org/x/mod/semver"
	"mycelium/skills"
)

// The consumer skill ships inside the binary, so the guide an agent loads is
// the one for the release it actually runs. A marker records what myce wrote;
// unmarked and locally edited copies are kept unless explicitly replaced.
const MarkerName = ".myce-skill.json"

var errCorruptSkillMarker = errors.New("corrupt skill marker")

type skillMarkerFile struct {
	Version string `json:"version"`
	SHA256  string `json:"sha256"`
}

type skillState string

const (
	skillMissing   skillState = "missing"
	skillCurrent   skillState = "current"
	skillStale     skillState = "stale"     // written by myce for another release or content
	skillCorrupt   skillState = "corrupt"   // present marker with invalid metadata
	skillModified  skillState = "modified"  // written by myce, then edited
	skillSymlink   skillState = "symlink"   // e.g. a link into a source checkout
	skillUnmanaged skillState = "unmanaged" // a copy myce did not write
)

type Inspection struct {
	Dir       string     `json:"dir"`
	State     skillState `json:"state"`
	Installed string     `json:"installed_version,omitempty"`
	Binary    string     `json:"binary_version"`
	Target    string     `json:"symlink_target,omitempty"`
}

// embeddedSkill returns the skill's files keyed by slash path relative to the
// skill directory, and their digest.
func embeddedSkill() (map[string][]byte, string, error) {
	files := map[string][]byte{}
	err := fs.WalkDir(skills.Mycelium, "mycelium", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := skills.Mycelium.ReadFile(p)
		if err != nil {
			return err
		}
		files[strings.TrimPrefix(p, "mycelium/")] = data
		return nil
	})
	return files, skillDigest(files), err
}

func skillDigest(files map[string][]byte) string {
	h := sha256.New()
	for _, name := range slices.Sorted(maps.Keys(files)) {
		fmt.Fprintf(h, "%s\x00%d\x00", name, len(files[name]))
		h.Write(files[name])
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ReadCopy reads an installed guide without its release marker.
func ReadCopy(dir string) (map[string][]byte, error) {
	files := map[string][]byte{}
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		if rel == MarkerName {
			return nil
		}
		data, err := os.ReadFile(p)
		files[filepath.ToSlash(rel)] = data
		return err
	})
	return files, err
}

func readSkillMarker(dir string) (skillMarkerFile, error) {
	var m skillMarkerFile
	path := filepath.Join(dir, MarkerName)
	info, err := os.Lstat(path)
	if err != nil {
		return m, err
	}
	if !info.Mode().IsRegular() {
		return m, fmt.Errorf("not a regular skill marker: %s", path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return m, err
	}
	if err := json.Unmarshal(data, &m); err != nil {
		return m, errCorruptSkillMarker
	}
	digest, err := hex.DecodeString(m.SHA256)
	if (m.Version != "development" && !semver.IsValid(m.Version)) || err != nil || len(digest) != sha256.Size {
		return m, errCorruptSkillMarker
	}
	return m, nil
}

func inspectSkill(dir, version, embeddedDigest string) (Inspection, error) {
	r := Inspection{Dir: dir, Binary: version}
	info, err := os.Lstat(dir)
	if errors.Is(err, os.ErrNotExist) {
		r.State = skillMissing
		return r, nil
	}
	if err != nil {
		return r, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		r.State = skillSymlink
		r.Target, _ = os.Readlink(dir)
		return r, nil
	}
	m, err := readSkillMarker(dir)
	r.Installed = m.Version
	if errors.Is(err, errCorruptSkillMarker) {
		r.State = skillCorrupt
		return r, nil
	}
	if !info.IsDir() || err != nil {
		r.State = skillUnmanaged
		return r, nil
	}
	files, err := ReadCopy(dir)
	if err != nil {
		return r, err
	}
	switch {
	case skillDigest(files) != m.SHA256:
		r.State = skillModified
	case m.Version == version && m.SHA256 == embeddedDigest:
		r.State = skillCurrent
	default:
		r.State = skillStale
	}
	return r, nil
}

// Dirs lists the mycelium skill folder of each agent harness whose
// home exists: Claude Code (~/.claude), the shared agents folder (~/.agents)
// and Codex ($CODEX_HOME, default ~/.codex).
func Dirs(home, codexHome string) []string {
	if codexHome == "" {
		codexHome = filepath.Join(home, ".codex")
	}
	var dirs []string
	for _, root := range []string{filepath.Join(home, ".claude"), filepath.Join(home, ".agents"), codexHome} {
		if info, err := os.Stat(root); err == nil && info.IsDir() {
			dir := filepath.Join(root, "skills", "mycelium")
			if !slices.Contains(dirs, dir) {
				dirs = append(dirs, dir)
			}
		}
	}
	return dirs
}

type Installer struct {
	Version    string
	BackupRoot string // where --replace moves copies myce did not write
	Out        io.Writer
}

// lockSkill serializes inspection and replacement across processes. The
// parent survives the renames that replace a skill, and aliases of the same
// directory share the lock.
func lockSkill(dir string) (*os.File, error) {
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0o755); err != nil {
		return nil, err
	}
	f, err := os.Open(parent)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// writeSkill stages and replaces dir with the embedded skill under lockSkill.
func (s Installer) writeSkill(dir string, files map[string][]byte, digest string) error {
	parent := filepath.Dir(dir)
	tmp, err := os.MkdirTemp(parent, ".mycelium-skill-new-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	for name, data := range files {
		p := filepath.Join(tmp, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(p, data, 0o644); err != nil {
			return err
		}
	}
	marker, _ := json.Marshal(skillMarkerFile{Version: s.Version, SHA256: digest})
	if err := os.WriteFile(filepath.Join(tmp, MarkerName), append(marker, '\n'), 0o644); err != nil {
		return err
	}
	if err := os.Chmod(tmp, 0o755); err != nil {
		return err
	}
	var old string
	if _, err := os.Lstat(dir); err == nil {
		holder, err := os.MkdirTemp(parent, ".mycelium-skill-old-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(holder)
		old = filepath.Join(holder, "mycelium")
		if err := os.Rename(dir, old); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := os.Rename(tmp, dir); err != nil {
		if r, ierr := inspectSkill(dir, s.Version, digest); ierr == nil && r.State == skillCurrent {
			return nil
		}
		if old != "" {
			_ = os.Rename(old, dir)
		}
		return err
	}
	return nil
}

// backup moves a copy myce did not write out of the skills folder, so the
// harness cannot load two skills named mycelium.
func (s Installer) backup(dir string) (string, error) {
	if err := os.MkdirAll(s.BackupRoot, 0o755); err != nil {
		return "", err
	}
	holder, err := os.MkdirTemp(s.BackupRoot, "mycelium-")
	if err != nil {
		return "", err
	}
	dest := filepath.Join(holder, filepath.Base(dir))
	if err := os.Rename(dir, dest); err != nil {
		os.Remove(holder)
		return "", fmt.Errorf("move %s aside: %w; remove it yourself and rerun", dir, err)
	}
	return dest, nil
}

// Install writes the skill into each dir. Without replace, a symlink, an edited
// copy or a copy myce did not write is kept and reported; with replace, a
// symlink is removed (never its target) and a directory is moved to BackupRoot.
func (s Installer) Install(dirs []string, replace, dry bool) error {
	files, digest, err := embeddedSkill()
	if err != nil {
		return err
	}
	var failed []string
	for _, dir := range dirs {
		if err := s.installDir(dir, files, digest, replace, dry); err != nil {
			failed = append(failed, fmt.Sprintf("%s: %v", dir, err))
		}
	}
	if len(failed) > 0 {
		return errors.New("skill install failed: " + strings.Join(failed, "; "))
	}
	return nil
}

func (s Installer) installDir(dir string, files map[string][]byte, digest string, replace, dry bool) error {
	if !dry {
		lock, err := lockSkill(dir)
		if err != nil {
			return err
		}
		defer lock.Close()
	}
	r, err := inspectSkill(dir, s.Version, digest)
	if err != nil {
		return err
	}
	kept := r.State == skillSymlink || r.State == skillModified || r.State == skillUnmanaged
	versionOrder := semver.Compare(s.Version, r.Installed)
	switch {
	case r.State == skillCurrent:
		fmt.Fprintf(s.Out, "%s: current (%s)\n", dir, s.Version)
		return nil
	case !replace && (kept || versionOrder < 0 || (r.State == skillStale && versionOrder == 0 && semver.IsValid(r.Installed))):
		fmt.Fprintf(s.Out, "%s: kept %s; rerun with --replace to install this release's copy\n", dir, r.Description())
		return nil
	case dry:
		fmt.Fprintf(s.Out, "%s: would install %s (now %s)\n", dir, s.Version, r.Description())
		return nil
	case r.State == skillSymlink:
		if err := os.Remove(dir); err != nil {
			return err
		}
		fmt.Fprintf(s.Out, "%s: removed symlink to %s\n", dir, r.Target)
	case kept:
		moved, err := s.backup(dir)
		if err != nil {
			return err
		}
		fmt.Fprintf(s.Out, "%s: moved previous %s copy to %s\n", dir, r.State, moved)
	}
	if err := s.writeSkill(dir, files, digest); err != nil {
		return err
	}
	fmt.Fprintf(s.Out, "%s: installed %s\n", dir, s.Version)
	return nil
}

// Refresh installs missing copies, repairs corrupt markers and advances
// unedited managed copies. It never fails the command it precedes.
func (s Installer) Refresh(dirs []string) {
	if !semver.IsValid(s.Version) {
		return // development builds never overwrite a release's guide
	}
	var files map[string][]byte
	var digest string
	for _, dir := range dirs {
		m, err := readSkillMarker(dir)
		if err == nil && semver.Compare(s.Version, m.Version) <= 0 {
			continue
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) && !errors.Is(err, errCorruptSkillMarker) {
			continue
		}
		if files == nil {
			if files, digest, err = embeddedSkill(); err != nil {
				return
			}
		}
		if err := s.refreshDir(dir, files, digest); err != nil {
			fmt.Fprintf(s.Out, "myce: could not refresh agent skill %s: %v\n", dir, err)
		}
	}
}

func (s Installer) refreshDir(dir string, files map[string][]byte, digest string) error {
	lock, err := lockSkill(dir)
	if err != nil {
		return err
	}
	defer lock.Close()
	r, err := inspectSkill(dir, s.Version, digest)
	if err != nil {
		return err
	}
	switch r.State {
	case skillStale:
		if semver.Compare(s.Version, r.Installed) <= 0 {
			return nil
		}
	case skillMissing, skillCorrupt:
	default:
		return nil
	}
	if err := s.writeSkill(dir, files, digest); err != nil {
		return err
	}
	if r.State == skillStale {
		fmt.Fprintf(s.Out, "myce: refreshed agent skill %s from %s to %s\n", dir, r.Installed, s.Version)
	} else {
		fmt.Fprintf(s.Out, "myce: installed agent skill %s (%s)\n", dir, s.Version)
	}
	return nil
}

func (r Inspection) Description() string {
	switch r.State {
	case skillSymlink:
		return "symlink to " + r.Target
	case skillStale, skillModified:
		return fmt.Sprintf("%s %s copy", r.State, r.Installed)
	}
	return string(r.State)
}

func skillBackupRoot() string {
	base, err := os.UserCacheDir()
	if err != nil {
		base = os.TempDir()
	}
	return filepath.Join(base, "mycelium", "skill-backups")
}

func New(version string, out io.Writer) Installer {
	return Installer{Version: version, BackupRoot: skillBackupRoot(), Out: out}
}

func LocalDirs() []string {
	home, err := os.UserHomeDir()
	if err != nil {
		return nil
	}
	return Dirs(home, os.Getenv("CODEX_HOME"))
}

// Status inspects each requested copy against the embedded guide.
func (s Installer) Status(dirs []string) ([]Inspection, error) {
	_, digest, err := embeddedSkill()
	if err != nil {
		return nil, err
	}
	all := make([]Inspection, 0, len(dirs))
	for _, dir := range dirs {
		r, err := inspectSkill(dir, s.Version, digest)
		if err != nil {
			return nil, err
		}
		all = append(all, r)
	}
	return all, nil
}
