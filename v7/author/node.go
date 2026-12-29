package author

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/bmatcuk/doublestar/v4"
	"gopkg.in/yaml.v3"

	"mycelium/v7/env"
)

func lockFileLimit(name string) int64 {
	if yarnReleaseFile(name) {
		return 8 << 20
	}
	return maxDocument
}

func yarnReleaseFile(name string) bool {
	return strings.HasPrefix(name, ".yarn/releases/") || strings.Contains(name, "/.yarn/releases/")
}

// These patterns apply only to the named Node settings files. The general
// settings and command scanners keep their broader credential patterns.
var pnpmWorkspaceSecret = regexp.MustCompile(`(?im)(?:^|[ \t"'\[{,]|/:)(?:_authToken|_auth|_password|auth|auth_?token|npm_token|access_token|refresh_token|token|passw(?:or)?d|secret|api[-_]?key|(?:client-)?key-data|private_?key)["']?[ \t]*[=:][ \t]*["']?([^\s"',}]+)|\bpassword[ \t]+([^\s=:]+)|://[^/\s:@]*:([^/\s@]+)@`)
var emptyYarnAuth = regexp.MustCompile(`(?im)^([ \t]*npmAuthToken[ \t]*:[ \t]*)(?:"\$\{(\w+):?-\}"|'\$\{(\w+):?-\}'|\$\{(\w+):?-\})([ \t]*(?:#[^\r\n]*)?\r?)$`)
var yarnAuthIdent = regexp.MustCompile(`(?im)(?:^|[ \t"'\[{,])npmAuthIdent["']?[ \t]*:[ \t]*["']?([^\s"',}]+)`)
var classicYarnSecret = regexp.MustCompile(`(?im)^[ \t]*["']?(?://[^\s"']+/:)?(?:_authToken|_auth|_password|npmAuthIdent)["']?[ \t]+["']?([^\s"',}]+)`)

func explicitSettingSecret(data []byte, setting *regexp.Regexp) bool {
	for _, match := range setting.FindAllSubmatch(data, -1) {
		if !notSecret.Match(match[1]) {
			return true
		}
	}
	return false
}

var frozenGitSSHUser = regexp.MustCompile(`(?i)\b((?:git\+)?ssh://)git@`)

// Bundled Yarn code also contains expressions that construct URL authorities
// and the dotenv library's fixed placeholder in a format-error message.
var yarnURLExpression = regexp.MustCompile(`://"\+\w+\+"@"\+|://\$\{\w+\?\w+\+"@":""\}|://\$\{\w+\?\x60\$\{\w+\}@\x60:""\}`)

func frozenEnvironmentCredential(backend, file string, data []byte) bool {
	if (backend == "pnpm" || backend == "yarn") && file != "pixi.lock" && file != "pixi.toml" {
		data = frozenGitSSHUser.ReplaceAll(data, []byte("$1"))
		if backend == "yarn" && yarnReleaseFile(file) {
			data = yarnURLExpression.ReplaceAll(data, nil)
			data = bytes.ReplaceAll(data, []byte("Must be in valid uri format like dotenv://:key_1234@dotenv.org/vault/.env.vault?environment=development"), nil)
		}
	}
	return credentialArg.Match(data)
}

var nodeLocks = []string{"package-lock.json", "pnpm-lock.yaml", "yarn.lock"}

// Search from the command's directory so a lock in a nested project wins
// over an outer workspace. At a shared root, a named manager owns its lock.
func commandNodeLock(root, dir, tool string, has func(string) bool) (string, error) {
	switch tool {
	case "npx":
		tool = "npm"
	case "pnpx":
		tool = "pnpm"
	case "yarnpkg":
		tool = "yarn"
	}
	for dir = path.Clean(dir); ; dir = path.Dir(dir) {
		var locks []string
		for _, name := range nodeLocks {
			lock := path.Join(dir, name)
			if manager := nodeCommandManager(tool); has(lock) && (manager == "" || env.NodeBackend(lock) == manager) {
				locks = append(locks, lock)
			}
		}
		if len(locks) == 1 {
			return locks[0], nil
		}
		if len(locks) > 1 {
			for _, lock := range locks {
				if env.NodeBackend(lock) == tool {
					return lock, nil
				}
			}
			var manifest struct{ PackageManager string }
			data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(path.Join(dir, "package.json"))))
			if err == nil && json.Unmarshal(data, &manifest) == nil {
				manager, _, _ := strings.Cut(manifest.PackageManager, "@")
				for _, lock := range locks {
					if env.NodeBackend(lock) == manager {
						return lock, nil
					}
				}
			}
			for _, lock := range locks {
				if env.NodeBackend(lock) == "npm" {
					return lock, nil
				}
			}
			return locks[0], fmt.Errorf("found %s; choose one with --lock before --", strings.Join(locks, ", "))
		}
		if dir == "." {
			return "", nil
		}
	}
}

// Commands that install their own dependencies need a writable worktree.
func installsNodePackages(command []string) bool {
	switch command[0] {
	case "pnpm":
		return len(command) > 1 && slices.Contains([]string{"install", "i", "add", "remove", "update", "up"}, command[1])
	case "yarn", "yarnpkg":
		return len(command) == 1 || slices.Contains([]string{"install", "add", "remove", "up", "upgrade"}, command[1])
	}
	return false
}

func nodeCommandManager(tool string) string {
	switch path.Base(tool) {
	case "pnpm", "pnpx":
		return "pnpm"
	case "yarn", "yarnpkg":
		return "yarn"
	default:
		return ""
	}
}

// Freeze manager settings and workspace manifests from the same Git source
// as the command.
func attachNodeWorkspace(ctx context.Context, e *environment, root, tree string) error {
	if err := attachLockFiles(e, root); err != nil {
		return err
	}
	dir := path.Dir(e.LockFile)
	out, err := git(ctx, root, "--literal-pathspecs", "ls-tree", "-r", "-z", "--name-only", tree, "--", dir).Output()
	if err != nil {
		return err
	}
	project, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer project.Close()

	files := strings.Split(string(out), "\x00")
	members, err := nodeMembers(e, dir, files)
	if err != nil {
		return err
	}
	inTree := make(map[string]bool, len(files))
	for _, file := range files {
		inTree[file] = true
	}
	for _, name := range slices.Sorted(maps.Keys(members)) {
		if !inTree[path.Join(dir, name)] {
			return fmt.Errorf("workspace manifest %s is missing from the checkout", path.Join(dir, name))
		}
	}
	for _, file := range files {
		name := file
		if dir != "." {
			var inside bool
			name, inside = strings.CutPrefix(file, dir+"/")
			if !inside {
				continue
			}
		}
		if name == "package.json" || slices.Contains(strings.Split(name, "/"), "node_modules") {
			continue
		}
		switch {
		case name == "pnpm-workspace.yaml" && e.Backend == "pnpm",
			(name == ".npmrc" || name == ".pnpmfile.cjs") && e.Backend == "pnpm",
			(name == ".yarnrc" || name == ".yarnrc.yml") && e.Backend == "yarn",
			e.Backend == "yarn" && (strings.HasPrefix(name, ".yarn/patches/") ||
				strings.HasPrefix(name, ".yarn/plugins/") || strings.HasPrefix(name, ".yarn/releases/")),
			e.Backend == "pnpm" && strings.HasPrefix(name, "patches/"),
			members[name]:
			data, err := readLockFile(project, filepath.FromSlash(file))
			if err != nil {
				return fmt.Errorf("freeze %s: %w", file, err)
			}
			if settingsFile.MatchString(name) && secretSetting(data, name) {
				return fmt.Errorf("%s holds a password or token; keep credentials outside the staged source", file)
			}
			e.Files[name] = data
		}
	}
	for _, name := range append(slices.Sorted(maps.Keys(members)), "package.json") {
		if hasLocalNodeDependency(e.Files[name]) {
			return fmt.Errorf("%s uses a file: dependency; use --lock none with the package manager's own install command", path.Join(dir, name))
		}
	}
	if nodeLocalLock.Match(e.Files[path.Base(e.LockFile)]) {
		return fmt.Errorf("%s records a file: dependency; use --lock none with the package manager's own install command", e.LockFile)
	}
	return nil
}

// File resolutions can also be introduced by an override or by another
// dependency. Those packages are not part of the frozen manifest tree.
var nodeLocalLock = regexp.MustCompile(`(?m)(?:@|[ \t'"]|^|/)file:[^\s'"]`)

// pnpm and Berry record workspace locations in their lock. Classic's lock
// omits those locations, so use its workspace manifest patterns with Git's files.
func nodeMembers(e *environment, dir string, files []string) (map[string]bool, error) {
	members := map[string]bool{}
	add := func(member string) {
		if member != "." && fs.ValidPath(member) && !strings.ContainsAny(member, `\:`) &&
			!slices.Contains(strings.Split(member, "/"), "node_modules") {
			members[path.Join(member, "package.json")] = true
		}
	}
	switch {
	case e.Backend == "pnpm":
		var lock struct {
			Importers map[string]yaml.Node
		}
		if yaml.Unmarshal(e.Files["pnpm-lock.yaml"], &lock) != nil {
			return nil, fmt.Errorf("pnpm-lock.yaml must be valid YAML")
		}
		for member := range lock.Importers {
			add(member)
		}
	case !env.YarnClassic(e.Files["yarn.lock"]):
		var lock map[string]struct{ Resolution string }
		if yaml.Unmarshal(e.Files["yarn.lock"], &lock) != nil {
			return nil, fmt.Errorf("yarn.lock must be valid YAML")
		}
		for _, entry := range lock {
			if _, member, ok := strings.Cut(entry.Resolution, "@workspace:"); ok {
				add(member)
			}
		}
	default:
		var manifest struct{ Workspaces json.RawMessage }
		_ = json.Unmarshal(e.Files["package.json"], &manifest)
		if len(manifest.Workspaces) == 0 {
			break
		}
		var patterns []string
		if json.Unmarshal(manifest.Workspaces, &patterns) != nil {
			var workspace struct{ Packages []string }
			if err := json.Unmarshal(manifest.Workspaces, &workspace); err != nil {
				return nil, fmt.Errorf("package.json workspaces must list package patterns")
			}
			patterns = workspace.Packages
		}
		prefix := ""
		if dir != "." {
			prefix = dir + "/"
		}
		for _, file := range files {
			name, inside := strings.CutPrefix(file, prefix)
			if !inside || path.Base(name) != "package.json" {
				continue
			}
			member := path.Dir(name)
			match := false
			for _, pattern := range patterns {
				pattern, exclude := strings.CutPrefix(pattern, "!")
				pattern = strings.TrimSuffix(strings.TrimPrefix(pattern, "./"), "/")
				matches, err := doublestar.Match(pattern, member)
				if err != nil {
					return nil, fmt.Errorf("invalid Yarn workspace pattern %q", pattern)
				}
				if matches {
					match = !exclude
				}
			}
			if match {
				add(member)
			}
		}
	}
	return members, nil
}

func hasLocalNodeDependency(data []byte) bool {
	var manifest struct {
		Dependencies, DevDependencies, OptionalDependencies, PeerDependencies, Resolutions map[string]string
	}
	_ = json.Unmarshal(data, &manifest)
	for _, deps := range []map[string]string{manifest.Dependencies, manifest.DevDependencies, manifest.OptionalDependencies, manifest.PeerDependencies, manifest.Resolutions} {
		for _, spec := range deps {
			if strings.HasPrefix(spec, "file:") {
				return true
			}
		}
	}
	return false
}
