package author

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"mycelium/v7/env"
)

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
			if has(path.Join(dir, name)) {
				locks = append(locks, path.Join(dir, name))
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
			return "", fmt.Errorf("found %s; choose one with --lock before --", strings.Join(locks, ", "))
		}
		if dir == "." {
			return "", nil
		}
	}
}

// Freeze manager settings and candidate manifests from the same Git source
// as the command. The installer expands its workspace patterns, with the
// same rules as it uses in the author's checkout.
func attachNodeWorkspace(ctx context.Context, e *environment, root, tree string) error {
	if err := attachLock(e, root); err != nil {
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

	var manifest struct{ Workspaces json.RawMessage }
	_ = json.Unmarshal(e.Files["package.json"], &manifest)
	files := strings.Split(string(out), "\x00")
	workspace := len(manifest.Workspaces) > 0 || slices.Contains(files, path.Join(dir, "pnpm-workspace.yaml"))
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
			workspace && path.Base(name) == "package.json":
			data, err := readLockFile(project, filepath.FromSlash(file))
			if err != nil {
				return fmt.Errorf("freeze %s: %w", file, err)
			}
			if settingsFile.MatchString(name) && secretSetting(data) {
				return fmt.Errorf("%s holds a password or token; keep credentials outside the staged source", file)
			}
			e.Files[name] = data
		}
	}
	return nil
}
