package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/localfs"
)

// npmWorkspaceView keeps the package manager's layout in a protected sibling of Work.
// Packages that resolve a dependency to a member need the same workspace
// links as the staged source. Otherwise link packages to the prepared cache.
func npmWorkspaceView(ctx context.Context, sweep contract.Sweeper, dirs contract.AttemptDirs, r *contract.EnvironmentRecipe, cache string) (_ string, err error) {
	members, copyModules := env.NPMWorkspaceLayout(r.Files)
	if !r.LockedNPM() {
		for name := range r.Files {
			if name != "package.json" && path.Base(name) == "package.json" {
				members = append(members, name)
			}
		}
		slices.Sort(members)
	}
	if r.LockedNPM() && (len(members) == 0 || len(r.Files[members[0]]) == 0) {
		return cache, nil // older submissions did not freeze workspace manifests
	}
	if !filepath.IsAbs(cache) {
		return "", errors.New("npm cache root is unavailable")
	}
	// Compare indirect links and workspace roots using the same spelling,
	// including when macOS places the cache beneath a symlinked temp folder.
	cache, err = filepath.EvalSymlinks(cache)
	if err != nil {
		return "", err
	}
	prepared, err := os.OpenRoot(cache)
	if err != nil {
		return "", err
	}
	defer prepared.Close()
	projectDir := filepath.Dir(filepath.FromSlash(r.LockFile))
	project := filepath.Join(dirs.Work, projectDir)
	work, err := os.OpenRoot(dirs.Work)
	if err != nil {
		return "", err
	}
	defer work.Close()
	staged, err := work.OpenRoot(projectDir)
	if err != nil {
		return "", err
	}
	defer staged.Close()
	if r.Backend == "yarn" {
		// Berry's command runner reads its install state from the project.
		if err := linkYarnInstallState(staged, prepared); err != nil {
			return "", err
		}
	}
	if len(members) == 0 {
		return cache, nil
	}
	view, err := os.MkdirTemp(dirs.Root, "npm-workspaces-")
	if err != nil {
		return "", err
	}
	defer func() {
		if err != nil {
			_ = localfs.RemoveTree(view)
		}
	}()
	layout := []string{"node_modules"}
	sources := make(map[string]string, len(members))
	names := make(map[string]bool, len(members))
	for _, manifest := range members {
		member := filepath.FromSlash(path.Dir(manifest))
		info, err := staged.Stat(filepath.FromSlash(manifest))
		if err != nil || !info.Mode().IsRegular() {
			return "", fmt.Errorf("%s workspace manifest %s is missing from staged source", r.Backend, manifest)
		}
		sources[filepath.Join(cache, member)] = filepath.Join(project, member)
		layout = append(layout, filepath.Join(member, "node_modules"))
		var pkg struct{ Name string }
		if json.Unmarshal(r.Files[manifest], &pkg) == nil && pkg.Name != "" {
			names[pkg.Name] = true
		}
	}
	if !r.LockedNPM() {
		copyModules, err = nestedNodeWorkspaceLinks(ctx, cache, layout, sources, names)
		if err != nil {
			return "", err
		}
	}
	for _, name := range layout {
		source, dest := filepath.Join(cache, name), filepath.Join(view, name)
		info, err := prepared.Lstat(name)
		if name != "node_modules" && errors.Is(err, fs.ErrNotExist) {
			continue // the manager did not need a separate layout here
		}
		if err != nil {
			return "", err
		}
		if !info.IsDir() {
			return "", errors.New("cached node_modules is not a directory")
		}
		if copyModules {
			if err := env.CopyNPMModules(ctx, sweep, source, dest); err != nil {
				return "", err
			}
			if err := rebaseNPMWorkspaceLinks(ctx, dest, source, sources, !r.LockedNPM() && name != "node_modules"); err != nil {
				return "", err
			}
		} else if err := linkNPMWorkspacePackages(ctx, prepared, name, dest, sources); err != nil {
			return "", err
		}
		if name != "node_modules" {
			if _, err := staged.Lstat(name); errors.Is(err, fs.ErrNotExist) {
				if r.LockedNPM() {
					if err := staged.Symlink(dest, name); err != nil {
						return "", err
					}
				} else {
					// The job owns this directory and can write Vite's cache
					// files. Package symlinks still reference protected copies.
					member := filepath.Join(project, name)
					if err := os.Rename(dest, member); err != nil {
						return "", err
					}
					if err := os.Symlink(member, dest); err != nil {
						return "", err
					}
				}
			} else if err != nil {
				return "", err
			}
		}
	}
	if r.LockedNPM() {
		for _, manifest := range members {
			if err := linkNPMWorkspaceBins(staged, view, filepath.FromSlash(path.Dir(manifest)), r.Files[manifest]); err != nil {
				return "", err
			}
		}
	}
	return view, nil
}

// Node resolves a linked package at its real location. A package that needs a
// workspace from within the cached layout must move with the workspace links.
func nestedNodeWorkspaceLinks(ctx context.Context, cache string, layout []string, sources map[string]string, names map[string]bool) (bool, error) {
	needsCopy := errors.New("package needs a staged workspace")
	for _, modules := range layout {
		root := filepath.Join(cache, modules)
		hoisted := filepath.Join(root, ".pnpm", "node_modules")
		err := filepath.WalkDir(root, func(name string, entry fs.DirEntry, err error) error {
			if name == root && errors.Is(err, fs.ErrNotExist) {
				return nil // a member may use its parent's modules
			}
			if err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			parent := filepath.Dir(name)
			if entry.Type()&fs.ModeSymlink != 0 {
				if parent == root || filepath.Dir(parent) == root &&
					(filepath.Base(parent) == ".bin" || strings.HasPrefix(filepath.Base(parent), "@")) {
					return nil // the linked view rebases these itself
				}
				if parent == hoisted || filepath.Dir(parent) == hoisted && strings.HasPrefix(filepath.Base(parent), "@") {
					// pnpm puts workspace aliases in its shared hoist
					// directory even when no registry package needs them.
					// Look in installed manifests for actual dependencies.
					return nil
				}
				target, err := os.Readlink(name)
				if err != nil {
					return err
				}
				if !filepath.IsAbs(target) {
					target = filepath.Join(parent, target)
				}
				if nodeWorkspaceTarget(target, sources) != "" {
					return needsCopy
				}
			}
			if len(names) > 0 && entry.Type().IsRegular() && entry.Name() == "package.json" &&
				(filepath.Base(filepath.Dir(parent)) == "node_modules" ||
					strings.HasPrefix(filepath.Base(filepath.Dir(parent)), "@") &&
						filepath.Base(filepath.Dir(filepath.Dir(parent))) == "node_modules") {
				// Hoisted layouts can resolve a peer or dependency at the
				// root without leaving a symlink inside the package.
				data, err := os.ReadFile(name)
				if err != nil {
					return err
				}
				var pkg struct{ Dependencies, PeerDependencies, OptionalDependencies map[string]string }
				if json.Unmarshal(data, &pkg) == nil {
					for _, deps := range []map[string]string{pkg.Dependencies, pkg.PeerDependencies, pkg.OptionalDependencies} {
						for dependency := range deps {
							if names[dependency] {
								return needsCopy
							}
						}
					}
				}
			}
			return nil
		})
		if err != nil {
			if errors.Is(err, needsCopy) {
				return true, nil
			}
			return false, err
		}
	}
	return false, nil
}

func nodeWorkspaceTarget(target string, members map[string]string) string {
	if staged := npmStagedTarget(target, members); staged != "" {
		return staged
	}
	if resolved, err := filepath.EvalSymlinks(target); err == nil {
		return npmStagedTarget(resolved, members)
	}
	return ""
}

// Berry can reconstruct the state from node_modules, but sharing the state
// produced by install also gives Yarn the exact workspace and peer resolution.
func linkYarnInstallState(staged, cache *os.Root) error {
	const name = ".yarn/install-state.gz"
	info, err := cache.Lstat(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil // Yarn Classic
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("cached Yarn install state is not a regular file")
	}
	if _, err := staged.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := staged.MkdirAll(".yarn", 0o755); err != nil {
		return err
	}
	return staged.Symlink(filepath.Join(cache.Name(), filepath.FromSlash(name)), name)
}

// Link packages as units, but keep scopes and .bin as directories in the view.
func linkNPMWorkspacePackages(ctx context.Context, cache *os.Root, modules, view string, members map[string]string) error {
	var linkDir func(string, bool) error
	linkDir = func(dir string, top bool) error {
		file, err := cache.Open(filepath.Join(modules, dir))
		if err != nil {
			return err
		}
		entries, err := file.ReadDir(-1)
		file.Close()
		if err != nil {
			return err
		}
		if err := os.MkdirAll(filepath.Join(view, dir), 0o755); err != nil {
			return err
		}
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			name := filepath.Join(dir, entry.Name())
			if top && entry.IsDir() && (entry.Name() == ".bin" || strings.HasPrefix(entry.Name(), "@")) {
				if err := linkDir(name, false); err != nil {
					return err
				}
				continue
			}
			source := filepath.Join(modules, name)
			target := filepath.Join(cache.Name(), source)
			if entry.Type()&fs.ModeSymlink != 0 {
				raw, err := cache.Readlink(source)
				if err != nil {
					return err
				}
				resolved := raw
				if !filepath.IsAbs(raw) {
					resolved = filepath.Join(filepath.Dir(target), raw)
				}
				if staged := nodeWorkspaceTarget(resolved, members); staged != "" {
					target = staged
				} else if dir == ".bin" {
					// Keep npm's executable links through the view when
					// their package also has an entry here.
					if rel, err := filepath.Rel(filepath.Join(cache.Name(), modules), resolved); err == nil && filepath.IsLocal(rel) {
						target = filepath.Join(view, rel)
					}
				}
			}
			if err := os.Symlink(target, filepath.Join(view, name)); err != nil {
				return err
			}
		}
		return nil
	}
	return linkDir(".", true)
}

func npmStagedTarget(target string, members map[string]string) string {
	for dir := filepath.Clean(target); dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
		if staged, ok := members[dir]; ok {
			rel, err := filepath.Rel(dir, target)
			if err == nil {
				return filepath.Join(staged, rel)
			}
		}
	}
	return ""
}

// npm ci only links bins it can find in the prepared source. Workspace
// executables arrive later with the attempt, so add the missing links here.
func linkNPMWorkspaceBins(staged *os.Root, view, member string, manifest []byte) error {
	var pkg struct {
		Name string
		Bin  json.RawMessage
	}
	if json.Unmarshal(manifest, &pkg) != nil || len(pkg.Bin) == 0 {
		return nil
	}
	var bins map[string]string
	var script string
	if json.Unmarshal(pkg.Bin, &script) == nil {
		bins = map[string]string{path.Base(pkg.Name): script}
	} else if json.Unmarshal(pkg.Bin, &bins) != nil {
		return nil
	}
	root, err := staged.OpenRoot(member)
	if err != nil {
		return err
	}
	defer root.Close()
	for name, script := range bins {
		script = filepath.Clean(filepath.FromSlash(script))
		if !fs.ValidPath(name) || name == "." || strings.ContainsAny(name, `/\:`) || !filepath.IsLocal(script) {
			continue
		}
		binsDir := filepath.Join(view, "node_modules", ".bin")
		if info, err := os.Lstat(binsDir); err == nil && !info.IsDir() {
			return errors.New("cached npm .bin is not a directory")
		}
		dest := filepath.Join(binsDir, name)
		if _, err := os.Lstat(dest); !errors.Is(err, fs.ErrNotExist) {
			if err != nil {
				return err
			}
			continue
		}
		info, err := root.Stat(script)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		if runtime.GOOS != "windows" && info.Mode().Perm()&0o111 != 0o111 {
			if err := root.Chmod(script, info.Mode().Perm()|0o111); err != nil {
				return err
			}
		}
		if err := os.MkdirAll(binsDir, 0o755); err != nil {
			return err
		}
		if err := os.Symlink(filepath.Join(staged.Name(), member, script), dest); err != nil {
			return err
		}
	}
	return nil
}

func rebaseNPMWorkspaceLinks(ctx context.Context, view, cache string, members map[string]string, relocate bool) error {
	return filepath.WalkDir(view, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type()&fs.ModeSymlink == 0 {
			return nil
		}
		target, err := os.Readlink(name)
		if err != nil {
			return err
		}
		relativeLink := !filepath.IsAbs(target)
		if relativeLink {
			relative, err := filepath.Rel(view, filepath.Dir(name))
			if err != nil {
				return err
			}
			target = filepath.Join(cache, relative, target)
		}
		if staged := nodeWorkspaceTarget(target, members); staged != "" {
			if err := os.Remove(name); err != nil {
				return err
			}
			return os.Symlink(staged, name)
		}
		if relocate && relativeLink {
			relative, err := filepath.Rel(cache, target)
			if err != nil {
				return err
			}
			if !filepath.IsLocal(relative) {
				if err := os.Remove(name); err != nil {
					return err
				}
				return os.Symlink(filepath.Join(view, relative), name)
			}
		}
		return nil
	})
}

func npmRecipe(l *contract.Launch) *contract.EnvironmentRecipe {
	r := l.Variant.Environment
	if l.Extension == nil && l.Variant.ProjectNode() {
		return r
	}
	return nil
}

// linkNPMModules adds a Node search location without copying packages or
// replacing anything the source author staged. Dirs.Work is the only tree
// the worker may change, including when a source has symlinked directories.
func linkNPMModules(work, workdir, lock, cache string, lent bool) error {
	if !filepath.IsAbs(cache) {
		return errors.New("npm cache root is unavailable")
	}
	modules := filepath.Join(cache, "node_modules")
	if lent {
		// The machine that prepared it has checked it, and the job finds it there.
	} else if info, err := os.Lstat(modules); err != nil {
		return err
	} else if !info.IsDir() {
		return errors.New("cached node_modules is not a directory")
	}
	root, err := os.OpenRoot(work)
	if err != nil {
		return err
	}
	defer root.Close()
	link := func(dir string) error {
		if err := root.MkdirAll(dir, 0o755); err != nil {
			if errors.Is(err, fs.ErrInvalid) || errors.Is(err, fs.ErrExist) {
				return &contract.CauseError{Cause: contract.Cause{
					Operation: "environment", Class: "job", Code: "job_environment_invalid",
					Reason: "the npm package directory must be a directory inside the staged source",
				}, Err: err}
			}
			return err
		}
		name := filepath.Join(dir, "node_modules")
		if _, err := root.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
			return err
		}
		return root.Symlink(modules, name)
	}
	if workdir == "" {
		workdir = "."
	}
	manifestDir := filepath.Dir(filepath.FromSlash(lock))
	if !filepath.IsLocal(manifestDir) || strings.ContainsAny(lock, `\:`) {
		// The lock's bytes can come from outside staged source. Put the
		// link at the legacy in-tree workdir, or at the work root.
		manifestDir = "."
		if filepath.IsLocal(workdir) {
			manifestDir = filepath.Clean(workdir)
		}
	}
	if err := link(manifestDir); err != nil {
		return fmt.Errorf("link npm packages: %w", err)
	}
	// Preserve direct ./node_modules access from the staged workdir.
	if filepath.IsLocal(workdir) && filepath.Clean(workdir) != manifestDir {
		if err := link(workdir); err != nil {
			return fmt.Errorf("link npm packages in the working directory: %w", err)
		}
	}
	return nil
}
