package worker

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/localfs"
)

// npmWorkspaceView keeps npm's module layout in a protected sibling of Work.
// Only links to workspace source change. Cached packages still resolve their
// peers and nested dependencies through npm's ordinary directory lookup.
func npmWorkspaceView(ctx context.Context, sweep contract.Sweeper, dirs contract.AttemptDirs, r *contract.EnvironmentRecipe, cache string) (_ string, err error) {
	members := env.NPMMemberManifests(r.Files)
	if len(members) == 0 || len(r.Files[members[0]]) == 0 {
		return cache, nil // older submissions did not freeze workspace manifests
	}
	if !filepath.IsAbs(cache) {
		return "", errors.New("npm cache root is unavailable")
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
	for _, manifest := range members {
		member := filepath.FromSlash(path.Dir(manifest))
		info, err := staged.Stat(filepath.FromSlash(manifest))
		if err != nil || !info.Mode().IsRegular() {
			return "", fmt.Errorf("npm workspace manifest %s is missing from staged source", manifest)
		}
		sources[filepath.Join(cache, member)] = filepath.Join(project, member)
		layout = append(layout, filepath.Join(member, "node_modules"))
	}
	for _, name := range layout {
		source, dest := filepath.Join(cache, name), filepath.Join(view, name)
		info, err := prepared.Lstat(name)
		if name != "node_modules" && errors.Is(err, fs.ErrNotExist) {
			continue // npm hoisted all of this member's dependencies
		}
		if err != nil {
			return "", err
		}
		if !info.IsDir() {
			return "", errors.New("cached node_modules is not a directory")
		}
		if err := env.CopyNPMModules(ctx, sweep, source, dest); err != nil {
			return "", err
		}
		if err := rebaseNPMWorkspaceLinks(ctx, dest, source, sources); err != nil {
			return "", err
		}
		if name != "node_modules" {
			if _, err := staged.Lstat(name); errors.Is(err, fs.ErrNotExist) {
				if err := staged.Symlink(dest, name); err != nil {
					return "", err
				}
			} else if err != nil {
				return "", err
			}
		}
	}
	return view, nil
}

func rebaseNPMWorkspaceLinks(ctx context.Context, view, cache string, members map[string]string) error {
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
		if !filepath.IsAbs(target) {
			relative, err := filepath.Rel(view, filepath.Dir(name))
			if err != nil {
				return err
			}
			target = filepath.Join(cache, relative, target)
		}
		for dir := filepath.Clean(target); dir != filepath.Dir(dir); dir = filepath.Dir(dir) {
			if staged, ok := members[dir]; ok {
				rel, err := filepath.Rel(dir, target)
				if err != nil {
					return err
				}
				if err := os.Remove(name); err != nil {
					return err
				}
				return os.Symlink(filepath.Join(staged, rel), name)
			}
		}
		return nil
	})
}

func npmRecipe(l *contract.Launch) *contract.EnvironmentRecipe {
	r := l.Variant.Environment
	if l.Extension == nil && l.Variant.ProjectNPM() {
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
