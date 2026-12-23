package worker

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"mycelium/v7/contract"
)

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
