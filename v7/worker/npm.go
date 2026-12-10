package worker

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
)

func npmRecipe(l *contract.Launch) *contract.EnvironmentRecipe {
	r := l.Variant.Environment
	if l.Extension == nil && r != nil && r.Backend == "npm" && r.LockFile != "" {
		return r
	}
	return nil
}

// linkNPMModules adds a Node search location without copying packages or
// replacing anything the source author staged. Dirs.Work is the only tree
// the worker may change, including when a source has symlinked directories.
func linkNPMModules(work, workdir, lock, cache string) error {
	if !filepath.IsAbs(cache) {
		return errors.New("npm cache root is unavailable")
	}
	modules := filepath.Join(cache, "node_modules")
	if info, err := os.Lstat(modules); err != nil {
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
	manifestDir := filepath.Dir(filepath.FromSlash(lock))
	if err := link(manifestDir); err != nil {
		return fmt.Errorf("link npm packages: %w", err)
	}
	// A script under the package tree finds the primary link through its
	// ancestors. Preserve lookup from a separate staged run.workdir too.
	if workdir == "" {
		workdir = "."
	}
	if rel, err := filepath.Rel(manifestDir, workdir); filepath.IsLocal(workdir) && (err != nil || !filepath.IsLocal(rel)) {
		if err := link(workdir); err != nil {
			return fmt.Errorf("link npm packages in the working directory: %w", err)
		}
	}
	return nil
}
