package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"slices"
)

const (
	darwinCacheACLStamp = ".myce-job-acl-v1"
	darwinCacheDeny     = "group:" + darwinJobGroup + " deny write,append,delete,delete_child,writeattr,writeextattr,writesecurity,chown,file_inherit,directory_inherit"
	darwinCacheRead     = "group:" + darwinJobGroup + " allow read,execute,readattr,readextattr,readsecurity,file_inherit,directory_inherit"
	darwinCachePrivate  = "group:" + darwinJobGroup + " deny read,execute"
	darwinPythonStamp   = ".myce-python-acl-v1"
)

// MigrateEnvironmentCache runs after worker recovery so it cannot block
// custody rebind. Until a complete pass, launches still use Seatbelt.
// Provisioning the group lets migration run before the helper is installed.
func (r *Runner) MigrateEnvironmentCache(ctx context.Context, published func() ([]string, error)) error {
	if !r.cfg.Installed || r.cfg.EnvironmentCache == "" {
		return nil
	}
	r.cacheACL.Lock()
	defer r.cacheACL.Unlock()
	root := canonical(r.cfg.EnvironmentCache)
	stamp := filepath.Join(root, darwinCacheACLStamp)
	if _, err := os.Stat(stamp); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if _, err := user.LookupGroup(darwinJobGroup); err != nil {
		if !darwinPlainJobs() {
			return nil // Seatbelt workers do not need the job-group ACL
		}
		return err
	}
	python := filepath.Join(root, "python")
	dirs, err := published()
	if err != nil {
		return err
	}
	if err := os.MkdirAll(python, 0700); err != nil {
		return err
	}
	if err := r.preparePythonRoot(ctx, python); err != nil {
		return err
	}
	parents := canonicalAll(r.cfg.EnvironmentEntryParents)
	ready := make(map[string]bool, len(dirs))
	for _, dir := range dirs {
		ready[canonical(dir)] = true
	}
	if err := r.migrateCacheTree(ctx, root, python, ready, parents); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return writeFileAtomic(stamp, nil)
}

func (r *Runner) migrateCacheTree(ctx context.Context, dir, python string, published map[string]bool, parents []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if dir == python {
		return nil
	}
	if !slices.ContainsFunc(parents, func(parent string) bool { return within(dir, parent) }) {
		if published[dir] {
			return r.protectEnvironment(ctx, dir)
		}
		// Incomplete and evicted environments can be unreadable or changing.
		// Deny access at the entry itself, including to a leftover .evict tree.
		if slices.Contains(parents, filepath.Dir(dir)) {
			return restrictUnpublishedEntry(ctx, dir)
		}
		return darwinChmodACLContext(ctx, dir, true, "+a", darwinCacheDeny)
	}
	// Set inheritance before enumerating. Job UIDs cannot replace a
	// protected entry through a writable cache parent.
	if err := darwinChmodACLContext(ctx, dir, false, "+a", darwinCacheDeny); err != nil {
		return err
	}
	children, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, child := range children {
		if child.Type()&os.ModeSymlink != 0 {
			continue
		}
		path := filepath.Join(dir, child.Name())
		if err := r.migrateCacheTree(ctx, path, python, published, parents); err != nil {
			if _, statErr := os.Lstat(path); errors.Is(statErr, os.ErrNotExist) {
				continue
			}
			return err
		}
	}
	return nil
}

func restrictUnpublishedEntry(ctx context.Context, dir string) error {
	if err := darwinChmodACLContext(ctx, dir, false, "+a", darwinCacheDeny); err != nil {
		return err
	}
	return darwinChmodACLContext(ctx, dir, false, "+a", darwinCachePrivate)
}

func (r *Runner) preparePythonRoot(ctx context.Context, root string) error {
	if err := r.checkCacheRead(root); err != nil {
		return err
	}
	if err := darwinChmodACLContext(ctx, root, false, "+a", darwinCacheDeny); err != nil {
		return err
	}
	if err := darwinChmodACLContext(ctx, root, false, "+a", darwinCacheRead); err != nil {
		return err
	}
	children, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	for _, child := range children {
		if !child.IsDir() {
			continue
		}
		dir := filepath.Join(root, child.Name())
		if _, err := os.Stat(filepath.Join(dir, darwinPythonStamp)); err == nil {
			continue
		}
		if err := restrictUnpublishedEntry(ctx, dir); err != nil {
			if _, statErr := os.Lstat(dir); errors.Is(statErr, os.ErrNotExist) {
				continue // an installer moved this directory out of staging
			}
			return err
		}
	}
	return nil
}

// PublishEnvironment applies the ACL before making the environment visible.
// Keep migration out until the ready marker or rename has committed.
func (r *Runner) PublishEnvironment(ctx context.Context, dir string, publish func() error) error {
	if !r.cfg.Installed || r.cfg.EnvironmentCache == "" {
		return publish()
	}
	r.cacheACL.Lock()
	defer r.cacheACL.Unlock()
	if _, err := user.LookupGroup(darwinJobGroup); err != nil {
		if !darwinPlainJobs() {
			return publish()
		}
		return err
	}
	if err := r.protectEnvironment(ctx, dir); err != nil {
		return err
	}
	return publish()
}

func (r *Runner) protectEnvironment(ctx context.Context, dir string) error {
	if err := r.publishCacheTree(ctx, dir); err != nil {
		return err
	}
	return r.protectSharedPython(ctx, dir)
}

// uv links a venv to a separate interpreter installation. Only that
// installation, including its lib directory, belongs to the environment.
func sharedPython(cacheRoot, dir string) (string, error) {
	bin, err := filepath.EvalSymlinks(filepath.Join(dir, "venv", "bin", "python"))
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	root := filepath.Join(cacheRoot, "python")
	rel, err := filepath.Rel(root, bin)
	if err != nil || !filepath.IsLocal(rel) || filepath.Dir(rel) == "." {
		return "", nil // system Python or an interpreter bundled inside the environment
	}
	for filepath.Dir(rel) != "." {
		rel = filepath.Dir(rel)
	}
	return filepath.Join(root, rel), nil
}

func (r *Runner) protectSharedPython(ctx context.Context, dir string) error {
	python, err := sharedPython(canonical(r.cfg.EnvironmentCache), dir)
	if err != nil || python == "" {
		return err
	}
	stamp := filepath.Join(python, darwinPythonStamp)
	if _, err := os.Stat(stamp); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := r.publishCacheTree(ctx, python); err != nil {
		return err
	}
	return writeFileAtomic(stamp, nil)
}

func (r *Runner) publishCacheTree(ctx context.Context, dir string) error {
	if err := r.checkCacheRead(dir); err != nil {
		return err
	}
	if err := darwinChmodACLContext(ctx, dir, true, "+a", darwinCacheDeny); err != nil {
		return err
	}
	if err := darwinChmodACLContext(ctx, dir, true, "+a", darwinCacheRead); err != nil {
		return err
	}
	// Unpublished trees may have a traversal denial on the root. Remove
	// only that denial, after the contents are readable and write-protected.
	return darwinChmodACLContext(ctx, dir, false, "-a", darwinCachePrivate)
}

func (r *Runner) checkCacheRead(dir string) error {
	for _, path := range canonicalAll(r.cfg.Credentials) {
		if darwinContains(dir, path) || darwinContains(path, dir) {
			return errors.New("macOS environment cache overlaps protected worker storage")
		}
	}
	if root := canonical(r.cfg.EnvironmentCache); root == canonical(dir) || !within(root, canonical(dir)) {
		return fmt.Errorf("macOS environment is outside the managed cache")
	}
	return nil
}
