package runtime

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
)

const (
	darwinCacheACLStamp = ".myce-job-acl-v1"
	darwinCacheDeny     = "group:" + darwinJobGroup + " deny write,append,delete,delete_child,writeattr,writeextattr,writesecurity,chown,file_inherit,directory_inherit"
	darwinCacheRead     = "group:" + darwinJobGroup + " allow read,execute,readattr,readextattr,readsecurity,file_inherit,directory_inherit"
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
	// Protect existing descendants and set inheritance on the parent. A job
	// cannot remove or replace a protected entry via a writable parent.
	if err := darwinChmodACLContext(ctx, root, true, "+a", darwinCacheDeny); err != nil {
		return err
	}
	for _, dir := range append(dirs, python) {
		if err := r.grantEnvironmentReads(ctx, dir); err != nil {
			if _, statErr := os.Lstat(dir); errors.Is(statErr, os.ErrNotExist) {
				continue // an evicted entry no longer needs an ACL
			}
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return writeFileAtomic(stamp, nil)
}

// ProtectEnvironment runs before the ready marker or directory rename makes
// an environment visible. An installer may have renamed files from outside
// the cache, so inheritance alone cannot protect a newly published tree.
func (r *Runner) ProtectEnvironment(ctx context.Context, dir string) error {
	if !r.cfg.Installed || r.cfg.EnvironmentCache == "" {
		return nil
	}
	r.cacheACL.Lock()
	defer r.cacheACL.Unlock()
	if _, err := user.LookupGroup(darwinJobGroup); err != nil {
		if !darwinPlainJobs() {
			return nil
		}
		return err
	}
	if err := darwinChmodACLContext(ctx, dir, true, "+a", darwinCacheDeny); err != nil {
		return err
	}
	return r.grantEnvironmentReads(ctx, dir)
}

func (r *Runner) grantEnvironmentReads(ctx context.Context, dir string) error {
	for _, path := range canonicalAll(r.cfg.Credentials) {
		if darwinContains(dir, path) || darwinContains(path, dir) {
			return errors.New("macOS environment cache overlaps protected worker storage")
		}
	}
	if root := canonical(r.cfg.EnvironmentCache); root == canonical(dir) || !within(root, canonical(dir)) {
		return fmt.Errorf("macOS environment is outside the managed cache")
	}
	return darwinChmodACLContext(ctx, dir, true, "+a", darwinCacheRead)
}
