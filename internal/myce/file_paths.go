package myce

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// Reject symlinks in every component, including the configured roots. Missing
// suffixes are allowed only for paths about to be created in the local cache.
func noModelSymlinks(p string, missing bool) error {
	p, e := filepath.Abs(p)
	if e != nil {
		return e
	}
	cur := string(filepath.Separator)
	for _, part := range strings.Split(strings.TrimPrefix(p, cur), string(filepath.Separator)) {
		cur = filepath.Join(cur, part)
		st, e := os.Lstat(cur)
		if missing && os.IsNotExist(e) {
			return nil
		}
		if e != nil {
			return e
		}
		if st.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("path contains symlink: %s", cur)
		}
	}
	return nil
}

func syncModelDirectory(root string) error {
	return syncModelDirectoryContext(context.Background(), root)
}
func syncModelDirectoryContext(ctx context.Context, root string) error {
	return filepath.WalkDir(root, func(p string, d os.DirEntry, e error) error {
		if err := sharedInputProgress(ctx); err != nil {
			return err
		}
		if e != nil {
			return e
		}
		if !d.IsDir() {
			return nil
		}
		f, e := os.Open(p)
		if e != nil {
			return e
		}
		err := errors.Join(syncSharedInput(ctx, f.Sync), f.Close())
		if err != nil {
			return err
		}
		return sharedInputProgress(ctx)
	})
}
