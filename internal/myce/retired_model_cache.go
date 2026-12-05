package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"regexp"
)

// Recognize retired single-file catalog copies by their names and contents.
var retiredModelFile = regexp.MustCompile(`^[0-9a-f]{16}-([0-9a-f]{64})\.model$`)

func (w Worker) trimRetiredModelCache(ctx context.Context, root string) error {
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if err := CheckStateRoots(root); err != nil {
		return err
	}
	var candidates []diskBudgetCandidate
	for _, entry := range entries {
		match := retiredModelFile.FindStringSubmatch(entry.Name())
		if match == nil || !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		path := filepath.Join(root, entry.Name())
		ref := FileRef{SHA256: match[1], SizeBytes: info.Size()}
		candidates = append(candidates, diskBudgetCandidate{path: path, used: info.ModTime(), class: transferDiskCache,
			evict: func(ctx context.Context, _ diskCacheEviction) (bool, error) {
				referenced, err := w.Client.fileCacheReferenced(ctx, ref.SHA256)
				if err != nil || referenced {
					return false, err
				}
				if err := verifyFile(ctx, path, ref); err != nil {
					return false, err
				}
				// A new reference can arrive while hashing the resident file.
				referenced, err = w.Client.fileCacheReferenced(ctx, ref.SHA256)
				if err != nil || referenced {
					return false, err
				}
				current, err := os.Lstat(path)
				if err := checkSharedCandidate(info, current, err); err != nil {
					return false, err
				}
				if current.Size() != ref.SizeBytes {
					return false, nil
				}
				if err := ctx.Err(); err != nil {
					return false, err
				}
				return true, removeOwnedTreeBelow(root, path)
			},
		})
	}
	sortDiskCandidates(candidates)
	return evictDiskCandidates(ctx, candidates, func() (bool, error) { return false, nil }, 0, true)
}
