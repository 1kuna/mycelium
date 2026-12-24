package env

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

func (c *Cache) shareFiles(ctx context.Context, image, key string, logs io.Writer) error {
	saved, err := c.linkSharedFiles(ctx, image)
	if saved > 0 {
		fmt.Fprintf(logs, "environment %s: %d bytes already stored by other images\n", short(key), saved)
	}
	return err
}

// linkSharedFiles stores a file once on this host when published images of
// this cache already hold it: each regular file of the staged image that
// is byte-for-byte identical, with the same mode, to the file at the same
// path in a published image becomes a hard link to it. Published images
// are never written in place, so a shared file changes for none of them;
// evicting one image leaves the others' links intact. It returns the bytes
// the staged image no longer stores on its own.
func (c *Cache) linkSharedFiles(ctx context.Context, image string) (uint64, error) {
	var published []string
	entries, err := os.ReadDir(filepath.Join(c.root, envsDir))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 0, err
	}
	for _, entry := range entries {
		dir := c.envDir(entry.Name())
		if entry.IsDir() && !strings.HasPrefix(entry.Name(), ".") && exists(filepath.Join(dir, markerFile)) {
			published = append(published, dir)
		}
	}
	if len(published) == 0 {
		return 0, nil
	}
	var saved uint64
	err = filepath.WalkDir(image, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		rel, err := filepath.Rel(image, path)
		if err != nil || rel == markerFile {
			return err
		}
		info, err := entry.Info()
		if err != nil || info.Size() == 0 {
			return err
		}
		if slices.ContainsFunc(published, func(dir string) bool {
			o, err := os.Lstat(filepath.Join(dir, rel))
			return err == nil && os.SameFile(o, info)
		}) {
			return nil // linked from its twin
		}
		for _, dir := range published {
			other := filepath.Join(dir, rel)
			same, err := sameFile(path, other, info)
			if err != nil || !same {
				continue // a candidate that vanished or differs is no match
			}
			tmp := path + ".myce-link"
			if os.Link(other, tmp) != nil {
				continue // another volume, or the image was just evicted
			}
			if err := os.Rename(tmp, path); err != nil {
				return errors.Join(err, os.Remove(tmp))
			}
			saved += uint64(info.Size())
			return nil
		}
		return nil
	})
	return saved, err
}

// sameFile reports whether other is a distinct regular file with the
// same mode and contents as the file at path.
func sameFile(path, other string, info fs.FileInfo) (bool, error) {
	o, err := os.Lstat(other)
	if err != nil || !o.Mode().IsRegular() || o.Mode() != info.Mode() || o.Size() != info.Size() || os.SameFile(o, info) {
		return false, err
	}
	a, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer a.Close()
	b, err := os.Open(other)
	if err != nil {
		return false, err
	}
	defer b.Close()
	// Sizes match and published files are immutable: compare equal chunks.
	bufA, bufB := make([]byte, 1<<20), make([]byte, 1<<20)
	for {
		n, errA := io.ReadFull(a, bufA)
		if n > 0 {
			if _, err := io.ReadFull(b, bufB[:n]); err != nil {
				return false, err
			}
			if !bytes.Equal(bufA[:n], bufB[:n]) {
				return false, nil
			}
		}
		if errA == io.EOF || errA == io.ErrUnexpectedEOF {
			return true, nil
		}
		if errA != nil {
			return false, errA
		}
	}
}
