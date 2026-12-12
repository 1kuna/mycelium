package localfs

import (
	"bytes"
	"context"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
)

// CopyDiskTree prepares the destination at its final size before copying data.
// The allocator converts each file's reserved bytes into physical blocks.
// If allocation is unsupported, the caller holds the remaining budget.
func CopyDiskTree(ctx context.Context, dest string, source fs.FS, replacements map[string][]byte, allocate func(*os.File, int64) (bool, error)) error {
	type copyFile struct {
		name string
		path string
		size int64
	}
	var files []copyFile
	canPreallocate := allocate != nil
	err := fs.WalkDir(source, ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		relative, err := filepath.Localize(name)
		if err != nil {
			return err
		}
		path := filepath.Join(dest, relative)
		switch {
		case name == ".":
			return os.MkdirAll(dest, 0777)
		case entry.IsDir():
			return os.Mkdir(path, 0777)
		case entry.Type()&fs.ModeSymlink != 0:
			target, err := fs.ReadLink(source, name)
			if err != nil {
				return err
			}
			return os.Symlink(target, path)
		case !entry.Type().IsRegular():
			return &fs.PathError{Op: "copy", Path: name, Err: fs.ErrInvalid}
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		size := info.Size()
		if replacement, ok := replacements[name]; ok {
			size = int64(len(replacement))
		}
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0666|info.Mode().Perm())
		if err != nil {
			return err
		}
		if canPreallocate && size > 0 {
			canPreallocate, err = allocate(f, size)
		}
		files = append(files, copyFile{name, path, size})
		return errors.Join(err, f.Close())
	})
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, file := range files {
		if err := ctx.Err(); err != nil {
			return err
		}
		var reader io.ReadCloser
		if replacement, ok := replacements[file.name]; ok {
			reader = io.NopCloser(bytes.NewReader(replacement))
		} else {
			src, err := source.Open(file.name)
			if err != nil {
				return err
			}
			reader = src
		}
		if err := errors.Join(fillDiskFile(file.path, reader, file.size), reader.Close()); err != nil {
			return err
		}
	}
	return nil
}

func fillDiskFile(path string, reader io.Reader, size int64) error {
	// No truncate-on-open or filesystem copy shortcut: reuse the extents.
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	_, err = io.CopyN(struct{ io.Writer }{f}, reader, size)
	return errors.Join(err, f.Close())
}
