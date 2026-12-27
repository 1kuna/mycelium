package files

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/localfs"
)

// UntarFile unpacks a tar (gzip when gz) into dest, writing at most limit
// bytes of file content. Every write goes through an os.Root, so no entry
// can land outside dest, even through a symlink an earlier entry made;
// symlinks must point inside the tree, and only folders, regular files and
// such symlinks are accepted.
func UntarFile(ctx context.Context, archive, dest string, gz bool, limit int64) error {
	return untarFile(ctx, archive, dest, gz, limit, unpackTime())
}

// unpackTime is the time for files packed without one, just before now. A
// command then never sees a file as newer than itself, or one source file as
// newer than another, and earlier build output still counts as older. All
// archives of one tree share it.
func unpackTime() time.Time { return time.Now().Add(-2 * time.Second).Truncate(time.Second) }

func untarFile(ctx context.Context, archive, dest string, gz bool, limit int64, unpacked time.Time) error {
	tr, closeArchive, err := openArchive(archive, gz)
	if err != nil {
		return err
	}
	defer closeArchive()
	root, err := os.OpenRoot(dest)
	if err != nil {
		return err
	}
	defer root.Close()
	var written int64
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		h, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if h.Typeflag == tar.TypeXGlobalHeader { // a note about the archive, not a file
			continue
		}
		name := strings.TrimSuffix(strings.TrimPrefix(path.Clean(h.Name), "./"), "/")
		if name == "." || name == "" {
			continue
		}
		if !cleanName(name) {
			return errors.New("archive entry leaves its folder")
		}
		if dir := path.Dir(name); dir != "." {
			if err := root.MkdirAll(filepath.FromSlash(dir), 0o755); err != nil {
				return err
			}
		}
		switch h.Typeflag {
		case tar.TypeDir:
			if err := root.MkdirAll(filepath.FromSlash(name), 0o755); err != nil {
				return err
			}
		case tar.TypeReg:
			if h.Size > limit-written {
				return errArchiveSize
			}
			out, err := root.OpenFile(filepath.FromSlash(name), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, h.FileInfo().Mode().Perm()|0o600)
			if err != nil {
				return err
			}
			n, err := io.Copy(out, landingReader{ctx, tr})
			written += n
			if cerr := out.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return err
			}
			modified := unpacked
			if h.ModTime.Unix() > 0 {
				modified = h.ModTime
			}
			if err := root.Chtimes(filepath.FromSlash(name), modified, modified); err != nil {
				return err
			}
		case tar.TypeSymlink:
			target := path.Join(path.Dir(name), h.Linkname)
			if path.IsAbs(h.Linkname) || !cleanName(target) {
				return errors.New("archive symlink leaves its folder")
			}
			if err := root.Symlink(h.Linkname, filepath.FromSlash(name)); err != nil {
				return err
			}
		default:
			return errors.New("archive entry is not a folder, file or symlink")
		}
	}
}

var errArchiveSize = errors.New("archive unpacks to more than its declared size")

func openArchive(path string, gz bool) (*tar.Reader, func(), error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	if !gz {
		return tar.NewReader(f), func() { f.Close() }, nil
	}
	z, err := gzip.NewReader(f)
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	return tar.NewReader(z), func() { z.Close(); f.Close() }, nil
}

// archiveDiskBytes is the room to ask for an unpacked archive, and what its files
// hold: the least they take.
func archiveDiskBytes(ctx context.Context, archive, volume string, gz bool, limit int64) (bytes, content uint64, _ error) {
	budget, err := localfs.NewWriteBudget(volume)
	if err != nil {
		return 0, 0, err
	}
	tr, closeArchive, err := openArchive(archive, gz)
	if err != nil {
		return 0, 0, err
	}
	defer closeArchive()
	for {
		if err := ctx.Err(); err != nil {
			return 0, 0, err
		}
		h, err := tr.Next()
		if err == io.EOF {
			return budget.Bytes, content, nil
		}
		if err != nil {
			return 0, 0, err
		}
		var size uint64
		switch h.Typeflag {
		case tar.TypeReg:
			if h.Size > limit {
				return 0, 0, errArchiveSize
			}
			limit -= h.Size
			size = uint64(h.Size)
			content += size
		case tar.TypeSymlink:
			size = uint64(len(h.Linkname))
		}
		if err := budget.Add(path.Clean(h.Name), size); err != nil {
			return 0, 0, err
		}
	}
}

// placeCopy gives dst its own copy of the cached file src: a copy-on-write
// clone where the filesystem offers one, else a byte copy. The job may
// change its copy; the cache stays as verified.
func placeCopy(ctx context.Context, src, dst string, mode os.FileMode) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	if err := os.Remove(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if localfs.Clone(src, dst) == nil {
		if err := ctx.Err(); err != nil {
			_ = os.Remove(dst)
			return err
		}
		return os.Chmod(dst, mode)
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	// Bound each copy so cancellation can stop a large cached input while
	// keeping the file-to-file fast path available.
	for err = ctx.Err(); err == nil; err = ctx.Err() {
		var copyErr error
		_, copyErr = io.CopyN(out, in, 8*mib)
		if copyErr == io.EOF {
			break
		}
		if copyErr != nil {
			err = copyErr
			break
		}
	}
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		_ = os.Remove(dst)
	}
	return err
}
