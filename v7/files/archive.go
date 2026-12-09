package files

import (
	"archive/tar"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// untarFile unpacks a tar (gzip when gz) into dest, writing at most limit
// bytes of file content. Every write goes through an os.Root, so no entry
// can land outside dest, even through a symlink an earlier entry made;
// symlinks must point inside the tree, and only folders, regular files and
// such symlinks are accepted.
func untarFile(archive, dest string, gz bool, limit int64) error {
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer f.Close()
	var r io.Reader = f
	if gz {
		z, err := gzip.NewReader(f)
		if err != nil {
			return err
		}
		defer z.Close()
		r = z
	}
	root, err := os.OpenRoot(dest)
	if err != nil {
		return err
	}
	defer root.Close()
	tr := tar.NewReader(r)
	var written int64
	for {
		h, err := tr.Next()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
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
			out, err := root.OpenFile(filepath.FromSlash(name), os.O_CREATE|os.O_TRUNC|os.O_WRONLY, h.FileInfo().Mode().Perm()|0o600)
			if err != nil {
				return err
			}
			n, err := io.Copy(out, io.LimitReader(tr, limit-written+1))
			written += n
			if cerr := out.Close(); err == nil {
				err = cerr
			}
			if err != nil {
				return err
			}
			if written > limit {
				return errors.New("archive unpacks to more than its declared size")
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

// placeCopy gives dst its own copy of the cached file src: a copy-on-write
// clone where the filesystem offers one, else a byte copy. The job may
// change its copy; the cache stays as verified.
func placeCopy(src, dst string) error {
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	if err := os.Remove(dst); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if cloneFile(src, dst) == nil {
		return os.Chmod(dst, 0o644)
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	if cerr := out.Close(); err == nil {
		err = cerr
	}
	return err
}
