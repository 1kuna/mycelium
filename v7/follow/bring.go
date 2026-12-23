//go:build !windows

package follow

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// bring makes the names that will be collected look in the shared work
// folder as they do here, whatever they are: the worker decides whether that
// keeps the job's promise. What the job never changed is there already.
func bring(work, changed, back string, names []string) error {
	from, err := os.OpenRoot(work)
	if err != nil {
		return err
	}
	defer from.Close()
	to, err := os.OpenRoot(back)
	if err != nil {
		return err
	}
	defer to.Close()
	brought := map[string]string{}
	for _, name := range names {
		name = strings.TrimSuffix(name, "/")
		here, there := matches(from, name), matches(to, name)
		for _, p := range there {
			if _, err := from.Lstat(p); errors.Is(err, fs.ErrNotExist) {
				if err := to.RemoveAll(p); err != nil {
					return err
				}
			}
		}
		for _, p := range here {
			if err := bringOne(from, to, changed, p, brought); err != nil {
				return err
			}
		}
	}
	return nil
}

// matches finds what a declared name means, links themselves included.
func matches(r *os.Root, name string) []string {
	if !strings.ContainsAny(name, "*?[") {
		return []string{name}
	}
	found, _ := fs.Glob(r.FS(), name) // the worker complains of a bad one
	return found
}

func bringOne(from, to *os.Root, changed, p string, brought map[string]string) error {
	fold := strings.ToLower(p) // the disk underneath may not tell these apart
	if o, ok := brought[fold]; ok && o != p {
		return fmt.Errorf("%s and %s differ only in case, which this machine can't keep", o, p)
	}
	brought[fold] = p
	if _, err := os.Lstat(filepath.Join(changed, p)); err != nil {
		return nil
	}
	st, err := from.Lstat(p)
	if err != nil {
		return err
	}
	if old, err := to.Lstat(p); err == nil && !(old.IsDir() && st.IsDir()) {
		if err := to.RemoveAll(p); err != nil {
			return err
		}
	}
	if d := filepath.Dir(p); d != "." {
		if err := to.MkdirAll(d, 0o755); err != nil {
			return err
		}
	}
	switch {
	case st.IsDir():
		if err := to.MkdirAll(p, 0o755); err != nil {
			return err
		}
		here, err := fs.ReadDir(from.FS(), p)
		if err != nil {
			return err
		}
		there, _ := fs.ReadDir(to.FS(), p)
		for _, e := range there {
			if _, err := from.Lstat(filepath.Join(p, e.Name())); errors.Is(err, fs.ErrNotExist) {
				if err := to.RemoveAll(filepath.Join(p, e.Name())); err != nil {
					return err
				}
			}
		}
		for _, e := range here {
			if err := bringOne(from, to, changed, filepath.Join(p, e.Name()), brought); err != nil {
				return err
			}
		}
		return nil
	case st.Mode().IsRegular():
		r, err := from.Open(p)
		if err != nil {
			return err
		}
		defer r.Close()
		w, err := to.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600|st.Mode().Perm())
		if err != nil {
			return err
		}
		_, err = io.Copy(w, r)
		return errors.Join(err, w.Close())
	case st.Mode()&fs.ModeSymlink != 0:
		l, err := from.Readlink(p)
		if err != nil {
			return err
		}
		return to.Symlink(l, p)
	default: // stands for something that isn't a file, which is all that matters
		return to.Symlink("not a file", p)
	}
}

// ship writes everything in dir to w, and unship makes it again in another.
func ship(dir string, w io.Writer) error {
	t := tar.NewWriter(w)
	return errors.Join(t.AddFS(linksToo{os.DirFS(dir)}), t.Close())
}

// linksToo lets a tar have what links say instead of what they lead to.
type linksToo struct{ fs.FS }

func (l linksToo) ReadLink(n string) (string, error)   { return fs.ReadLink(l.FS, n) }
func (l linksToo) Lstat(n string) (fs.FileInfo, error) { return fs.Lstat(l.FS, n) }

func unship(r io.Reader, dir string) error {
	to, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer to.Close()
	for t := tar.NewReader(r); ; {
		h, err := t.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		name := filepath.Clean(h.Name)
		if name == "." {
			continue
		}
		switch h.Typeflag {
		case tar.TypeDir:
			err = to.MkdirAll(name, 0o755)
		case tar.TypeSymlink:
			err = to.Symlink(h.Linkname, name)
		case tar.TypeReg:
			var w *os.File
			if w, err = to.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600|fs.FileMode(h.Mode).Perm()); err == nil {
				_, err = io.Copy(w, t)
				err = errors.Join(err, w.Close())
			}
		default:
			err = fmt.Errorf("%s: not a file", name)
		}
		if err != nil {
			return err
		}
	}
}
