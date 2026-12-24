//go:build !windows

package follow

import (
	"archive/tar"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"

	"mycelium/v7/localfs"
)

// bring makes the names that will be collected look in the shared work
// folder as they do here, whatever they are: the worker decides whether that
// keeps the job's promise.
//
// The disk underneath may take two names for one, by rules of its own. So
// everything is put together in a new folder there first, where a name that is
// taken without having been used is another one's.
//
// This may be root, which looks into anything. What the job's own user uid
// can't look into stays shut, for the worker to find it as it would have.
func bring(work, changed, back string, names []string, uid int) error {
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
	if err := errors.Join(to.RemoveAll(freshFolder), to.Mkdir(freshFolder, 0o755)); err != nil {
		return err
	}
	defer to.RemoveAll(freshFolder)
	b := &bringer{from: from, to: to, changed: changed, uid: uid, made: map[string]bool{".": true}, shut: map[string]fs.FileMode{}}
	for _, name := range names {
		ps, err := matches(from, name, uid)
		if err != nil {
			return err
		}
		for _, p := range ps {
			if err := b.bring(filepath.Clean(p)); err != nil {
				return err
			}
		}
	}
	for _, name := range names { // what it took away
		ps, err := matches(to, name, uid)
		if err != nil {
			return err
		}
		for _, p := range ps {
			if _, err := from.Lstat(p); localfs.Gone(err) {
				err = to.RemoveAll(p)
				if err != nil {
					return err
				}
			} else if err != nil {
				return err
			}
		}
	}
	es, err := fs.ReadDir(to.FS(), freshFolder)
	if err != nil {
		return err
	}
	for _, e := range es {
		if err := to.RemoveAll(e.Name()); err != nil {
			return err
		}
		if err := to.Rename(filepath.Join(freshFolder, e.Name()), e.Name()); err != nil {
			return err
		}
	}
	for p, mode := range b.shut {
		if err := to.Chmod(p, mode); err != nil {
			return err
		}
	}
	return nil
}

const freshFolder = ".myce-back"

// matches finds what a declared name means, links themselves included.
func matches(r *os.Root, name string, uid int) ([]string, error) {
	name = strings.TrimSuffix(name, "/")
	if !strings.ContainsAny(name, "*?[") {
		return []string{name}, nil
	}
	found, err := localfs.Glob(r, name, uid)
	if errors.Is(err, path.ErrBadPattern) { // the worker complains of it
		err = nil
	}
	return found, err
}

var errNames = errors.New("it has files whose names this machine's disk can't tell apart or keep")

type bringer struct {
	from, to *os.Root
	changed  string
	uid      int
	made     map[string]bool
	shut     map[string]fs.FileMode // folders that uid can't look into
}

// named passes on what came of making p, which wasn't made before.
func named(p string, err error) error {
	// A Mac says EPERM through a shared folder for bytes that aren't UTF-8.
	for _, no := range []error{fs.ErrExist, syscall.EILSEQ, syscall.EINVAL, syscall.ENAMETOOLONG, syscall.EPERM} {
		if errors.Is(err, no) {
			return fmt.Errorf("%w: %s", errNames, p)
		}
	}
	return err
}

func (b *bringer) folder(p string) error {
	if b.made[p] {
		return nil
	}
	if err := b.folder(filepath.Dir(p)); err != nil {
		return err
	}
	b.made[p] = true
	return named(p, b.to.Mkdir(filepath.Join(freshFolder, p), 0o755))
}

func (b *bringer) bring(p string) error {
	st, err := b.from.Lstat(p)
	if localfs.Gone(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if st.IsDir() {
		if err := b.folder(p); err != nil {
			return err
		}
		if localfs.Shut(b.from.Lstat, p, b.uid) {
			b.shut[p] = st.Mode().Perm()
			return nil
		}
		es, err := fs.ReadDir(b.from.FS(), p)
		if err != nil {
			return err
		}
		for _, e := range es {
			if err := b.bring(filepath.Join(p, e.Name())); err != nil {
				return err
			}
		}
		return nil
	}
	if b.made[p] {
		return nil
	}
	if err := b.folder(filepath.Dir(p)); err != nil {
		return err
	}
	b.made[p] = true
	at := filepath.Join(freshFolder, p)
	_, err = os.Lstat(filepath.Join(b.changed, p))
	if err != nil && !localfs.Gone(err) {
		return err
	}
	if err != nil && st.Mode().IsRegular() { // there already, as the job got it
		if _, err := b.to.Lstat(at); err == nil {
			return named(p, fs.ErrExist)
		} else if !localfs.Gone(err) {
			return err
		}
		return b.to.Rename(p, at)
	}
	return put(b.from, p, b.to, at, func(int64) {})
}

// put copies one thing that isn't a folder to a name that must be free. told
// hears of every part that is written.
func put(from *os.Root, p string, to *os.Root, at string, told func(int64)) error {
	st, err := from.Lstat(p)
	if err != nil {
		return err
	}
	switch {
	case st.Mode().IsRegular():
		r, err := from.Open(p)
		if err != nil {
			return err
		}
		defer r.Close()
		w, err := to.OpenFile(at, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600|st.Mode().Perm())
		if err != nil {
			return named(p, err)
		}
		var all int64
		for err == nil {
			var n int64
			n, err = io.CopyN(w, r, 16<<20)
			told(n)
			all += n
		}
		if err == io.EOF {
			err = nil
		}
		if err == nil && all != st.Size() {
			err = fmt.Errorf("%d bytes came of %s, which has %d", all, p, st.Size())
		}
		return errors.Join(err, w.Close())
	case st.Mode()&fs.ModeSymlink != 0:
		l, err := from.Readlink(p)
		if err != nil {
			return err
		}
		return named(p, to.Symlink(l, at))
	default: // stands for something that isn't a file, which is all that matters
		return named(p, to.Symlink("not a file", at))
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
