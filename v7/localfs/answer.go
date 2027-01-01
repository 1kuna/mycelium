package localfs

import (
	"errors"
	"io/fs"
	"os"
	"path"
	"strings"
	"syscall"
)

// Answer says what a failed look at a file or folder, or a failed read of it,
// means to a program that runs elsewhere. Only that nothing is there, or that
// it isn't allowed to this user (but see Shut), is something to tell it. After anything else,
// such as a disk's error or too many open files, nobody knows what it should
// have been told, and ok is false: its result can't be used.
func Answer(err error) (errno syscall.Errno, ok bool) {
	switch {
	case err == nil:
		return 0, true
	case errors.Is(err, fs.ErrNotExist):
		return syscall.ENOENT, true
	case errors.Is(err, syscall.ENOTDIR):
		return syscall.ENOTDIR, true
	case errors.Is(err, syscall.EACCES):
		return syscall.EACCES, true
	}
	return 0, false
}

// Gone reports whether err says that nothing is there.
func Gone(err error) bool {
	no, ok := Answer(err)
	return ok && (no == syscall.ENOENT || no == syscall.ENOTDIR)
}

// Shut reports whether permissions keep the user uid out of name, as lstat has
// it and the folders above it. Where Mycelium or a job made the folders, only
// that makes "not allowed" an answer: whoever makes a folder can look into it.
func Shut(lstat func(string) (fs.FileInfo, error), name string, uid int) bool {
	for p := name; ; p = path.Dir(p) {
		if st, err := lstat(p); err == nil && st.IsDir() && shuts(st, uid, p == name) {
			return true
		}
		if p == path.Dir(p) {
			return false
		}
	}
}

// shuts reports whether a folder's own permissions keep uid from passing
// through it, or from reading it too.
func shuts(st fs.FileInfo, uid int, read bool) bool {
	need := fs.FileMode(0o1)
	if read {
		need = 0o5
	}
	mode := st.Mode()
	switch owner := owner(st); {
	case uid == 0:
		return false
	case owner == uid:
		return mode>>6&need != need
	}
	return mode&need != need || mode>>3&need != need // it may be of the group
}

// Glob finds the names in root that match pattern for the user uid, as fs.Glob
// does. That passes over whatever it can't look into, which is right for what
// is no folder, leads elsewhere or is closed to that user. After anything else
// nobody knows what it would have found, and this says so.
func Glob(root *os.Root, pattern string, uid int) ([]string, error) {
	w := &watched{FS: root.FS(), root: root, uid: uid}
	var pe *fs.PathError
	if _, err := root.Lstat(".."); errors.As(err, &pe) {
		w.outside = pe.Err
	}
	found, err := fs.Glob(w, pattern)
	return found, errors.Join(err, w.err)
}

type watched struct {
	fs.FS
	root    *os.Root
	uid     int
	outside error // what a Root says of a way out of it
	err     error
}

// passes reports whether name is something a glob has no business in.
func (w *watched) passes(name string) bool {
	at := ""
	for part := range strings.SplitSeq(name, "/") {
		at = path.Join(at, part)
		st, err := w.root.Lstat(at)
		if err == nil && st.Mode()&fs.ModeSymlink != 0 {
			st, err = w.root.Stat(at)
			if errors.Is(err, w.outside) || errors.Is(err, syscall.ELOOP) {
				return true
			}
		}
		if err != nil {
			return Gone(err) || errors.Is(err, fs.ErrPermission) && Shut(w.root.Lstat, path.Dir(at), w.uid)
		}
		if !st.IsDir() || shuts(st, w.uid, at == name) {
			return true
		}
	}
	return false
}

func (w *watched) ReadDir(name string) ([]fs.DirEntry, error) {
	if w.uid != os.Getuid() && w.passes(name) { // reading it would work for this process
		return nil, nil
	}
	es, err := fs.ReadDir(w.FS, name)
	if err != nil && w.err == nil && !Gone(err) && !w.passes(name) {
		w.err = err
	}
	return es, err
}

// OwnerUID returns the numeric owner of the file, or -1 when unavailable.
func OwnerUID(st fs.FileInfo) int { return owner(st) }
