package localfs

import (
	"errors"
	"io/fs"
	"os"
	"syscall"
)

// Answer says what a failed look at a file or folder, or a failed read of it,
// means to a program that runs elsewhere. Only that nothing is there, or that
// it isn't allowed to this user, is something to tell it. After anything else,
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

// Glob finds the names in root that match pattern, as fs.Glob does. But that
// passes over folders it can't read as if nothing in them matched, and this
// says so.
func Glob(root *os.Root, pattern string) ([]string, error) {
	w := &watched{FS: root.FS()}
	found, err := fs.Glob(w, pattern)
	return found, errors.Join(err, w.err)
}

type watched struct {
	fs.FS
	err error
}

func (w *watched) note(err error) {
	if w.err == nil && err != nil && !Gone(err) {
		w.err = err
	}
}

func (w *watched) ReadDir(name string) ([]fs.DirEntry, error) {
	es, err := fs.ReadDir(w.FS, name)
	w.note(err)
	return es, err
}

func (w *watched) Stat(name string) (fs.FileInfo, error) {
	st, err := fs.Stat(w.FS, name)
	w.note(err)
	return st, err
}
