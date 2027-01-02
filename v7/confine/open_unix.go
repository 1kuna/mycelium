//go:build darwin || linux

package confine

import (
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// Open opens the regular file at rel, a clean slash path, beneath the folder
// dir for reading. It walks one component at a time from an open handle on
// dir with O_NOFOLLOW, refusing a symlink at every step (dir's own last
// component included), so nothing the job places in its folders can lead the
// read outside them, even by swapping a folder while the walk runs. The type
// is checked on the open handle: read from it, never by the path again.
//
// Every file the worker reads on a job's behalf (outputs, keep_on_failure
// files, checkpoint markers and generations, progress) is opened here.
func Open(dir, rel string) (*os.File, error) {
	full := filepath.Join(dir, filepath.FromSlash(rel))
	if !clean(rel) {
		return nil, &fs.PathError{Op: "open", Path: full, Err: fs.ErrInvalid}
	}
	fd, err := openRelative(dir, rel, unix.O_NONBLOCK)
	if err != nil {
		if rootErr, ok := err.(*fs.PathError); ok {
			return nil, rootErr
		}
		return nil, &fs.PathError{Op: "open", Path: full, Err: refusal(err)}
	}
	f := os.NewFile(uintptr(fd), full)
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = &fs.PathError{Op: "open", Path: full, Err: ErrNotRegular}
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

func openRelative(dir, rel string, lastFlags int) (int, error) {
	fd, err := openat(unix.AT_FDCWD, dir, unix.O_DIRECTORY)
	if err != nil {
		return fd, &fs.PathError{Op: "open", Path: dir, Err: refusal(err)}
	}
	if rel == "." {
		return fd, nil
	}
	parts := strings.Split(rel, "/")
	for i, part := range parts {
		flags := unix.O_DIRECTORY
		if i == len(parts)-1 {
			flags = lastFlags // O_NONBLOCK when a FIFO must not block Open
		}
		next, err := openat(fd, part, flags)
		unix.Close(fd)
		if err != nil {
			return -1, err
		}
		fd = next
	}
	return fd, nil
}

// Move takes the name rel beneath dir into the caller's private staging
// directory. The caller must verify the staged entry before publishing it.
func Move(dir, rel, dest string) error {
	if !clean(rel) {
		return fs.ErrInvalid
	}
	fd, err := openRelative(dir, path.Dir(rel), unix.O_DIRECTORY)
	if err != nil {
		return refusal(err)
	}
	defer unix.Close(fd)
	return unix.Renameat(fd, path.Base(rel), unix.AT_FDCWD, dest)
}

func openat(dirfd int, name string, flags int) (int, error) {
	for {
		fd, err := unix.Openat(dirfd, name, flags|unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != unix.EINTR {
			return fd, err
		}
	}
}

// refusal names a symlink (ELOOP; EMLINK on some BSDs) or a non-folder
// mid-path (ENOTDIR) as ErrNotRegular; other errors, a missing file
// included, stay what they are.
func refusal(err error) error {
	if err == unix.ELOOP || err == unix.EMLINK || err == unix.ENOTDIR {
		return ErrNotRegular
	}
	return err
}
