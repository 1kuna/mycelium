//go:build darwin || linux

package confine

import (
	"io/fs"
	"os"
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
	fd, err := openat(unix.AT_FDCWD, dir, unix.O_DIRECTORY)
	if err != nil {
		return nil, &fs.PathError{Op: "open", Path: dir, Err: refusal(err)}
	}
	parts := strings.Split(rel, "/")
	for i, part := range parts {
		flags := unix.O_DIRECTORY
		if i == len(parts)-1 {
			flags = unix.O_NONBLOCK // a FIFO the job made never blocks the open
		}
		next, err := openat(fd, part, flags)
		unix.Close(fd)
		if err != nil {
			return nil, &fs.PathError{Op: "open", Path: full, Err: refusal(err)}
		}
		fd = next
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
