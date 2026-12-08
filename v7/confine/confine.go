// Package confine opens files a job wrote, for the worker, without leaving
// the job's folders. The worker runs with more rights than the job (it can
// read the fleet token), so a symlink the job plants anywhere on a path it
// controls must never lead a worker read outside the job.
package confine

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// ErrNotRegular: the file is a folder, device, pipe or socket, or a symlink
// sits somewhere on its path.
var ErrNotRegular = errors.New("not a regular file reached without symlinks")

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

// ReadFile reads the regular file rel beneath dir, at most limit bytes; a
// longer file fails.
func ReadFile(dir, rel string, limit int64) ([]byte, error) {
	f, err := Open(dir, rel)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err == nil && int64(len(data)) > limit {
		err = &fs.PathError{Op: "read", Path: f.Name(), Err: errors.New("file is over its size limit")}
	}
	return data, err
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

// clean reports a relative slash path with no empty, "." or ".." part.
func clean(rel string) bool {
	if rel == "" || strings.HasPrefix(rel, "/") || strings.ContainsRune(rel, 0) {
		return false
	}
	for _, part := range strings.Split(rel, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}
