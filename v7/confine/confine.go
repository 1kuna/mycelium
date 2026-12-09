// Package confine opens files a job wrote, for the worker, without leaving
// the job's folders. The worker runs with more rights than the job (it can
// read the fleet token), so a symlink the job plants anywhere on a path it
// controls must never lead a worker read outside the job.
package confine

import (
	"errors"
	"io"
	"io/fs"
	"strings"
)

// ErrNotRegular: the file is a folder, device, pipe or socket, or a symlink
// sits somewhere on its path.
var ErrNotRegular = errors.New("not a regular file reached without symlinks")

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
