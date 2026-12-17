package localfs

import (
	"errors"
	"os"
	"path/filepath"
)

// PublishTemp stages a file next to path and calls publish after write and
// close succeed. The caller supplies any file sync, metadata changes, and
// rename or link policy. The destination's parent must already exist.
func PublishTemp(path, pattern string, write func(*os.File) error, publish func(from, to string) error) error {
	f, err := os.CreateTemp(filepath.Dir(path), pattern)
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	if err := errors.Join(write(f), f.Close()); err != nil {
		return err
	}
	return publish(f.Name(), path)
}
