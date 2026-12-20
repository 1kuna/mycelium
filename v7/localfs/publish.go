package localfs

import (
	"errors"
	"os"
	"path/filepath"
)

// WriteDurable publishes private data and persists the directory entry before
// the caller releases a process that depends on this record for recovery.
func WriteDurable(path string, data []byte) error {
	return PublishTemp(path, filepath.Base(path)+".tmp-", func(f *os.File) error {
		if _, err := f.Write(data); err != nil {
			return err
		}
		return f.Sync()
	}, RenameDurable)
}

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
