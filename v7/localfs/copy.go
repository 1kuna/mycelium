package localfs

import (
	"errors"
	"io/fs"
	"os"
)

// CopyDiskTree writes independent blocks. Hiding the underlying file handle
// prevents io.Copy from using a filesystem copy that can share extents.
func CopyDiskTree(dest string, source fs.FS) error {
	return os.CopyFS(dest, diskCopySource{source})
}

type diskCopySource struct{ fs.FS }

func (s diskCopySource) Open(name string) (fs.File, error) {
	f, err := s.FS.Open(name)
	if err != nil {
		return nil, err
	}
	return struct{ fs.File }{f}, nil
}

func (s diskCopySource) ReadDir(name string) ([]fs.DirEntry, error) {
	return fs.ReadDir(s.FS, name)
}

func (s diskCopySource) ReadLink(name string) (string, error) {
	return fs.ReadLink(s.FS, name)
}

// OverwriteInPlace keeps the file's blocks available until the replacement
// has been written. This lets in-flight reservations credit those allocations.
func OverwriteInPlace(path string, data []byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY, 0)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return errors.Join(err, f.Close())
	}
	return errors.Join(f.Truncate(int64(len(data))), f.Close())
}
