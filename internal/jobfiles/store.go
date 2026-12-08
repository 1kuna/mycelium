// Package jobfiles owns the bytes staged and published by job attempts.
package jobfiles

import (
	"mycelium/internal/filestore"

	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
)

type FileManifest = filestore.Manifest

type Manifest = FileManifest

var ValidateManifest = filestore.ValidateManifest

func relativeName(name string) bool {
	_, err := ValidateManifest(Manifest{name: {SHA256: zeroDigest}})
	return err == nil
}

const zeroDigest = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func refForBytes(data []byte) Ref { return filestore.RefOf(data) }

// Store is a worker's local copy of verified blobs under Dir/blobs.
type Store struct {
	Dir string
}

func (s Store) blobs() blobStore {
	return blobStore{Dir: filepath.Join(s.Dir, "blobs")}
}

func (s Store) Open(ctx context.Context, ref Ref) (*os.File, error) {
	return s.blobs().Open(ctx, ref)
}

func syncDir(root *os.Root, path string) error {
	dir, err := root.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// syncAncestors makes path and each of its parents up to root durable,
// deepest first.
func syncAncestors(root *os.Root, path string, sync func(*os.Root, string) error) error {
	for ; ; path = filepath.Dir(path) {
		if err := sync(root, path); err != nil {
			return err
		}
		if path == "." {
			return nil
		}
	}
}

func writeRecord(root *os.Root, path string, data []byte) error {
	return replaceRecord(root, path, data, true)
}

func replaceRecord(root *os.Root, path string, data []byte, durable bool) error {
	return replaceRecordMode(root, path, data, durable, 0600)
}

func replaceRecordMode(root *os.Root, path string, data []byte, durable bool, mode os.FileMode) error {
	stage := filepath.Join(filepath.Dir(path), ".record-"+rand.Text()+".tmp")
	f, err := root.OpenFile(stage, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(stage)
	_, err = f.Write(data)
	if err == nil && mode != 0600 {
		err = f.Chmod(mode)
	}
	if err == nil && durable {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := root.Rename(stage, path); err != nil {
		return err
	}
	if durable {
		return syncDir(root, filepath.Dir(path))
	}
	return nil
}

func remove(root *os.Root, path string) error {
	err := root.Remove(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

type contextReader struct {
	ctx context.Context
	src io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.src.Read(p)
}
