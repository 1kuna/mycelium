// Package jobfiles owns the bytes staged and published by job attempts.
package jobfiles

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"time"
)

type FileManifest map[string]FileRef

type Manifest = FileManifest

func refForBytes(data []byte) Ref {
	sum := sha256.Sum256(data)
	return Ref{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
}

// Store uses the queue's existing blobs and uploads directories. The same
// verified blob operations also work on a worker's flat cache directory.
type Store struct {
	Dir string
}

func OpenStore(root string) (Store, error) {
	for _, dir := range []string{"blobs", "uploads", "trash"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0700); err != nil {
			return Store{}, err
		}
	}
	return Store{Dir: root}, nil
}

func (s Store) blobs() blobStore {
	return blobStore{Dir: filepath.Join(s.Dir, "blobs")}
}

func (s Store) Open(ctx context.Context, ref Ref) (*os.File, error) {
	return s.blobs().Open(ctx, ref)
}

func (s Store) Put(ctx context.Context, ref Ref, src io.Reader) error {
	return s.blobs().Put(ctx, ref, src)
}

func (s Store) openBlob(hash string) (*os.File, error) {
	if err := (Ref{SHA256: hash}).Validate(); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(s.blobs().Dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return OpenRegular(root, hash)
}

func syncDir(root *os.Root, path string) error {
	dir, err := root.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func touch(root *os.Root, path string, at time.Time) error {
	if err := root.Chtimes(path, at, at); err != nil {
		return err
	}
	f, err := root.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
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
