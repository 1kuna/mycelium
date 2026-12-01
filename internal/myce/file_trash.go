package myce

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strings"

	"mycelium/internal/jobfiles"
)

// Job-file collection never unlinks a live blob path (#1176, #2117). It moves
// blobs/<digest> to a unique trash name, checks the committed state, and then
// purges that name or restores the bytes. A move that stalls and lands late
// can only hide bytes: readers and the next pass restore a referenced blob. A
// late purge can only hit its own never-reused name.
//
// Restores copy the bytes into a new file and never rename an entry back. On
// SMB a pending delete follows the open file, not the path, so a late purge
// could otherwise follow a renamed entry back into blobs.

func (s *FileStore) trashDir() string { return filepath.Join(s.root, "trash") }

func (s *FileStore) trashBlob(hash string) (string, error) {
	entry := filepath.Join(s.trashDir(), hash+"."+ID())
	if s.beforeTrash != nil {
		s.beforeTrash(entry)
	}
	defer s.changed(hash)
	return entry, os.Rename(s.blob(FileRef{SHA256: hash}), entry)
}

// trashEntries maps each entry path to its digest.
func (s *FileStore) trashEntries() (map[string]string, error) {
	entries, err := os.ReadDir(s.trashDir())
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, entry := range entries {
		hash, _, ok := strings.Cut(entry.Name(), ".")
		if ok && (FileRef{SHA256: hash}).validate() == nil {
			out[filepath.Join(s.trashDir(), entry.Name())] = hash
		}
	}
	return out, nil
}

// Readers restore an interrupted move's bytes before opening a committed blob.
func (s *FileStore) restoreMissing(hash string) {
	if _, err := os.Lstat(s.blob(FileRef{SHA256: hash})); errors.Is(err, os.ErrNotExist) {
		if err := s.restoreBlob(context.Background(), hash); err != nil && !errors.Is(err, os.ErrNotExist) {
			log.Printf("file restore failed hash=%s error=%q", hash, err)
		}
	}
}

func (s *FileStore) restoreBlob(ctx context.Context, hash string) error {
	err := (jobfiles.Store{Dir: s.root}).Restore(ctx, hash)
	if err == nil {
		s.changed(hash)
	}
	return err
}

func (s *FileStore) verify(ctx context.Context, ref FileRef) error {
	err := verifyFile(ctx, s.blob(ref), ref)
	if errors.Is(err, os.ErrNotExist) && s.restoreBlob(ctx, ref.SHA256) == nil {
		err = verifyFile(ctx, s.blob(ref), ref)
	}
	return err
}
