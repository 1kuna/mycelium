package bytestore

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Store is the queue's store: blobs/<sha256>, resumable uploads in uploads/
// and, briefly, swept blobs in trash/. Earlier releases use the same layout,
// so a queue that takes over a store or rolls back reads the same files.
type Store struct {
	Root string
	Now  func() time.Time
	// SyncDir makes a directory entry durable. Tests may inject failures.
	SyncDir func(string) error
}

func Open(root string, now func() time.Time) (*Store, error) {
	for _, dir := range []string{"blobs", "uploads", "trash"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0700); err != nil {
			return nil, err
		}
	}
	return &Store{Root: root, Now: now}, nil
}

func (s *Store) BlobPath(hash string) string { return filepath.Join(s.Root, "blobs", hash) }

func (s *Store) sync(dir string) error {
	if s.SyncDir != nil {
		return s.SyncDir(filepath.Join(s.Root, dir))
	}
	return SyncDir(filepath.Join(s.Root, dir))
}

// Open returns a stored blob of the expected size. Its name is the digest
// checked when the bytes arrived; a reader that needs proof hashes them.
func (s *Store) Open(ref Ref) (*os.File, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	f, err := s.open(ref.SHA256)
	if err != nil {
		return nil, err
	}
	if st, err := f.Stat(); err != nil || st.Size() != ref.SizeBytes {
		return nil, errors.Join(ErrIntegrity, err, f.Close())
	}
	return f, nil
}

// OpenAny returns a stored blob of any size, for a reader with only a digest.
func (s *Store) OpenAny(hash string) (*os.File, error) {
	if !validHash(hash) {
		return nil, errors.New("file requires lowercase SHA-256 and nonnegative size")
	}
	return s.open(hash)
}

func (s *Store) open(hash string) (*os.File, error) {
	root, err := os.OpenRoot(filepath.Join(s.Root, "blobs"))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := OpenRegular(root, hash)
	if errors.Is(err, os.ErrNotExist) && s.restore(hash) {
		f, err = OpenRegular(root, hash)
	}
	return f, err
}

// Has reports whether the exact bytes are stored.
func (s *Store) Has(ref Ref) error {
	f, err := s.Open(ref)
	if err != nil {
		return err
	}
	return f.Close()
}

// Verify reads a stored blob end to end, for when the disk is in doubt.
func (s *Store) Verify(ctx context.Context, ref Ref) error {
	f, err := s.Open(ref)
	if err != nil {
		return err
	}
	return errors.Join(verifyOpen(ctx, f, ref), f.Close())
}

// Touch restarts a blob's retention window: someone is about to reference it.
func (s *Store) Touch(hash string) error {
	now := s.Now()
	return os.Chtimes(s.BlobPath(hash), now, now)
}

// Put installs streamed bytes under their digest once they match it.
func (s *Store) Put(ctx context.Context, ref Ref, src io.Reader) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	root, err := os.OpenRoot(filepath.Join(s.Root, "blobs"))
	if err != nil {
		return err
	}
	defer root.Close()
	tmp, err := stage(ctx, root, ref, src)
	if err != nil {
		return err
	}
	defer root.Remove(tmp)
	if err := root.Rename(tmp, ref.SHA256); err != nil {
		return err
	}
	return errors.Join(s.Touch(ref.SHA256), s.sync("blobs"))
}

// restore returns a blob a sweep moved to trash while someone referenced it.
func (s *Store) restore(hash string) bool {
	entries, _ := filepath.Glob(filepath.Join(s.Root, "trash", hash+".*"))
	for _, entry := range entries {
		if os.Rename(entry, s.BlobPath(hash)) == nil {
			return s.sync("blobs") == nil
		}
	}
	return false
}

// Blob is one stored file as the sweep sees it.
type Blob struct {
	Hash     string
	Size     int64
	Modified time.Time
}

func (s *Store) walk(dir string) ([]Blob, error) {
	entries, err := os.ReadDir(filepath.Join(s.Root, dir))
	if err != nil {
		return nil, err
	}
	var blobs []Blob
	for _, entry := range entries {
		hash, _, _ := strings.Cut(entry.Name(), ".")
		if !entry.Type().IsRegular() || !validHash(hash) || dir == "blobs" && hash != entry.Name() {
			continue
		}
		info, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		blobs = append(blobs, Blob{hash, info.Size(), info.ModTime()})
	}
	return blobs, nil
}

// Stored is the bytes of the blobs in the store, from one walk.
func (s *Store) Stored() (stored uint64, err error) {
	blobs, err := s.walk("blobs")
	for _, b := range blobs {
		stored += uint64(b.Size)
	}
	return stored, err
}

// Pending is the bytes unfinished uploads declared but have not yet written.
func (s *Store) Pending() (pending uint64, err error) {
	uploads, err := s.uploads()
	for _, u := range uploads {
		pending += uint64(max(0, u.Size-u.Offset))
	}
	return pending, err
}

// Sweep frees blobs, unfinished uploads and trash that nothing live references
// and nobody wrote or touched within keep. A blob moves to trash first and
// returns if a reference or touch arrived meanwhile; live is asked again for
// each candidate, so a reference committed during the sweep keeps its bytes.
// stored is the bytes of the blobs that remain. Retention zero frees nothing.
func (s *Store) Sweep(ctx context.Context, keep time.Duration, live func(hash string) bool) (freed, stored uint64, err error) {
	blobs, err := s.walk("blobs")
	trash, trashErr := s.walk("trash")
	if err = errors.Join(err, trashErr); err != nil {
		return 0, 0, err
	}
	for _, b := range blobs {
		stored += uint64(b.Size)
	}
	if keep <= 0 {
		return 0, stored, nil
	}
	cutoff := s.Now().Add(-keep)
	for _, b := range blobs {
		if err := ctx.Err(); err != nil {
			return freed, stored, err
		}
		if b.Modified.After(cutoff) || live(b.Hash) {
			continue
		}
		gone := filepath.Join(s.Root, "trash", b.Hash+"."+rand.Text())
		if os.Rename(s.BlobPath(b.Hash), gone) != nil {
			continue // Already gone, or the next sweep tries again.
		}
		if st, err := os.Stat(gone); err != nil || st.ModTime().After(cutoff) || live(b.Hash) {
			_ = os.Rename(gone, s.BlobPath(b.Hash))
		} else if os.Remove(gone) == nil {
			freed += uint64(b.Size)
			stored -= uint64(b.Size)
		}
	}
	// A previous sweep interrupted between its two steps.
	for _, b := range trash {
		if live(b.Hash) {
			s.restore(b.Hash)
			continue
		}
		matches, _ := filepath.Glob(filepath.Join(s.Root, "trash", b.Hash+".*"))
		for _, m := range matches {
			if os.Remove(m) == nil {
				freed += uint64(b.Size)
			}
		}
	}
	uploads, err := s.uploads()
	for _, u := range uploads {
		if !u.Modified.After(cutoff) {
			s.clearUpload(u.Hash)
			freed += uint64(u.Offset)
		}
	}
	return freed, stored, errors.Join(err, s.sync("blobs"), s.sync("trash"), s.sync("uploads"))
}
