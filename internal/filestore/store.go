package filestore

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

// Store keeps blobs/<sha256>, resumable uploads in uploads/ and, briefly,
// swept blobs in trash/ — the layout earlier releases wrote, so a queue that
// takes over a store or rolls back reads the same files.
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

func (s *Store) syncDir(dir string) error {
	if s.SyncDir != nil {
		return s.SyncDir(filepath.Join(s.Root, dir))
	}
	return SyncDir(filepath.Join(s.Root, dir))
}

// SyncDir makes a directory's entries durable.
func SyncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// Open returns a stored blob of the expected size. Its name is its digest,
// checked when the bytes arrived; readers that need proof hash what they read.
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

// OpenAny returns a stored blob whatever its size, for a reader that knows
// only the digest.
func (s *Store) OpenAny(hash string) (*os.File, error) {
	if err := (Ref{SHA256: hash}).Validate(); err != nil {
		return nil, err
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

// Touch restarts a blob's retention window: someone is about to reference it.
func (s *Store) Touch(hash string) error {
	now := s.Now()
	return os.Chtimes(s.BlobPath(hash), now, now)
}

// Put verifies streamed bytes before they appear under their digest.
func (s *Store) Put(ctx context.Context, ref Ref, src io.Reader) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	dir := filepath.Join(s.Root, "blobs")
	tmp, err := os.CreateTemp(dir, ".blob-")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	actual, err := Copy(ctx, tmp, src, ref.SizeBytes)
	if err == nil && actual != ref {
		err = ErrIntegrity
	}
	if err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), s.BlobPath(ref.SHA256)); err != nil {
		return err
	}
	return errors.Join(s.Touch(ref.SHA256), s.syncDir("blobs"))
}

// restore returns a blob that a sweep (this release's or the previous one's)
// moved to trash while someone referenced it again.
func (s *Store) restore(hash string) bool {
	entries, err := filepath.Glob(filepath.Join(s.Root, "trash", hash+".*"))
	if err != nil {
		return false
	}
	for _, entry := range entries {
		if os.Rename(entry, s.BlobPath(hash)) == nil {
			return s.syncDir("blobs") == nil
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

// Usage walks the store: the bytes of stored blobs, and the declared bytes
// of unfinished uploads, which their writers will still add.
func (s *Store) Usage() (stored, pending uint64, err error) {
	err = s.walk("blobs", func(b Blob) { stored += uint64(b.Size) })
	if err != nil {
		return 0, 0, err
	}
	uploads, err := s.uploads()
	for _, u := range uploads {
		pending += uint64(max(0, u.Size-u.Offset))
	}
	return stored, pending, err
}

func (s *Store) walk(dir string, visit func(Blob)) error {
	entries, err := os.ReadDir(filepath.Join(s.Root, dir))
	if err != nil {
		return err
	}
	for _, entry := range entries {
		hash, _, _ := strings.Cut(entry.Name(), ".")
		if !entry.Type().IsRegular() || (Ref{SHA256: hash}).Validate() != nil || dir == "blobs" && hash != entry.Name() {
			continue
		}
		info, err := entry.Info()
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		visit(Blob{Hash: hash, Size: info.Size(), Modified: info.ModTime()})
	}
	return nil
}

// Sweep frees what retention allows: blobs, unfinished uploads and trash that
// nothing live references and that nobody wrote or touched within keep. A
// blob goes to trash first, and comes back if a reference or a touch arrived
// while it moved; only then is it unlinked. live is asked again for each
// candidate, so a reference committed during the sweep keeps its bytes.
func (s *Store) Sweep(ctx context.Context, keep time.Duration, live func(hash string) bool) (freed uint64, err error) {
	if keep <= 0 {
		return 0, nil // Retention zero keeps every file until it is referenced and released.
	}
	cutoff := s.Now().Add(-keep)
	var blobs, trash []Blob
	if err := errors.Join(s.walk("blobs", func(b Blob) { blobs = append(blobs, b) }),
		s.walk("trash", func(b Blob) { trash = append(trash, b) })); err != nil {
		return 0, err
	}
	for _, b := range blobs {
		if ctx.Err() != nil {
			return freed, ctx.Err()
		}
		if b.Modified.After(cutoff) || live(b.Hash) {
			continue
		}
		gone := filepath.Join(s.Root, "trash", b.Hash+"."+rand.Text())
		if err := os.Rename(s.BlobPath(b.Hash), gone); err != nil {
			continue // Already gone, or the next sweep tries again.
		}
		if st, err := os.Stat(gone); err != nil || st.ModTime().After(cutoff) || live(b.Hash) {
			_ = os.Rename(gone, s.BlobPath(b.Hash))
			continue
		}
		if os.Remove(gone) == nil {
			freed += uint64(b.Size)
		}
	}
	// A previous sweep or release interrupted between its two steps.
	for _, b := range trash {
		if !live(b.Hash) {
			matches, _ := filepath.Glob(filepath.Join(s.Root, "trash", b.Hash+".*"))
			for _, m := range matches {
				if os.Remove(m) == nil {
					freed += uint64(b.Size)
				}
			}
		} else {
			s.restore(b.Hash)
		}
	}
	uploads, err := s.uploads()
	for _, u := range uploads {
		if !u.Modified.After(cutoff) {
			s.clearUpload(u.Hash)
			freed += uint64(u.Offset)
		}
	}
	return freed, errors.Join(err, s.syncDir("blobs"), s.syncDir("trash"), s.syncDir("uploads"))
}
