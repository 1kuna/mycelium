package bytestore

import (
	"context"
	"errors"
	"io"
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

const (
	blobsDir   = "blobs"
	uploadsDir = "uploads"
	trashDir   = "trash"
)

func Open(root string, now func() time.Time) (*Store, error) {
	s := &Store{Root: root, Now: now}
	for _, dir := range []string{blobsDir, uploadsDir, trashDir} {
		if err := os.MkdirAll(s.path(dir), 0700); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) path(parts ...string) string {
	return filepath.Join(append([]string{s.Root}, parts...)...)
}

func (s *Store) BlobPath(digest string) string { return s.path(blobsDir, digest) }

// durable syncs one of the store's directories.
func (s *Store) durable(dir string) error {
	sync := s.SyncDir
	if sync == nil {
		sync = SyncDir
	}
	return sync(s.path(dir))
}

// SyncBlobs makes placed blobs durable: a retry after a failed sync repeats
// the barrier rather than trusting a visible name.
func (s *Store) SyncBlobs() error { return s.durable(blobsDir) }

// Open returns a stored blob of the expected size. Its name is the digest
// checked when the bytes arrived; a reader that needs proof hashes them.
func (s *Store) Open(ref Ref) (*os.File, error) {
	if ref.Validate() != nil {
		return nil, errBadRef
	}
	f, err := s.OpenAny(ref.SHA256)
	if err != nil {
		return nil, err
	}
	if info, err := f.Stat(); err != nil || info.Size() != ref.SizeBytes {
		f.Close()
		return nil, errors.Join(ErrIntegrity, err)
	}
	return f, nil
}

// OpenAny returns a stored blob of any size, for a reader with only a
// digest. A blob a sweep moved to trash comes back first.
func (s *Store) OpenAny(digest string) (*os.File, error) {
	if !validHash(digest) {
		return nil, errBadRef
	}
	blobs, err := os.OpenRoot(s.path(blobsDir))
	if err != nil {
		return nil, err
	}
	defer blobs.Close()
	for restored := false; ; restored = true {
		f, err := OpenRegular(blobs, digest)
		if restored || !errors.Is(err, os.ErrNotExist) || !s.restore(digest) {
			return f, err
		}
	}
}

// Has reports whether the exact bytes are stored.
func (s *Store) Has(ref Ref) error {
	f, err := s.Open(ref)
	if err == nil {
		f.Close()
	}
	return err
}

// Verify reads a stored blob end to end, for when the disk is in doubt.
func (s *Store) Verify(ctx context.Context, ref Ref) error {
	f, err := s.Open(ref)
	if err != nil {
		return err
	}
	defer f.Close()
	return verifyOpen(ctx, f, ref)
}

// Touch restarts a blob's retention window: someone is about to reference it.
func (s *Store) Touch(digest string) error { return s.stampNow(s.BlobPath(digest)) }

// stampNow sets each file's times to the store's clock, which retention
// reads; a file written or touched later than the cutoff is kept.
func (s *Store) stampNow(files ...string) error {
	at := s.Now()
	var errs []error
	for _, name := range files {
		errs = append(errs, os.Chtimes(name, at, at))
	}
	return errors.Join(errs...)
}

// Put installs streamed bytes under their digest once they match it.
func (s *Store) Put(ctx context.Context, ref Ref, src io.Reader) error {
	if ref.Validate() != nil {
		return errBadRef
	}
	blobs, err := os.OpenRoot(s.path(blobsDir))
	if err != nil {
		return err
	}
	defer blobs.Close()
	if err := install(ctx, blobs, ref.SHA256, ref, src); err != nil {
		return err
	}
	return errors.Join(s.Touch(ref.SHA256), s.durable(blobsDir))
}

// restore moves a swept copy of a blob back from trash.
func (s *Store) restore(digest string) bool {
	copies, _ := filepath.Glob(s.path(trashDir, digest+".*"))
	for _, copy := range copies {
		if os.Rename(copy, s.BlobPath(digest)) == nil {
			return s.durable(blobsDir) == nil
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

// list returns the digest-named regular files of dir; trash names carry a
// suffix after the digest.
func (s *Store) list(dir string) ([]Blob, error) {
	entries, err := os.ReadDir(s.path(dir))
	var blobs []Blob
	for _, entry := range entries {
		digest, _, _ := strings.Cut(entry.Name(), ".")
		if !validHash(digest) || !entry.Type().IsRegular() || dir == blobsDir && digest != entry.Name() {
			continue
		}
		if info, err := entry.Info(); err == nil {
			blobs = append(blobs, Blob{digest, info.Size(), info.ModTime()})
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	return blobs, err
}

// Stored is the bytes of the blobs in the store, from one listing.
func (s *Store) Stored() (uint64, error) {
	blobs, err := s.list(blobsDir)
	return totalSize(blobs), err
}

func totalSize(blobs []Blob) (total uint64) {
	for _, b := range blobs {
		total += uint64(b.Size)
	}
	return total
}

// Pending is the bytes unfinished uploads declared but have not yet written.
func (s *Store) Pending() (uint64, error) {
	uploads, err := s.uploads()
	var pending uint64
	for _, u := range uploads {
		if u.Size > u.Offset {
			pending += uint64(u.Size - u.Offset)
		}
	}
	return pending, err
}

// Sweep frees blobs, unfinished uploads and trash that nothing live references
// and nobody wrote or touched within keep. stored is the bytes of the blobs
// that remain. Retention zero frees nothing.
func (s *Store) Sweep(ctx context.Context, keep time.Duration, live func(digest string) bool) (freed, stored uint64, err error) {
	blobs, err := s.list(blobsDir)
	if err != nil {
		return 0, 0, err
	}
	trash, err := s.list(trashDir)
	if err != nil {
		return 0, 0, err
	}
	stored = totalSize(blobs)
	if keep <= 0 {
		return 0, stored, nil
	}
	cutoff := s.Now().Add(-keep)
	for _, b := range blobs {
		if ctx.Err() != nil {
			return freed, stored, ctx.Err()
		}
		if !b.Modified.After(cutoff) && !live(b.Hash) && s.retire(b, cutoff, live) {
			freed, stored = freed+uint64(b.Size), stored-uint64(b.Size)
		}
	}
	for _, b := range trash { // Left by a sweep interrupted between its steps.
		if live(b.Hash) {
			s.restore(b.Hash)
		} else {
			freed += s.emptyTrash(b)
		}
	}
	uploads, err := s.uploads()
	for _, u := range uploads {
		if !u.Modified.After(cutoff) {
			s.clearUpload(u.Hash)
			freed += uint64(u.Offset)
		}
	}
	return freed, stored, errors.Join(err, s.durable(blobsDir), s.durable(trashDir), s.durable(uploadsDir))
}

// retire moves a blob to trash, then unlinks it unless a reference or a
// touch arrived during the move; in that case it goes back.
func (s *Store) retire(b Blob, cutoff time.Time, live func(string) bool) bool {
	moved := s.path(trashDir, b.Hash+"."+tempName(""))
	if os.Rename(s.BlobPath(b.Hash), moved) != nil {
		return false // Already gone; or the next sweep tries again.
	}
	if info, err := os.Stat(moved); err == nil && !info.ModTime().After(cutoff) && !live(b.Hash) {
		return os.Remove(moved) == nil
	}
	os.Rename(moved, s.BlobPath(b.Hash))
	return false
}

func (s *Store) emptyTrash(b Blob) (freed uint64) {
	copies, _ := filepath.Glob(s.path(trashDir, b.Hash+".*"))
	for _, copy := range copies {
		if os.Remove(copy) == nil {
			freed += uint64(b.Size)
		}
	}
	return freed
}
