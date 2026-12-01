package jobfiles

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"

	"mycelium/internal/filestore"
)

// CopyInput copies a confined regular source (including a predecessor NAS
// path) to a worker-local stage. Digest-authored inputs verify the declared
// identity. A path-only predecessor is identified by the bytes actually copied.
func CopyInput(ctx context.Context, source *os.File, dest string, expected *Ref) (Ref, error) {
	before, err := source.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !before.Mode().IsRegular() {
		return Ref{}, filestore.ErrIntegrity
	}
	size := before.Size()
	if expected != nil {
		if err := expected.Validate(); err != nil {
			return Ref{}, err
		}
		if size != expected.SizeBytes {
			return Ref{}, filestore.ErrIntegrity
		}
	}
	parent := filepath.Dir(dest)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return Ref{}, err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return Ref{}, err
	}
	defer root.Close()
	f, err := root.OpenFile(filepath.Base(dest), os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return Ref{}, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > size || os.SameFile(info, before) {
		return Ref{}, filestore.ErrIntegrity
	}
	offset := info.Size()
	if expected == nil {
		// Path-only prefixes do not carry an authenticated source identity.
		// Preserve verified resume for a writer with a declared digest.
		if err := f.Truncate(0); err != nil {
			return Ref{}, err
		}
		offset = 0
	}
	if _, err := source.Seek(offset, io.SeekStart); err != nil {
		return Ref{}, err
	}
	ref, err := filestore.ResumeCopy(ctx, io.NewOffsetWriter(f, offset), source, size, io.NewSectionReader(f, 0, offset), offset)
	if err := errors.Join(err, f.Sync()); err != nil {
		return Ref{}, err
	}
	after, err := source.Stat()
	if err != nil {
		return Ref{}, err
	}
	if size != after.Size() || !before.ModTime().Equal(after.ModTime()) || !os.SameFile(before, after) ||
		expected != nil && ref != *expected {
		return Ref{}, filestore.ErrIntegrity
	}
	copied, err := filestore.IdentifyOpen(ctx, f)
	if err != nil || copied != ref {
		return Ref{}, errors.Join(err, filestore.ErrIntegrity)
	}
	return ref, errors.Join(f.Chmod(0600|before.Mode().Perm()&0111), f.Sync(), syncDir(root, "."))
}
