package bytestore

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// Blobs is a worker directory of files named by their SHA-256. Its owner
// controls admission and collection; readers own the files they open.
type Blobs struct{ Dir string }

// Open returns the blob after hashing it, positioned at its start.
func (b Blobs) Open(ctx context.Context, ref Ref) (*os.File, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(b.Dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	f, err := OpenRegular(root, ref.SHA256)
	if err != nil {
		return nil, err
	}
	if err := verifyOpen(ctx, f, ref); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// Import installs src as a blob, by copy-on-write clone when the volume
// supports one. reserve accounts for a full copy when it does not.
func (b Blobs) Import(ctx context.Context, ref Ref, src *os.File, reserve func() (func(), error)) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	root, err := os.OpenRoot(b.Dir)
	if err != nil {
		return err
	}
	defer root.Close()
	if tmp := ".blob-" + rand.Text(); clone != nil && clone(root, tmp, src) == nil {
		defer root.Remove(tmp)
		f, err := OpenRegular(root, tmp)
		if err != nil {
			return err
		}
		err = errors.Join(verifyOpen(ctx, f, ref), f.Chmod(0600), f.Sync(), f.Close())
		if err == nil {
			err = root.Rename(tmp, ref.SHA256)
		}
		if err != nil {
			return err
		}
		return syncDir(root, ".")
	}
	release, err := reserve()
	if err != nil {
		return err
	}
	defer release()
	if _, err := src.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return install(ctx, root, ref.SHA256, ref, src)
}

// Materialize copies a blob to a private destination, verifying the bytes
// that reach it. A missing or damaged blob is a miss and creates nothing.
func (b Blobs) Materialize(ctx context.Context, ref Ref, dest string) (bool, error) {
	if err := ref.Validate(); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(b.Dir)
	if err != nil {
		return false, err
	}
	defer root.Close()
	src, err := OpenRegular(root, ref.SHA256)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, ErrNotRegular) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer src.Close()
	if st, err := src.Stat(); err != nil || st.Size() != ref.SizeBytes {
		return false, err
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return false, err
	}
	target, err := os.OpenRoot(filepath.Dir(dest))
	if err != nil {
		return false, err
	}
	defer target.Close()
	tmp, err := stage(ctx, target, ref, src)
	if errors.Is(err, ErrIntegrity) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer target.Remove(tmp)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := target.Link(tmp, filepath.Base(dest)); err != nil {
		return false, err
	}
	return true, errors.Join(target.Remove(tmp), syncDir(target, "."))
}
