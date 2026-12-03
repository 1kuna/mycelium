package jobfiles

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"

	"mycelium/internal/filestore"
)

// FileRef identifies bytes independently of their name or owner.
type FileRef = filestore.Ref

type Ref = FileRef

var ErrIntegrity = filestore.ErrIntegrity
var errNotRegular = filestore.ErrNotRegular

var (
	OpenRegular = filestore.OpenRegular
	Copy        = filestore.Copy
	ResumeCopy  = filestore.ResumeCopy
)

// WithCopyProgress reports successful reads to the owner of a long copy.
func WithCopyProgress(ctx context.Context, progress func()) context.Context {
	return filestore.WithProgress(ctx, progress)
}

// blobStore keeps blobs directly in Dir. The owner controls directory lifetime,
// admission, and collection. Readers own their returned descriptors.
type blobStore struct{ Dir string }

func (s blobStore) Open(ctx context.Context, ref Ref) (*os.File, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(s.Dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return openVerified(ctx, root, ref.SHA256, ref)
}

func openVerified(ctx context.Context, root *os.Root, name string, ref Ref) (*os.File, error) {
	f, err := OpenRegular(root, name)
	if err != nil {
		return nil, err
	}
	actual, err := Copy(ctx, io.Discard, f, ref.SizeBytes)
	if err == nil && actual != ref {
		err = ErrIntegrity
	}
	if err == nil {
		_, err = f.Seek(0, io.SeekStart)
	}
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return f, nil
}

// Put verifies streamed bytes before publishing them under their digest.
func (s blobStore) Put(ctx context.Context, ref Ref, src io.Reader) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	root, err := os.OpenRoot(s.Dir)
	if err != nil {
		return err
	}
	defer root.Close()
	return put(ctx, root, ref, src)
}

// Import prefers a copy-on-write snapshot when the filesystem supports it.
// reserve accounts for a full copy on filesystems that require one.
func (s blobStore) Import(ctx context.Context, ref Ref, src *os.File, reserve func() (func(), error)) (*os.File, error) {
	if err := ref.Validate(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(s.Dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	name := ".blob-" + rand.Text()
	defer root.Remove(name)
	if cloneFrom(root, name, src) == nil {
		f, err := openVerified(ctx, root, name, ref)
		if err != nil {
			return nil, err
		}
		if err := errors.Join(f.Chmod(0600), f.Sync()); err != nil {
			return nil, errors.Join(err, f.Close())
		}
		if err := publish(ctx, root, name, ref); err != nil {
			return nil, errors.Join(err, f.Close())
		}
		return f, nil
	}
	release, err := reserve()
	if err != nil {
		return nil, err
	}
	defer release()
	if err := put(ctx, root, ref, src); err != nil {
		return nil, err
	}
	return OpenRegular(root, ref.SHA256)
}

// Materialize copies a cached blob into a private destination while verifying
// the bytes that reach it. A miss or corrupt source leaves dest uncreated.
func (s blobStore) Materialize(ctx context.Context, ref Ref, dest string, observe func(io.Reader) io.Reader) (bool, error) {
	if err := ref.Validate(); err != nil {
		return false, err
	}
	root, err := os.OpenRoot(s.Dir)
	if err != nil {
		return false, err
	}
	defer root.Close()
	source, err := OpenRegular(root, ref.SHA256)
	if errors.Is(err, os.ErrNotExist) || errors.Is(err, errNotRegular) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer source.Close()
	info, err := source.Stat()
	if err != nil {
		return false, err
	}
	if info.Size() != ref.SizeBytes {
		return false, nil
	}
	parent := filepath.Dir(dest)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return false, err
	}
	target, err := os.OpenRoot(parent)
	if err != nil {
		return false, err
	}
	defer target.Close()
	var input io.Reader = source
	if observe != nil {
		input = observe(source)
	}
	name, err := stage(ctx, target, ref, input)
	if errors.Is(err, ErrIntegrity) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer target.Remove(name)
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := target.Link(name, filepath.Base(dest)); err != nil {
		return false, err
	}
	if err := target.Remove(name); err != nil {
		return false, err
	}
	return true, syncDir(target, ".")
}

// Verify before renaming so a bad write leaves any existing blob intact.
func put(ctx context.Context, root *os.Root, ref Ref, src io.Reader) error {
	name, err := stage(ctx, root, ref, src)
	if err != nil {
		return err
	}
	defer root.Remove(name)
	return publish(ctx, root, name, ref)
}

func stage(ctx context.Context, root *os.Root, ref Ref, src io.Reader) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	name := ".blob-" + rand.Text()
	tmp, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return "", err
	}
	actual, err := Copy(ctx, tmp, src, ref.SizeBytes)
	if err == nil && actual != ref {
		err = ErrIntegrity
	}
	if err == nil {
		err = tmp.Sync()
	}
	if err = errors.Join(err, tmp.Close()); err != nil {
		return "", errors.Join(err, root.Remove(name))
	}
	return name, nil
}

func publish(ctx context.Context, root *os.Root, name string, ref Ref) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.Rename(name, ref.SHA256); err != nil {
		return err
	}
	return syncDir(root, ".")
}
