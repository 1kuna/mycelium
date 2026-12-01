// Package filestore publishes and opens immutable, content-addressed files.
package filestore

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

// Ref identifies bytes independently of their name or owner.
type Ref struct {
	SHA256    string `json:"sha256" yaml:"sha256"`
	SizeBytes int64  `json:"size_bytes" yaml:"size_bytes"`
}

var ErrIntegrity = errors.New("file does not match its SHA-256 and size")
var errNotRegular = errors.New("file must be regular")

func (r Ref) Validate() error {
	hash, err := hex.DecodeString(r.SHA256)
	if err != nil || len(hash) != sha256.Size || r.SHA256 != strings.ToLower(r.SHA256) || r.SizeBytes < 0 {
		return errors.New("file requires lowercase SHA-256 and nonnegative size")
	}
	return nil
}

// OpenRegular opens a regular file below a trusted root without following
// symlinks in its path. The inode check also rejects a concurrent replacement.
func OpenRegular(root *os.Root, name string) (*os.File, error) {
	if !filepath.IsLocal(name) || name == "." || filepath.Clean(name) != name {
		return nil, errors.New("file requires a clean relative name")
	}
	for parent := filepath.Dir(name); parent != "."; parent = filepath.Dir(parent) {
		st, err := root.Lstat(parent)
		if err != nil {
			return nil, err
		}
		if !st.IsDir() {
			return nil, errors.New("file ancestor is not a directory")
		}
	}
	st, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, errNotRegular
	}
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err != nil || !os.SameFile(st, opened) || st.Size() != opened.Size() {
		return nil, errors.Join(errors.New("file changed while opening"), err, f.Close())
	}
	return f, nil
}

// Copy hashes the bytes it writes and checks cancellation between reads. It
// reads at most one byte beyond size and never writes that byte.
func Copy(ctx context.Context, dst io.Writer, src io.Reader, size int64) (Ref, error) {
	return ResumeCopy(ctx, dst, src, size, nil, 0)
}

// ResumeCopy verifies the retained prefix together with the new bytes. The
// caller positions src and dst at offset and supplies a reader at prefix zero.
func ResumeCopy(ctx context.Context, dst io.Writer, src io.Reader, size int64, prefix io.Reader, offset int64, buffers ...[]byte) (Ref, error) {
	if offset < 0 || offset > size || offset > 0 && prefix == nil {
		return Ref{}, ErrIntegrity
	}
	h := sha256.New()
	if offset > 0 {
		if _, err := io.CopyN(h, cancelReader{ctx, prefix}, offset); err != nil {
			return Ref{}, err
		}
	}
	remaining := size - offset
	reader := cancelReader{ctx, src}
	var buf []byte
	if len(buffers) != 0 && len(buffers[0]) != 0 {
		buf = buffers[0]
	}
	n, err := io.CopyBuffer(io.MultiWriter(dst, h), io.LimitReader(reader, remaining), buf)
	if err != nil {
		return Ref{}, err
	}
	if n != remaining {
		return Ref{}, errors.Join(ErrIntegrity, io.ErrUnexpectedEOF)
	}
	var next [1]byte
	if _, err := io.ReadFull(reader, next[:]); err != io.EOF {
		if err == nil {
			err = ErrIntegrity
		}
		return Ref{}, err
	}
	return Ref{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: size}, ctx.Err()
}

type cancelReader struct {
	ctx context.Context
	src io.Reader
}

type copyProgressKey struct{}

// WithCopyProgress reports successful reads to the owner of a long copy or
// verification. Its existing context still controls cancellation.
func WithCopyProgress(ctx context.Context, progress func()) context.Context {
	return context.WithValue(ctx, copyProgressKey{}, progress)
}

func (r cancelReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.src.Read(p)
	if n > 0 {
		if progress, ok := r.ctx.Value(copyProgressKey{}).(func()); ok {
			progress()
		}
	}
	return n, err
}

// Store keeps blobs directly in Dir. The owner controls directory lifetime,
// admission, and collection. Readers own their returned descriptors.
type Store struct{ Dir string }

func (s Store) Open(ctx context.Context, ref Ref) (*os.File, error) {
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
func (s Store) Put(ctx context.Context, ref Ref, src io.Reader) error {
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
func (s Store) Import(ctx context.Context, ref Ref, src *os.File, reserve func() (func(), error)) (*os.File, error) {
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
func (s Store) Materialize(ctx context.Context, ref Ref, dest string, observe func(io.Reader) io.Reader) (bool, error) {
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
	return true, syncDirectory(target)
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
	return syncDirectory(root)
}

func syncDirectory(root *os.Root) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
