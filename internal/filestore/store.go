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
		return nil, errors.New("file must be regular")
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
	if size < 0 {
		return Ref{}, ErrIntegrity
	}
	h := sha256.New()
	reader := cancelReader{ctx, src}
	n, err := io.Copy(io.MultiWriter(dst, h), io.LimitReader(reader, size))
	if err != nil {
		return Ref{}, err
	}
	if n != size {
		return Ref{}, ErrIntegrity
	}
	var next [1]byte
	if _, err := io.ReadFull(reader, next[:]); err != io.EOF {
		if err == nil {
			err = ErrIntegrity
		}
		return Ref{}, err
	}
	return Ref{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: n}, ctx.Err()
}

type cancelReader struct {
	ctx context.Context
	src io.Reader
}

func (r cancelReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.src.Read(p)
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

// Verify before renaming so a bad write leaves any existing blob intact.
func put(ctx context.Context, root *os.Root, ref Ref, src io.Reader) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	name := ".blob-" + rand.Text()
	tmp, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer root.Remove(name)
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
	return publish(ctx, root, name, ref)
}

func publish(ctx context.Context, root *os.Root, name string, ref Ref) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := root.Rename(name, ref.SHA256); err != nil {
		return err
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}
