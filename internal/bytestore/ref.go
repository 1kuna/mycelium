// Package bytestore keeps job files by content. A FileRef names bytes by
// SHA-256 and size; every write lands under a temporary name and appears
// under its final name only after its bytes match. The queue store, worker
// caches, staged inputs, results and checkpoint generations all install
// through the same code.
package bytestore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"os"
	"path"
	"path/filepath"
	"strings"
	"syscall"
)

// FileRef identifies bytes independently of their name or owner. The names
// FileRef and FileManifest are part of the published wire schemas.
type FileRef struct {
	SHA256    string `json:"sha256" yaml:"sha256"`
	SizeBytes int64  `json:"size_bytes" yaml:"size_bytes"`
}

type Ref = FileRef

// FileManifest names the files of one input set, result or save.
type FileManifest map[string]FileRef

type Manifest = FileManifest

var (
	ErrIntegrity  = errors.New("file does not match its SHA-256 and size")
	ErrNotRegular = errors.New("file must be regular")
)

func (r FileRef) Validate() error {
	if len(r.SHA256) != 2*sha256.Size || strings.ToLower(r.SHA256) != r.SHA256 || r.SizeBytes < 0 {
		return errors.New("file requires lowercase SHA-256 and nonnegative size")
	}
	if _, err := hex.DecodeString(r.SHA256); err != nil {
		return errors.New("file requires lowercase SHA-256 and nonnegative size")
	}
	return nil
}

func validHash(hash string) bool { return Ref{SHA256: hash}.Validate() == nil }

// RefOf identifies bytes held in memory.
func RefOf(data []byte) Ref {
	sum := sha256.Sum256(data)
	return Ref{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
}

// validName is a clean relative slash path that names the same file everywhere.
func validName(name string) bool {
	return name != "" && name != "." && name != ".." && !path.IsAbs(name) && path.Clean(name) == name &&
		!strings.HasPrefix(name, "../") && !strings.ContainsAny(name, "\\\x00:")
}

// PortablePath is a manifest name that is also safe on a command line.
func PortablePath(name string) bool {
	return validName(filepath.ToSlash(name)) && filepath.Clean(name) == name && !strings.ContainsAny(name, "\r\n")
}

// ValidateManifest checks names, case-insensitive file/directory collisions
// and the total size without touching the filesystem.
func ValidateManifest(files Manifest) (int64, error) {
	seen, dirs := map[string]bool{}, map[string]bool{}
	var size int64
	for name, ref := range files {
		if !validName(name) {
			return 0, errors.New("file manifest requires clean relative names")
		}
		if err := ref.Validate(); err != nil {
			return 0, err
		}
		if ref.SizeBytes > math.MaxInt64-size {
			return 0, errors.New("file manifest size exceeds representable size")
		}
		size += ref.SizeBytes
		key := strings.ToLower(name)
		if seen[key] || dirs[key] {
			return 0, errors.New("file manifest names collide")
		}
		seen[key] = true
		for dir := path.Dir(key); dir != "." && !dirs[dir]; dir = path.Dir(dir) {
			if seen[dir] {
				return 0, errors.New("file manifest file and directory names collide")
			}
			dirs[dir] = true
		}
	}
	return size, nil
}

func (m FileManifest) Validate() error {
	_, err := ValidateManifest(m)
	return err
}

// OpenRegular opens a regular file below root without following a symlink
// anywhere in its path, and refuses a file replaced while it was opened.
func OpenRegular(root *os.Root, name string) (*os.File, error) {
	if !filepath.IsLocal(name) || name == "." || filepath.Clean(name) != name {
		return nil, errors.New("file requires a clean relative name")
	}
	for dir := filepath.Dir(name); dir != "."; dir = filepath.Dir(dir) {
		if st, err := root.Lstat(dir); err != nil {
			return nil, err
		} else if !st.IsDir() {
			return nil, errors.New("file ancestor is not a directory")
		}
	}
	before, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, ErrNotRegular
	}
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	if after, err := f.Stat(); err != nil || !os.SameFile(before, after) || before.Size() != after.Size() {
		return nil, errors.Join(errors.New("file changed while opening"), err, f.Close())
	}
	return f, nil
}

// openPath opens a regular file whose parent directory may be a symlink.
func openPath(name string) (*os.File, error) {
	dir, err := filepath.EvalSymlinks(filepath.Dir(name))
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return OpenRegular(root, filepath.Base(name))
}

// Copy hashes exactly size bytes from src into dst. It reads at most one byte
// past size, to prove the source ends there, and never writes that byte.
func Copy(ctx context.Context, dst io.Writer, src io.Reader, size int64) (Ref, error) {
	return ResumeCopy(ctx, dst, src, size, nil, 0)
}

// ResumeCopy hashes a retained prefix of offset bytes together with the rest
// read from src. The caller positions src and dst at offset.
func ResumeCopy(ctx context.Context, dst io.Writer, src io.Reader, size int64, prefix io.Reader, offset int64) (Ref, error) {
	if offset < 0 || offset > size || offset > 0 && prefix == nil {
		return Ref{}, ErrIntegrity
	}
	h := sha256.New()
	if _, err := io.CopyN(h, reader{ctx, prefix}, offset); err != nil {
		return Ref{}, err
	}
	in := reader{ctx, src}
	n, err := io.Copy(io.MultiWriter(dst, h), io.LimitReader(in, size-offset))
	if err != nil {
		return Ref{}, err
	}
	if n != size-offset {
		return Ref{}, errors.Join(ErrIntegrity, io.ErrUnexpectedEOF)
	}
	if _, err := io.ReadFull(in, make([]byte, 1)); err != io.EOF {
		if err == nil {
			err = ErrIntegrity
		}
		return Ref{}, err
	}
	return Ref{SHA256: hex.EncodeToString(h.Sum(nil)), SizeBytes: size}, ctx.Err()
}

// Identify hashes an open regular file from its start.
func Identify(ctx context.Context, f *os.File) (Ref, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return Ref{}, err
	}
	st, err := f.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !st.Mode().IsRegular() {
		return Ref{}, ErrNotRegular
	}
	return Copy(ctx, io.Discard, f, st.Size())
}

// IdentifyPath hashes a regular file; its parent may be a symlink.
func IdentifyPath(ctx context.Context, name string) (Ref, error) {
	if err := ctx.Err(); err != nil {
		return Ref{}, err
	}
	f, err := openPath(name)
	if err != nil {
		return Ref{}, err
	}
	defer f.Close()
	return Identify(ctx, f)
}

// VerifyPath checks that a regular file holds exactly ref.
func VerifyPath(ctx context.Context, name string, ref Ref) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	f, err := openPath(name)
	if err != nil {
		return err
	}
	defer f.Close()
	return verifyOpen(ctx, f, ref)
}

func verifyOpen(ctx context.Context, f *os.File, ref Ref) error {
	if st, err := f.Stat(); err != nil || st.Size() != ref.SizeBytes {
		return errors.Join(ErrIntegrity, err)
	}
	actual, err := Copy(ctx, io.Discard, f, ref.SizeBytes)
	if err == nil && actual != ref {
		err = ErrIntegrity
	}
	return err
}

// FreezePath copies an identified file to a new private path, verifying the
// bytes it writes. A failed copy leaves no destination.
func FreezePath(ctx context.Context, name, dest string, ref Ref) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	in, err := openPath(name)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if err := errors.Join(copyExact(ctx, out, in, ref), out.Sync(), out.Close()); err != nil {
		return errors.Join(err, os.Remove(dest))
	}
	return nil
}

func copyExact(ctx context.Context, dst io.Writer, src io.Reader, ref Ref) error {
	actual, err := Copy(ctx, dst, src, ref.SizeBytes)
	if err == nil && actual != ref {
		err = ErrIntegrity
	}
	return err
}

type progressKey struct{}

// WithProgress reports each successful read of a long copy to its owner.
func WithProgress(ctx context.Context, progress func()) context.Context {
	return context.WithValue(ctx, progressKey{}, progress)
}

// reader stops at cancellation and reports progress between reads.
type reader struct {
	ctx context.Context
	src io.Reader
}

func (r reader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.src.Read(p)
	if progress, ok := r.ctx.Value(progressKey{}).(func()); ok && n > 0 && progress != nil {
		progress()
	}
	return n, err
}
