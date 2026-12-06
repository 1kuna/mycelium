// Package bytestore keeps job files by content. A FileRef names bytes by
// SHA-256 and size; every write lands under a temporary name and appears
// under its final name only after its bytes match. The queue store, worker
// caches, staged inputs, results and checkpoint generations all install
// through the same code.
package bytestore

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"io"
	"io/fs"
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
	errBadRef     = errors.New("file requires lowercase SHA-256 and nonnegative size")
)

func validHash(digest string) bool {
	return len(digest) == 2*sha256.Size && strings.Trim(digest, "0123456789abcdef") == ""
}

func (r FileRef) Validate() error {
	if r.SizeBytes < 0 || !validHash(r.SHA256) {
		return errBadRef
	}
	return nil
}

// RefOf identifies bytes held in memory.
func RefOf(data []byte) Ref {
	return Ref{fmt.Sprintf("%x", sha256.Sum256(data)), int64(len(data))}
}

func sumRef(h hash.Hash, size int64) Ref { return Ref{fmt.Sprintf("%x", h.Sum(nil)), size} }

// validName is a slash path naming the same file on every worker: relative,
// clean, with no element "." or "..", and no backslash, NUL or colon.
func validName(name string) bool {
	return name != "." && fs.ValidPath(name) && !strings.ContainsAny(name, "\\\x00:")
}

// PortablePath is a manifest name that is also safe on a command line.
func PortablePath(name string) bool {
	return validName(filepath.ToSlash(name)) && filepath.Clean(name) == name && !strings.ContainsAny(name, "\r\n")
}

// ValidateManifest checks names, case-insensitive file/directory collisions
// and the total size without touching the filesystem.
func ValidateManifest(files Manifest) (int64, error) { return files.total() }

// Validate is ValidateManifest without the total.
func (m FileManifest) Validate() error {
	if _, err := m.total(); err != nil {
		return err
	}
	return nil
}

func (files FileManifest) total() (int64, error) {
	kinds := map[string]byte{} // 'f' file, 'd' directory, by folded name
	var total int64
	for name, ref := range files {
		switch {
		case !validName(name):
			return 0, errors.New("file manifest requires clean relative names")
		case ref.Validate() != nil:
			return 0, errBadRef
		case ref.SizeBytes > math.MaxInt64-total:
			return 0, errors.New("file manifest size exceeds representable size")
		}
		total += ref.SizeBytes
		folded := strings.ToLower(name)
		if kinds[folded] != 0 {
			return 0, errors.New("file manifest names collide")
		}
		kinds[folded] = 'f'
		for dir := path.Dir(folded); dir != "."; dir = path.Dir(dir) {
			if kinds[dir] == 'f' {
				return 0, errors.New("file manifest file and directory names collide")
			}
			kinds[dir] = 'd'
		}
	}
	return total, nil
}

// OpenRegular opens a regular file below root without following a symlink
// anywhere in its path, and refuses a file replaced while it was opened.
func OpenRegular(root *os.Root, name string) (*os.File, error) {
	if name == "." || !filepath.IsLocal(name) || filepath.Clean(name) != name {
		return nil, errors.New("file requires a clean relative name")
	}
	parts := strings.Split(name, string(filepath.Separator))
	for i := 1; i < len(parts); i++ {
		info, err := root.Lstat(filepath.Join(parts[:i]...))
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, errors.New("file ancestor is not a directory")
		}
	}
	seen, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !seen.Mode().IsRegular() {
		return nil, ErrNotRegular
	}
	f, err := root.OpenFile(name, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	opened, err := f.Stat()
	if err == nil && (!os.SameFile(seen, opened) || seen.Size() != opened.Size()) {
		err = errors.New("file changed while opening")
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// OpenPath opens a regular file, not a symlink; its parent may be one.
func OpenPath(name string) (*os.File, error) {
	parent, err := filepath.EvalSymlinks(filepath.Dir(name))
	if err != nil {
		return nil, err
	}
	dir, err := os.OpenRoot(parent)
	if err != nil {
		return nil, err
	}
	f, err := OpenRegular(dir, filepath.Base(name))
	dir.Close()
	return f, err
}

// Copy hashes exactly size bytes from src into dst. It reads one byte past
// size to prove the source ends there, and never writes that byte.
func Copy(ctx context.Context, dst io.Writer, src io.Reader, size int64) (Ref, error) {
	h := sha256.New()
	if err := hashThrough(ctx, h, dst, src, size); err != nil {
		return Ref{}, err
	}
	return sumRef(h, size), ctx.Err()
}

// ResumeCopy is Copy for a destination that already holds offset bytes,
// which prefix supplies again for hashing. src and dst start at offset.
func ResumeCopy(ctx context.Context, dst io.Writer, src io.Reader, size int64, prefix io.Reader, offset int64) (Ref, error) {
	if offset < 0 || offset > size || offset > 0 && prefix == nil {
		return Ref{}, ErrIntegrity
	}
	h := sha256.New()
	if offset > 0 {
		if _, err := io.CopyN(h, reader{ctx, prefix}, offset); err != nil {
			return Ref{}, err
		}
	}
	if err := hashThrough(ctx, h, dst, src, size-offset); err != nil {
		return Ref{}, err
	}
	return sumRef(h, size), ctx.Err()
}

// hashThrough writes exactly n bytes of src to dst and h, then requires EOF.
func hashThrough(ctx context.Context, h hash.Hash, dst io.Writer, src io.Reader, n int64) error {
	in := reader{ctx, src}
	copied, err := io.CopyN(io.MultiWriter(dst, h), in, n)
	switch {
	case err == io.EOF:
		return errors.Join(ErrIntegrity, io.ErrUnexpectedEOF)
	case err != nil:
		return err
	case copied != n:
		return ErrIntegrity
	}
	switch _, err := io.ReadFull(in, make([]byte, 1)); err {
	case io.EOF:
		return nil
	case nil:
		return ErrIntegrity
	default:
		return err
	}
}

// Identify hashes an open regular file from its start, leaving its offset.
func Identify(ctx context.Context, f *os.File) (Ref, error) {
	info, err := f.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !info.Mode().IsRegular() {
		return Ref{}, ErrNotRegular
	}
	return Copy(ctx, io.Discard, io.NewSectionReader(f, 0, math.MaxInt64), info.Size())
}

// IdentifyPath hashes a regular file; its parent may be a symlink.
func IdentifyPath(ctx context.Context, name string) (Ref, error) {
	if ctx.Err() != nil {
		return Ref{}, ctx.Err()
	}
	f, err := OpenPath(name)
	if err != nil {
		return Ref{}, err
	}
	ref, err := Identify(ctx, f)
	f.Close()
	return ref, err
}

// VerifyPath checks that a regular file holds exactly ref.
func VerifyPath(ctx context.Context, name string, ref Ref) error {
	if err := ref.Validate(); err != nil {
		return err
	}
	f, err := OpenPath(name)
	if err != nil {
		return err
	}
	defer f.Close()
	return verifyOpen(ctx, f, ref)
}

// verifyOpen hashes an open file from its start against ref.
func verifyOpen(ctx context.Context, f *os.File, ref Ref) error {
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() != ref.SizeBytes {
		return ErrIntegrity
	}
	return copyExact(ctx, io.Discard, io.NewSectionReader(f, 0, math.MaxInt64), ref)
}

// FreezePath copies an identified file to a new private path, verifying the
// bytes it writes. A failed copy leaves no destination.
func FreezePath(ctx context.Context, name, dest string, ref Ref) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	in, err := OpenPath(name)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = copyExact(ctx, out, in, ref)
	if err == nil {
		err = out.Sync()
	}
	if err = errors.Join(err, out.Close()); err != nil {
		os.Remove(dest)
	}
	return err
}

// copyExact copies src to dst and fails unless the bytes are ref.
func copyExact(ctx context.Context, dst io.Writer, src io.Reader, ref Ref) error {
	got, err := Copy(ctx, dst, src, ref.SizeBytes)
	if err != nil {
		return err
	}
	if got != ref {
		return ErrIntegrity
	}
	return nil
}

type progressKey struct{}

// progressFunc is called after each successful read of a long copy.
type progressFunc func()

// WithProgress reports each successful read of a long copy to its owner.
func WithProgress(ctx context.Context, progress func()) context.Context {
	var f progressFunc = progress
	return context.WithValue(ctx, progressKey{}, f)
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
	if report, _ := r.ctx.Value(progressKey{}).(progressFunc); n > 0 && report != nil {
		report()
	}
	return n, err
}
