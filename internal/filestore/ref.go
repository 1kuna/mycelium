// Package filestore keeps job files by content: one verified blob per SHA-256,
// resumable uploads that become blobs only when their bytes match, reads that
// resume by range, and one sweep that frees what nothing references.
package filestore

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

var ErrIntegrity = errors.New("file does not match its SHA-256 and size")

func (r FileRef) Validate() error {
	hash, err := hex.DecodeString(r.SHA256)
	if err != nil || len(hash) != sha256.Size || r.SHA256 != strings.ToLower(r.SHA256) || r.SizeBytes < 0 {
		return errors.New("file requires lowercase SHA-256 and nonnegative size")
	}
	return nil
}

// RefOf identifies bytes held in memory.
func RefOf(data []byte) Ref {
	sum := sha256.Sum256(data)
	return Ref{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
}

// ValidName reports a clean, portable relative file name.
func ValidName(name string) bool { return relativeName(name) }

func relativeName(name string) bool {
	return name != "" && name != "." && name != ".." && !path.IsAbs(name) &&
		path.Clean(name) == name && !strings.HasPrefix(name, "../") && !strings.ContainsAny(name, "\\\x00:")
}

// ValidateManifest checks portable names, file/directory collisions and the
// total size without touching the filesystem.
func ValidateManifest(files Manifest) (int64, error) {
	names, parents := make(map[string]bool, len(files)), make(map[string]bool)
	var size int64
	for name, ref := range files {
		if !relativeName(name) {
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
		if names[key] || parents[key] {
			return 0, errors.New("file manifest names collide")
		}
		names[key] = true
		for p := path.Dir(key); p != "." && !parents[p]; p = path.Dir(p) {
			if names[p] {
				return 0, errors.New("file manifest file and directory names collide")
			}
			parents[p] = true
		}
	}
	return size, nil
}

func (m FileManifest) Validate() error {
	_, err := ValidateManifest(m)
	return err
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
		return nil, ErrNotRegular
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

var ErrNotRegular = errors.New("file must be regular")

// Copy hashes the bytes it writes and checks cancellation between reads. It
// reads at most one byte beyond size and never writes that byte.
func Copy(ctx context.Context, dst io.Writer, src io.Reader, size int64) (Ref, error) {
	return ResumeCopy(ctx, dst, src, size, nil, 0)
}

// ResumeCopy verifies a retained prefix together with the new bytes. The caller
// positions src and dst at offset and supplies a reader of the prefix.
func ResumeCopy(ctx context.Context, dst io.Writer, src io.Reader, size int64, prefix io.Reader, offset int64) (Ref, error) {
	if offset < 0 || offset > size || offset > 0 && prefix == nil {
		return Ref{}, ErrIntegrity
	}
	h := sha256.New()
	if offset > 0 {
		if _, err := io.CopyN(h, contextReader{ctx, prefix}, offset); err != nil {
			return Ref{}, err
		}
	}
	reader := contextReader{ctx, src}
	n, err := io.Copy(io.MultiWriter(dst, h), io.LimitReader(reader, size-offset))
	if err != nil {
		return Ref{}, err
	}
	if n != size-offset {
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

type progressKey struct{}

// WithProgress reports each successful read of a long copy to its owner.
func WithProgress(ctx context.Context, progress func()) context.Context {
	return context.WithValue(ctx, progressKey{}, progress)
}

type contextReader struct {
	ctx context.Context
	src io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	n, err := r.src.Read(p)
	if n > 0 {
		if progress, ok := r.ctx.Value(progressKey{}).(func()); ok {
			progress()
		}
	}
	return n, err
}
