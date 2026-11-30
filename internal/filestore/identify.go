package filestore

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
)

// IdentifyPath hashes an existing regular file. The caller may use a symlinked parent.
func IdentifyPath(ctx context.Context, path string) (Ref, error) {
	if err := ctx.Err(); err != nil {
		return Ref{}, err
	}
	var err error
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return Ref{}, err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return Ref{}, err
	}
	defer root.Close()
	f, err := OpenRegular(root, filepath.Base(path))
	if err != nil {
		return Ref{}, err
	}
	defer f.Close()
	return IdentifyOpen(ctx, f)
}

// IdentifyOpen hashes a regular file through its already-open handle.
// The caller retains ownership; identification starts at offset zero.
func IdentifyOpen(ctx context.Context, f *os.File) (Ref, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return Ref{}, err
	}
	st, err := f.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !st.Mode().IsRegular() {
		return Ref{}, errors.New("file must be regular")
	}
	ref, err := Copy(ctx, io.Discard, f, st.Size())
	return ref, err
}
