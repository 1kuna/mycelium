package jobfiles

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
	file, err := openRegularPath(path)
	if err != nil {
		return Ref{}, err
	}
	defer file.Close()
	return IdentifyOpen(ctx, file)
}

func openRegularPath(path string) (*os.File, error) {
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	return OpenRegular(root, filepath.Base(path))
}

// VerifyPath verifies a regular file beneath its resolved parent.
func VerifyPath(ctx context.Context, path string, expected Ref) error {
	if err := expected.Validate(); err != nil {
		return err
	}
	f, err := openRegularPath(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if info.Size() != expected.SizeBytes {
		return ErrIntegrity
	}
	actual, err := Copy(ctx, io.Discard, f, expected.SizeBytes)
	if err == nil && actual != expected {
		return ErrIntegrity
	}
	return err
}

// FreezePath copies an identified regular file to a new private path. It
// verifies the bytes while writing and removes the output if copying fails.
func FreezePath(ctx context.Context, path, dest string, expected Ref) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	in, err := openRegularPath(path)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	actual, err := Copy(ctx, out, in, expected.SizeBytes)
	if err == nil && actual != expected {
		err = ErrIntegrity
	}
	if err == nil {
		err = out.Sync()
	}
	if err = errors.Join(err, out.Close()); err != nil {
		return errors.Join(err, os.Remove(dest))
	}
	return nil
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
