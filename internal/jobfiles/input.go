package jobfiles

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

type InputOptions struct {
	Hooks              DownloadHooks
	Original           os.FileInfo
	ResumeUnidentified bool
	Admit              func(int64) error
	TryClone           bool
	Buffer             []byte
}

// CopyInput imports a confined regular source into worker-local custody. The
// source's earlier identity can fence retries of a legacy, digestless locator;
// a prefix from a previous owner is reusable only with a declared digest.
func CopyInput(ctx context.Context, source *os.File, dest string, expected *Ref, options ...InputOptions) (result Ref, copyErr error) {
	var input InputOptions
	if len(options) != 0 {
		input = options[0]
	}
	h := input.Hooks
	finish := h.stage("stat")
	defer func() { finish(copyErr) }()
	before, err := source.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !before.Mode().IsRegular() || input.Original != nil && !sameInput(input.Original, before) {
		return Ref{}, ErrIntegrity
	}
	size := before.Size()
	if expected != nil {
		if err := expected.Validate(); err != nil {
			return Ref{}, err
		}
		if size != expected.SizeBytes {
			return Ref{}, ErrIntegrity
		}
	}
	finish(nil)
	finish = h.stage("prepare")
	parent := filepath.Dir(dest)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return Ref{}, err
	}
	root, err := os.OpenRoot(parent)
	if err != nil {
		return Ref{}, err
	}
	defer root.Close()
	name := filepath.Base(dest)
	var offset int64
	if info, err := root.Lstat(name); err == nil {
		if !info.Mode().IsRegular() || info.Size() > size || os.SameFile(info, before) {
			return Ref{}, ErrIntegrity
		}
		if expected != nil || input.ResumeUnidentified {
			offset = info.Size()
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return Ref{}, err
	}
	if input.Admit != nil {
		if err := input.Admit(size - offset); err != nil {
			return Ref{}, err
		}
	}
	mode := os.FileMode(0600) | before.Mode().Perm()&0111
	if expected != nil && offset == 0 && input.TryClone && cloneInput(root, name, source) {
		finish(nil)
		finish = h.stage("verify")
		if err := verifyAt(ctx, root, name, *expected); err != nil {
			return Ref{}, err
		}
		return *expected, root.Chmod(name, mode)
	}
	finish(nil)
	finish = h.stage("open")
	f, err := root.OpenFile(name, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return Ref{}, err
	}
	defer func() { copyErr = errors.Join(copyErr, f.Close()) }()
	info, err := f.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !info.Mode().IsRegular() || info.Size() > size || os.SameFile(info, before) || offset != 0 && info.Size() != offset {
		return Ref{}, ErrIntegrity
	}
	if offset == 0 && info.Size() != 0 {
		if err := f.Truncate(0); err != nil {
			return Ref{}, err
		}
	}
	if _, err := source.Seek(offset, io.SeekStart); err != nil {
		return Ref{}, err
	}
	if h.Offset != nil {
		h.Offset(offset)
	}
	finish(nil)
	finish = h.stage("read")
	var src io.Reader = source
	var dst io.Writer = io.NewOffsetWriter(f, offset)
	if h.Read != nil {
		src = h.Read(src)
	}
	if h.Write != nil {
		dst = h.Write(dst)
	}
	ref, err := ResumeCopy(ctx, dst, src, size, io.NewSectionReader(f, 0, offset), offset, input.Buffer)
	finish(err)
	finish = h.stage("sync")
	sync := f.Sync
	if h.Sync != nil {
		sync = func() error { return h.Sync(f.Sync) }
	}
	if err := errors.Join(err, sync()); err != nil {
		return Ref{}, err
	}
	finish(nil)
	finish = h.stage("verify")
	after, err := source.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !sameInput(before, after) || expected != nil && ref != *expected {
		return Ref{}, ErrIntegrity
	}
	copied, err := IdentifyOpen(ctx, f)
	if err != nil || copied != ref {
		return Ref{}, errors.Join(err, ErrIntegrity)
	}
	return ref, errors.Join(f.Chmod(mode), sync(), syncDir(root, "."))
}

func sameInput(a, b os.FileInfo) bool {
	return b.Mode().IsRegular() && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime()) && os.SameFile(a, b)
}

// CloneFile makes a verified-copy candidate using filesystem copy-on-write.
// It reports false when the paths cannot be cloned or flushed.
func CloneFile(source *os.File, dest string) bool {
	root, err := os.OpenRoot(filepath.Dir(dest))
	if err != nil {
		return false
	}
	defer root.Close()
	return cloneInput(root, filepath.Base(dest), source)
}

func cloneInput(root *os.Root, name string, source *os.File) bool {
	if err := cloneFrom(root, name, source); err != nil {
		return false
	}
	f, err := root.Open(name)
	if err == nil {
		err = errors.Join(f.Sync(), f.Close())
	}
	if err != nil {
		_ = root.Remove(name)
		return false
	}
	return true
}
