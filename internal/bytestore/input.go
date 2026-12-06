package bytestore

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

// InputHooks let a caller measure and trace each phase of an input copy.
type InputHooks struct {
	Stage  func(string) func(error)
	Offset func(int64)
	Read   func(io.Reader) io.Reader
	Write  func(io.Writer) io.Writer
	Sync   func(func() error) error
}

type InputOptions struct {
	Hooks InputHooks
	// Original is the source as first seen; a different file is refused.
	Original os.FileInfo
	// ResumeUnidentified keeps a prefix even without a declared digest, for
	// a retry fenced by Original.
	ResumeUnidentified bool
	Admit              func(need int64) error
	TryClone           bool
}

// CopyInput copies a confined regular source into worker-local custody. A
// prefix left by an earlier try is reused only with a declared digest or an
// Original fence; the whole result is hashed again before it is accepted.
func CopyInput(ctx context.Context, source *os.File, dest string, expected *Ref, opt InputOptions) (_ Ref, err error) {
	h := opt.Hooks
	phase := func(string) func(error) { return func(error) {} }
	if h.Stage != nil {
		phase = h.Stage
	}
	finish := phase("stat")
	next := func(name string) { finish(nil); finish = phase(name) }
	defer func() { finish(err) }()
	before, err := source.Stat()
	if err != nil {
		return Ref{}, err
	}
	size := before.Size()
	if !before.Mode().IsRegular() || opt.Original != nil && !sameInput(opt.Original, before) {
		return Ref{}, ErrIntegrity
	}
	if expected != nil {
		if err := expected.Validate(); err != nil {
			return Ref{}, err
		}
		if size != expected.SizeBytes {
			return Ref{}, ErrIntegrity
		}
	}
	next("prepare")
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return Ref{}, err
	}
	root, err := os.OpenRoot(filepath.Dir(dest))
	if err != nil {
		return Ref{}, err
	}
	defer root.Close()
	name := filepath.Base(dest)
	var offset int64
	if held, err := root.Lstat(name); err == nil {
		if !held.Mode().IsRegular() || held.Size() > size || os.SameFile(held, before) {
			return Ref{}, ErrIntegrity
		}
		if expected != nil || opt.ResumeUnidentified {
			offset = held.Size()
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return Ref{}, err
	}
	if opt.Admit != nil {
		if err := opt.Admit(size - offset); err != nil {
			return Ref{}, err
		}
	}
	mode := os.FileMode(0600) | before.Mode().Perm()&0111
	if expected != nil && offset == 0 && opt.TryClone && cloneInput(root, name, source) {
		next("verify")
		if err := verifyAt(ctx, root, name, *expected); err != nil {
			return Ref{}, err
		}
		return *expected, root.Chmod(name, mode)
	}
	next("open")
	f, err := root.OpenFile(name, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return Ref{}, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	if held, err := f.Stat(); err != nil || !held.Mode().IsRegular() || held.Size() > size || os.SameFile(held, before) ||
		offset != 0 && held.Size() != offset {
		return Ref{}, errors.Join(ErrIntegrity, err)
	} else if offset == 0 && held.Size() != 0 {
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
	next("read")
	var src io.Reader = source
	var dst io.Writer = io.NewOffsetWriter(f, offset)
	if h.Read != nil {
		src = h.Read(src)
	}
	if h.Write != nil {
		dst = h.Write(dst)
	}
	ref, err := ResumeCopy(ctx, dst, src, size, io.NewSectionReader(f, 0, offset), offset)
	finish(err)
	finish = phase("sync")
	sync := f.Sync
	if h.Sync != nil {
		sync = func() error { return h.Sync(f.Sync) }
	}
	if err := errors.Join(err, sync()); err != nil {
		return Ref{}, err
	}
	next("verify")
	after, err := source.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !sameInput(before, after) || expected != nil && ref != *expected {
		return Ref{}, ErrIntegrity
	}
	if copied, err := Identify(ctx, f); err != nil || copied != ref {
		return Ref{}, errors.Join(err, ErrIntegrity)
	}
	return ref, errors.Join(f.Chmod(mode), sync(), syncDir(root, "."))
}

func sameInput(a, b os.FileInfo) bool {
	return b.Mode().IsRegular() && a.Size() == b.Size() && a.ModTime().Equal(b.ModTime()) && os.SameFile(a, b)
}

func cloneInput(root *os.Root, name string, source *os.File) bool {
	if clone(root, name, source) != nil {
		return false
	}
	f, err := root.Open(name)
	if err == nil {
		err = errors.Join(f.Sync(), f.Close())
	}
	if err != nil {
		_ = root.Remove(name)
	}
	return err == nil
}
