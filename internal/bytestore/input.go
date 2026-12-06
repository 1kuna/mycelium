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

// unchanged reports that later is still the same regular file as earlier:
// same inode, size and modification time.
func unchanged(earlier, later os.FileInfo) bool {
	return later.Mode().IsRegular() && os.SameFile(earlier, later) &&
		later.Size() == earlier.Size() && later.ModTime().Equal(earlier.ModTime())
}

// inputCopy is one CopyInput call; its phase changes are reported through
// the caller's hooks.
type inputCopy struct {
	InputOptions
	ctx    context.Context
	source *os.File
	end    func(error)
}

func (c *inputCopy) enter(phase string) {
	if c.end != nil {
		c.end(nil)
	}
	c.end = func(error) {}
	if c.Hooks.Stage != nil {
		c.end = c.Hooks.Stage(phase)
	}
}

func (c *inputCopy) sync(f *os.File) error {
	if c.Hooks.Sync != nil {
		return c.Hooks.Sync(f.Sync)
	}
	return f.Sync()
}

// CopyInput copies a confined regular source into worker-local custody. A
// prefix left by an earlier try is reused only with a declared digest or an
// Original fence, and the whole result is hashed again before it counts.
func CopyInput(ctx context.Context, source *os.File, dest string, expected *Ref, opt InputOptions) (ref Ref, err error) {
	c := &inputCopy{InputOptions: opt, ctx: ctx, source: source}
	c.enter("stat")
	defer func() { c.end(err) }()
	seen, err := source.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !seen.Mode().IsRegular() || opt.Original != nil && !unchanged(opt.Original, seen) {
		return Ref{}, ErrIntegrity
	}
	if expected != nil && expected.Validate() != nil {
		return Ref{}, errBadRef
	}
	if expected != nil && expected.SizeBytes != seen.Size() {
		return Ref{}, ErrIntegrity
	}
	c.enter("prepare")
	if err := os.MkdirAll(filepath.Dir(dest), 0700); err != nil {
		return Ref{}, err
	}
	dir, err := os.OpenRoot(filepath.Dir(dest))
	if err != nil {
		return Ref{}, err
	}
	defer dir.Close()
	name := filepath.Base(dest)
	held, err := c.prefix(dir, name, seen, expected != nil || opt.ResumeUnidentified)
	if err != nil {
		return Ref{}, err
	}
	if opt.Admit != nil {
		if err := opt.Admit(seen.Size() - held); err != nil {
			return Ref{}, err
		}
	}
	mode := 0600 | seen.Mode().Perm()&0111
	if expected != nil && held == 0 && opt.TryClone && cloneSynced(dir, name, source) {
		c.enter("verify")
		if err := verifyAt(ctx, dir, name, *expected); err != nil {
			return Ref{}, err
		}
		return *expected, dir.Chmod(name, mode)
	}
	c.enter("open")
	out, err := dir.OpenFile(name, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0600)
	if err != nil {
		return Ref{}, err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	if err := c.resumable(out, seen, held); err != nil {
		return Ref{}, err
	}
	c.enter("read")
	ref, err = c.copyFrom(out, seen.Size(), held)
	c.end(err)
	c.end = func(error) {}
	if c.Hooks.Stage != nil {
		c.end = c.Hooks.Stage("sync")
	}
	if err := errors.Join(err, c.sync(out)); err != nil {
		return Ref{}, err
	}
	c.enter("verify")
	now, err := source.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !unchanged(seen, now) || expected != nil && *expected != ref {
		return Ref{}, ErrIntegrity
	}
	if again, err := Identify(ctx, out); err != nil || again != ref {
		return Ref{}, errors.Join(ErrIntegrity, err)
	}
	return ref, errors.Join(out.Chmod(mode), c.sync(out), syncDir(dir, "."))
}

// prefix returns how many bytes an earlier try left at name that may be
// kept, and refuses a destination that is not a separate regular file.
func (c *inputCopy) prefix(dir *os.Root, name string, source os.FileInfo, keep bool) (int64, error) {
	info, err := dir.Lstat(name)
	if errors.Is(err, os.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() || info.Size() > source.Size() || os.SameFile(info, source) {
		return 0, ErrIntegrity
	}
	if !keep {
		return 0, nil
	}
	return info.Size(), nil
}

// resumable checks the opened destination still holds the counted prefix,
// emptying it when none is kept.
func (c *inputCopy) resumable(out *os.File, source os.FileInfo, held int64) error {
	info, err := out.Stat()
	switch {
	case err != nil:
		return errors.Join(ErrIntegrity, err)
	case !info.Mode().IsRegular() || info.Size() > source.Size() || os.SameFile(info, source):
		return ErrIntegrity
	case held > 0 && info.Size() != held:
		return ErrIntegrity
	case held == 0 && info.Size() > 0:
		return out.Truncate(0)
	}
	return nil
}

func (c *inputCopy) copyFrom(out *os.File, size, held int64) (Ref, error) {
	if _, err := c.source.Seek(held, io.SeekStart); err != nil {
		return Ref{}, err
	}
	if c.Hooks.Offset != nil {
		c.Hooks.Offset(held)
	}
	var src io.Reader = c.source
	var dst io.Writer = io.NewOffsetWriter(out, held)
	if c.Hooks.Read != nil {
		src = c.Hooks.Read(src)
	}
	if c.Hooks.Write != nil {
		dst = c.Hooks.Write(dst)
	}
	return ResumeCopy(c.ctx, dst, src, size, io.NewSectionReader(out, 0, held), held)
}

// cloneSynced clones source to name and syncs the clone, leaving nothing
// behind when either fails.
func cloneSynced(dir *os.Root, name string, source *os.File) bool {
	if clone == nil || clone(dir, name, source) != nil {
		return false
	}
	f, err := dir.Open(name)
	if err == nil {
		err = f.Sync()
		f.Close()
	}
	if err != nil {
		dir.Remove(name)
	}
	return err == nil
}
