package files

import (
	"archive/tar"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"syscall"

	"mycelium/v7/contract"
)

// apart refuses two names that one disk takes for the same file, so that a job
// never works with the wrong one's contents. Which names those are is the
// disk's business: it folds case, accents, ß and more, each kind of disk in
// its own way. So the disk is asked. Every name is made, empty, in a folder of
// its own there, and one that is there already without having been made is
// another's. nil allows all.
type apart struct {
	root  *os.Root
	at    string
	made  map[string]bool // by name: whether it is a folder
	cause contract.Cause
}

func newApart(beside string, cause contract.Cause) (*apart, error) {
	at, err := os.MkdirTemp(beside, ".myce-names-")
	if err != nil {
		return nil, err
	}
	r, err := os.OpenRoot(at)
	if err != nil {
		_ = os.Remove(at)
		return nil, err
	}
	return &apart{r, at, map[string]bool{}, cause}, nil
}

// namesFor watches the work folder of a Linux job on a machine that isn't one:
// Linux would keep both files, and so does the machine it goes to instead.
func namesFor(t contract.ExecutionTarget, beside string) (*apart, error) {
	if t.OS != "linux" || runtime.GOOS == "linux" {
		return nil, nil
	}
	return newApart(beside, contract.GuestUnsuited("input_staging", ""))
}

// sharedNames watches a shared input, which jobs of every kind find here.
func sharedNames(guest bool, beside string) (*apart, error) {
	switch {
	case runtime.GOOS == "linux":
		return nil, nil
	case guest:
		return newApart(beside, contract.GuestUnsuited("input_staging", ""))
	}
	return newApart(beside, contract.Cause{Operation: "input_staging", Class: "invalid"})
}

func (a *apart) Close() {
	if a != nil {
		a.root.Close()
		_ = os.RemoveAll(a.at)
	}
}

func (a *apart) add(name string) error {
	if a == nil {
		return nil
	}
	if d := path.Dir(name); d != "." && d != "/" {
		if err := a.folder(d); err != nil {
			return err
		}
	}
	if _, ok := a.made[name]; ok {
		return nil
	}
	f, err := a.root.OpenFile(filepath.FromSlash(name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return a.why(name, err)
	}
	a.made[name] = false
	return f.Close()
}

func (a *apart) folder(name string) error {
	dir, ok := a.made[name]
	if dir {
		return nil
	}
	if d := path.Dir(name); d != "." && d != "/" {
		if err := a.folder(d); err != nil {
			return err
		}
	}
	at := filepath.FromSlash(name)
	if ok { // it was named before what is in it
		if err := a.root.Remove(at); err != nil {
			return err
		}
	}
	if err := a.root.Mkdir(at, 0o700); err != nil {
		return a.why(name, err)
	}
	a.made[name] = true
	return nil
}

func (a *apart) why(name string, err error) error {
	cause := a.cause
	if cause.Reason = fmt.Sprintf("this machine's disk can't keep the name %s", name); errors.Is(err, os.ErrExist) {
		cause.Reason = fmt.Sprintf("%s and another of its files would be one on this machine's disk", name)
		for other := range a.made {
			if path.Dir(other) == path.Dir(name) && a.same(other, name) {
				cause.Reason = fmt.Sprintf("%s and %s would be one file on this machine's disk", other, name)
			}
		}
	} else if !errors.Is(err, syscall.EILSEQ) && !errors.Is(err, syscall.EINVAL) && !errors.Is(err, syscall.ENAMETOOLONG) {
		return err // the disk's trouble, not the name's
	}
	return &contract.CauseError{Cause: cause, Err: err}
}

func (a *apart) same(x, y string) bool {
	i, err := a.root.Lstat(filepath.FromSlash(x))
	j, err2 := a.root.Lstat(filepath.FromSlash(y))
	return err == nil && err2 == nil && os.SameFile(i, j)
}

func (a *apart) manifest(m contract.FileManifest) error {
	if a == nil {
		return nil
	}
	for name := range m {
		if !cleanName(name) {
			continue // refused where it is placed
		}
		if err := a.add(name); err != nil {
			return err
		}
	}
	return nil
}

func (a *apart) archive(ctx context.Context, at string, gz bool) error {
	if a == nil {
		return nil
	}
	tr, done, err := openArchive(at, gz)
	if err != nil {
		return err
	}
	defer done()
	for ctx.Err() == nil {
		h, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		name := path.Clean(h.Name)
		switch {
		case h.Typeflag == tar.TypeXGlobalHeader: // names no file
		case name == "." || !cleanName(name): // refused where it is unpacked
		case h.Typeflag == tar.TypeDir:
			err = a.folder(name)
		default:
			err = a.add(name)
		}
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}
