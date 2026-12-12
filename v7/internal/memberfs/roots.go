// Package memberfs checks the storage used by a replicated queue member.
package memberfs

import (
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"mycelium/v7/contract"
)

var (
	ErrFilesystem = errors.New("member storage check failed")
	ErrAttempt    = errors.New("bootstrap attempt does not match")
	ErrUnmarked   = errors.New("missing bootstrap attempt attribute")
)

// BootstrapHold is available even before the member can serve status.
type BootstrapHold struct {
	Hold  *contract.Hold
	Cause error
}

func (e *BootstrapHold) Error() string { return e.Hold.Detail + ". " + e.Hold.Next }
func (e *BootstrapHold) Unwrap() error { return e.Cause }

func StorageHold(role, dir string, err error) error {
	next := "Restore access to the original directory and retry."
	switch {
	case diskFull(err):
		next = "Restore free space or quota on this volume and retry. Preserve all queue files."
	case errors.Is(err, os.ErrPermission):
		next = "Restore the queue account's directory and file permissions and retry."
	case errors.Is(err, errNoBirth):
		next = "Use local storage that reports stable file and directory creation times. Keep the original member storage intact."
	case unsupported(err):
		next = "Use a local filesystem supporting hard links and user extended attributes, then retry."
	}
	reason := contract.Reason{
		Code: contract.ReasonStorageDown, Owner: contract.OwnerOperator,
		Detail: fmt.Sprintf("Member %s directory %q failed its storage check: %v", role, dir, err),
		Clears: "Both member directories pass the storage checks.",
		Next:   next,
	}
	return &BootstrapHold{reason.Hold(), errors.Join(ErrFilesystem, err)}
}

// Paths names the two databases for the same member, even during pre-copy.
type Paths struct {
	Queue, Log string
}

type Roots struct {
	Queue, Log *os.Root
}

func (r *Roots) Close() error { return errors.Join(r.Queue.Close(), r.Log.Close()) }

// Open probes through the handles the caller will use for publication.
func (p Paths) Open() (*Roots, error) {
	return p.open(MarkAttempt)
}

// OpenLog checks a log for a caller that supplies its own state machine.
func OpenLog(path string) (*os.Root, error) {
	return openRoot("log", filepath.Dir(path), MarkAttempt)
}

func (p Paths) open(mark func(*os.File, string) error) (*Roots, error) {
	if p.Queue == "" || p.Log == "" {
		return nil, errors.New("member requires both queue and log paths")
	}
	queue, err := openRoot("queue", filepath.Dir(p.Queue), mark)
	if err != nil {
		return nil, err
	}
	log, err := openRoot("log", filepath.Dir(p.Log), mark)
	if err != nil {
		queue.Close()
		return nil, err
	}
	return &Roots{Queue: queue, Log: log}, nil
}

func openRoot(role, dir string, mark func(*os.File, string) error) (*os.Root, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, StorageHold(role, dir, err)
	}
	if err := probe(root, mark); err != nil {
		root.Close()
		return nil, StorageHold(role, dir, err)
	}
	return root, nil
}

func probe(root *os.Root, mark func(*os.File, string) error) (err error) {
	name := ".queue-probe-" + rand.Text()
	file, err := root.OpenFile(name, os.O_EXCL|os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	info, err := file.Stat()
	if err != nil {
		// A transient stat failure must still fail the probe. Retry only
		// to establish ownership before cleanup, never unlink by name alone.
		var retry error
		info, retry = file.Stat()
		if retry != nil {
			return errors.Join(err, retry, file.Close())
		}
	}
	remove := func(path string) {
		current, statErr := root.Lstat(path)
		if statErr != nil || !current.Mode().IsRegular() || !os.SameFile(info, current) {
			err = errors.Join(err, fmt.Errorf("cannot verify probe file %q", path), statErr)
			return
		}
		err = errors.Join(err, root.Remove(path))
	}
	defer remove(name)
	if err != nil {
		return errors.Join(err, file.Close())
	}
	if err := errors.Join(mark(file, name), file.Close()); err != nil {
		return err
	}
	link := name + ".link"
	if err := root.Link(name, link); err != nil {
		return err
	}
	defer remove(link)
	alias, err := root.Open(link)
	if err != nil {
		return err
	}
	return errors.Join(CheckAttempt(alias, name), alias.Close())
}
