package shared

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"mycelium/v7/localfs"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

// Bootstrap creates one new member's log. All members must be provisioned
// from the same manifest. A partial creation cannot be mistaken for a join.
func Bootstrap(path string, id store.ReplicaID, conf pb.ConfState) error {
	return bootstrap(path, id, conf, (*os.File).Sync)
}

func bootstrap(path string, id store.ReplicaID, conf pb.ConfState, sync func(*os.File) error) error {
	if err := validateConfig(id, conf); err != nil {
		return errors.Join(ErrInvalidBootstrap, err)
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer root.Close()
	name := filepath.Base(path)
	lockName := name + ".bootstrap.lock"
	lock, err := root.OpenFile(lockName, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := localfs.TryLock(lock); err != nil {
		return err
	}
	lockInfo, err := lock.Stat()
	if err != nil {
		return err
	}
	stage := logStage{root: root, name: name, witness: name + ".witness", lock: lockInfo}
	if err := stage.recover(sync); err != nil {
		return errors.Join(ErrInvalidBootstrap, err)
	}
	if _, err := root.Lstat(name); err == nil {
		return os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// The pending name is a second link to the held lock. Its random
	// suffix must also be present on the exclusively created log, even
	// if the process exits before SQLite can populate a single page.
	stage.pending = name + ".pending-" + rand.Text()
	if err := root.Link(lockName, stage.pending); err != nil {
		return err
	}
	if err := stage.matches(stage.pending, lockInfo); err != nil {
		return err
	}
	f, err := root.OpenFile(stage.witness, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	// Keep the inode alive across all identity checks. Windows requires a
	// closed handle for removal and denies replacement while it is open.
	if runtime.GOOS != "windows" {
		defer f.Close()
	}
	if err := markAttempt(f, stage.pending); err != nil {
		info, statErr := f.Stat()
		var closeErr error
		if runtime.GOOS == "windows" {
			closeErr = f.Close()
		}
		if statErr == nil {
			statErr = stage.reclaim(info, sync)
		}
		return errors.Join(ErrInvalidBootstrap, err, statErr, closeErr)
	}
	data, err := initializeLog(id, conf)
	if err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = sync(f)
	}
	info, statErr := f.Stat()
	if runtime.GOOS == "windows" {
		statErr = errors.Join(statErr, f.Close())
	}
	if err := errors.Join(err, statErr); err != nil {
		return err
	}
	if err := stage.matches(stage.witness, info); err != nil {
		return err
	}
	if err := root.Link(stage.witness, name); err != nil {
		return err
	}
	if err := stage.matches(name, info); err != nil {
		return err
	}
	if err := stage.syncParent(sync); err != nil {
		return err
	}
	return stage.reclaim(info, sync)
}

type logStage struct {
	root                   *os.Root
	lock                   os.FileInfo
	name, pending, witness string
}

func (s logStage) syncParent(sync func(*os.File) error) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	dir, err := s.root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(sync(dir), dir.Close())
}

func (s logStage) matches(name string, info os.FileInfo) error {
	other, err := s.root.Lstat(name)
	if err != nil {
		return err
	}
	if !other.Mode().IsRegular() || !os.SameFile(info, other) {
		return ErrInvalidBootstrap
	}
	return nil
}

// Report every unaccounted attempt before creating another. Read a bounded
// batch at a time, retaining only the one name allowed under the lock.
func (s logStage) recover(sync func(*os.File) error) error {
	dir, err := s.root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	for {
		names, err := dir.Readdirnames(64)
		for _, name := range names {
			if !strings.HasPrefix(name, s.name+".pending-") {
				continue
			}
			if s.pending != "" {
				return fmt.Errorf("shared: multiple pending logs %q and %q", s.pending, name)
			}
			if err := s.matches(name, s.lock); err != nil {
				return fmt.Errorf("shared: unowned pending log %q: %w", name, err)
			}
			s.pending = name
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
	}
	info, err := s.root.Lstat(s.witness)
	if errors.Is(err, os.ErrNotExist) {
		if s.pending == "" {
			return nil
		}
		// Exit before exclusive creation or between the two removals.
		return s.release(sync)
	}
	if err != nil {
		return err
	}
	if s.pending == "" || !info.Mode().IsRegular() {
		return ErrInvalidBootstrap
	}
	f, err := s.root.Open(s.witness)
	if err != nil {
		return err
	}
	actual, err := f.Stat()
	if err == nil && !os.SameFile(info, actual) {
		err = ErrInvalidBootstrap
	}
	err = errors.Join(err, checkAttempt(f, s.pending))
	if runtime.GOOS == "windows" {
		err = errors.Join(err, f.Close())
	} else {
		defer f.Close()
	}
	if err != nil {
		return err
	}
	return s.reclaim(info, sync)
}

func (s logStage) reclaim(info os.FileInfo, sync func(*os.File) error) error {
	if err := s.matches(s.pending, s.lock); err != nil {
		return err
	}
	if err := s.matches(s.witness, info); err != nil {
		return err
	}
	if err := s.root.Remove(s.witness); err != nil {
		return err
	}
	// Make the unlink durable before removing its independent proof.
	if err := s.syncParent(sync); err != nil {
		return err
	}
	return s.release(sync)
}

func (s logStage) release(sync func(*os.File) error) error {
	if err := s.matches(s.pending, s.lock); err != nil {
		return err
	}
	if err := s.root.Remove(s.pending); err != nil {
		return err
	}
	return s.syncParent(sync)
}
