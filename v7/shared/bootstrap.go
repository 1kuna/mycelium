package shared

import (
	"crypto/rand"
	"errors"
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
		return err
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer root.Close()
	name := filepath.Base(path)
	lock, err := root.OpenFile(name+".bootstrap.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := localfs.TryLock(lock); err != nil {
		return err
	}
	stage := logStage{root, name, name + ".pending-" + rand.Text(), name + ".witness"}
	if err := stage.recover(); err != nil {
		return err
	}
	if _, err := root.Lstat(name); err == nil {
		return os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// Always create a fresh inode. The second link proves which file can
	// be reclaimed after a process exit, even before SQLite has run.
	f, err := root.OpenFile(stage.pending, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if err := root.Link(stage.pending, stage.witness); err != nil {
		return errors.Join(err, f.Close())
	}
	data, err := initializeLog(id, conf)
	if err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = sync(f)
	}
	info, statErr := f.Stat()
	if err := errors.Join(err, statErr, f.Close()); err != nil {
		return err
	}
	if err := stage.matches(stage.pending, info); err != nil {
		return err
	}
	if err := root.Link(stage.pending, name); err != nil {
		return err
	}
	if err := stage.matches(name, info); err != nil {
		return err
	}
	if err := stage.syncParent(sync); err != nil {
		return err
	}
	if err := stage.reclaim(info); err != nil {
		return err
	}
	return stage.syncParent(sync)
}

type logStage struct {
	root                   *os.Root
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

func (s logStage) recover() error {
	info, err := s.root.Lstat(s.witness)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	dir, err := s.root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	names, err := dir.Readdirnames(-1)
	if err != nil {
		return err
	}
	for _, name := range names {
		if !strings.HasPrefix(name, s.name+".pending-") {
			continue
		}
		if err := s.matches(name, info); err == nil {
			s.pending = name
			return s.reclaim(info)
		}
	}
	// A crash between the two unlinks can leave only the final link.
	// Without either proof, leave the unknown file in place.
	if err := s.matches(s.name, info); err != nil {
		return errors.Join(ErrInvalidBootstrap, err)
	}
	return s.root.Remove(s.witness)
}

func (s logStage) reclaim(info os.FileInfo) error {
	if err := s.matches(s.witness, info); err != nil {
		return err
	}
	if err := s.matches(s.pending, info); err != nil {
		return err
	}
	if err := s.root.Remove(s.pending); err != nil {
		return err
	}
	return s.root.Remove(s.witness)
}
