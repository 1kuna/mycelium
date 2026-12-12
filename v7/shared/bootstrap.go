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

	"mycelium/v7/internal/memberfs"
	"mycelium/v7/localfs"
	"mycelium/v7/store"

	pb "go.etcd.io/raft/v3/raftpb"
)

func withBootstrapLock(root *os.Root, name string, sync func(*os.File) error, publish func(logStage) error) error {
	lockName := name + ".bootstrap.lock"
	lock, err := root.OpenFile(lockName, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := localfs.TryLock(lock); err != nil {
		if localfs.LockBusy(err) {
			return bootstrapBusyHold(err)
		}
		return err
	}
	lockInfo, err := lock.Stat()
	if err != nil {
		return err
	}
	identity, err := memberfs.LockIdentity(root, lockName, lockInfo)
	if err != nil {
		return memberfs.StorageHold("log", root.Name(), err)
	}
	stage := logStage{root: root, name: name, witness: name + ".witness", lock: lockInfo, identity: identity}
	if err := stage.matches(lockName, lockInfo); err != nil {
		return stagingHold(fmt.Sprintf("Bootstrap lock %q changed identity", lockName), err)
	}
	if err := stage.recover(sync); err != nil {
		return err
	}
	if publish == nil {
		return nil
	}
	return publish(stage)
}

func (s logStage) preflight() error {
	if err := s.matches(s.name+".bootstrap.lock", s.lock); err != nil {
		return stagingHold("The log bootstrap lock changed identity", err)
	}
	if _, err := s.root.Lstat(s.name); err == nil {
		return occupiedLogHold(s.name)
	} else if !errors.Is(err, os.ErrNotExist) {
		return memberfs.StorageHold("log", s.root.Name(), err)
	}
	return nil
}

func (stage logStage) publish(id store.ReplicaID, conf pb.ConfState, sync func(*os.File) error, mark func(*os.File, string) error, bind func() error) error {
	root, name := stage.root, stage.name
	if err := stage.preflight(); err != nil {
		return err
	}
	// The pending name is a second link to the held lock. Its random
	// suffix must also be present on the exclusively created log, even
	// if the process exits before SQLite can populate a single page.
	stage.pending = stage.prefix() + rand.Text()
	if err := root.Link(name+".bootstrap.lock", stage.pending); err != nil {
		return err
	}
	if err := stage.matches(stage.pending, stage.lock); err != nil {
		return err
	}
	// Persist the independent claim before creating the random file. The
	// fixed witness name is only linked after its attribute is installed.
	if err := stage.syncParent((*os.File).Sync); err != nil {
		return err
	}
	creating := stage.pending + ".new"
	f, err := root.OpenFile(creating, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := mark(f, stage.pending); err != nil {
		return stagingHold(fmt.Sprintf("Cannot mark %q for %q", creating, stage.pending), err)
	}
	if err := f.Sync(); err != nil {
		return err
	}
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if err := stage.matches(creating, info); err != nil {
		return err
	}
	if err := root.Link(creating, stage.witness); err != nil {
		return err
	}
	if err := stage.syncParent((*os.File).Sync); err != nil {
		return err
	}
	if runtime.GOOS != "windows" {
		if err := stage.dropCreating(info); err != nil {
			return err
		}
	}
	custody, err := memberfs.StagedCustody(root, root, "log", stage.witness, name, info)
	if err != nil {
		return err
	}
	data, err := initializeLog(id, conf, custody)
	if err == nil {
		_, err = f.Write(data)
	}
	if err == nil {
		err = sync(f)
	}
	if runtime.GOOS == "windows" {
		err = errors.Join(err, f.Close(), stage.dropCreating(info))
	}
	if err != nil {
		return err
	}
	if err := stage.matches(stage.witness, info); err != nil {
		return err
	}
	// All reversible work, including initialization and fsync, precedes
	// the source transaction. Keep this lock until publication is durable.
	if err := stage.matches(stage.pending, stage.lock); err != nil {
		return stagingHold("The pending log claim changed before binding", err)
	}
	if err := stage.preflight(); err != nil {
		return err
	}
	if err := bind(); err != nil {
		return err
	}
	// Binding can wait on the source writer. Verify the exact staged
	// inode again immediately before creating its public link.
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
	root                             *os.Root
	lock                             os.FileInfo
	name, pending, witness, identity string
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

func (s logStage) prefix() string {
	return s.name + ".pending-" + s.identity + "-"
}

// Scan before acting, so duplicate claims fail in either enumeration order.
func (s *logStage) inventory() (string, error) {
	dir, err := s.root.Open(".")
	if err != nil {
		return "", err
	}
	defer dir.Close()
	var creating string
	for {
		names, err := dir.Readdirnames(64)
		for _, name := range names {
			if !strings.HasPrefix(name, s.name+".pending-") {
				continue
			}
			target := &s.pending
			if strings.HasSuffix(name, ".new") {
				target = &creating
			}
			if *target != "" {
				return "", stagingHold(fmt.Sprintf("Multiple pending files %q and %q for %q", *target, name, s.witness), nil)
			}
			*target = name
		}
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return "", err
		}
	}
	if creating != "" && (s.pending == "" || creating != s.pending+".new") {
		return "", stagingHold(fmt.Sprintf("Unmatched temporary file %q for %q", creating, s.witness), nil)
	}
	if s.pending != "" {
		if err := s.matches(s.pending, s.lock); err != nil || !strings.HasPrefix(s.pending, s.prefix()) {
			return "", stagingHold(fmt.Sprintf("Pending file %q for %q does not match the opened lock", s.pending, s.witness), err)
		}
	}
	return creating, nil
}

func (s logStage) dropCreating(info os.FileInfo) error {
	name := s.pending + ".new"
	if err := s.matches(name, info); err != nil {
		return stagingHold(fmt.Sprintf("Temporary file %q differs from %q", name, s.witness), err)
	}
	return s.root.Remove(name)
}

func (s logStage) recover(sync func(*os.File) error) error {
	creating, err := s.inventory()
	if err != nil {
		return err
	}
	info, err := s.root.Lstat(s.witness)
	if errors.Is(err, os.ErrNotExist) {
		if s.pending == "" {
			return nil
		}
		if creating != "" {
			// An interrupt before mark leaves just the random temporary name
			// and its lock link. Preserve the unmarked file, even when empty.
			if err := s.quarantineEmpty(creating); err != nil {
				return err
			}
		}
		return s.release(sync)
	}
	if err != nil {
		return err
	}
	if s.pending == "" || !info.Mode().IsRegular() {
		return stagingHold(fmt.Sprintf("Witness %q lacks a matching regular file and pending claim", s.witness), nil)
	}
	f, err := s.root.Open(s.witness)
	if err != nil {
		return stagingHold(fmt.Sprintf("Cannot open %q to verify %q", s.witness, s.pending), err)
	}
	actual, err := f.Stat()
	if err == nil && !os.SameFile(info, actual) {
		err = ErrInvalidBootstrap
	}
	err = errors.Join(err, memberfs.CheckAttempt(f, s.pending))
	if runtime.GOOS == "windows" {
		err = errors.Join(err, f.Close())
	} else {
		defer f.Close()
	}
	if err != nil {
		return stagingHold(fmt.Sprintf("Witness %q has a missing or mismatched attempt attribute for %q", s.witness, s.pending), err)
	}
	if creating != "" {
		if err := s.dropCreating(info); err != nil {
			return err
		}
	}
	return s.reclaim(info, sync)
}

func (s logStage) quarantineEmpty(name string) error {
	info, err := s.root.Lstat(name)
	if err != nil || !info.Mode().IsRegular() || info.Size() != 0 {
		return stagingHold(fmt.Sprintf("Unverified partial log %q for %q", name, s.pending), err)
	}
	f, err := s.root.Open(name)
	if err != nil {
		return stagingHold(fmt.Sprintf("Cannot inspect partial log %q", name), err)
	}
	actual, statErr := f.Stat()
	attrErr := memberfs.CheckAttempt(f, s.pending)
	if errors.Is(attrErr, memberfs.ErrUnmarked) {
		attrErr = nil
	}
	if err := errors.Join(statErr, attrErr, f.Close()); err != nil || !os.SameFile(info, actual) {
		return stagingHold(fmt.Sprintf("Partial log %q does not match %q", name, s.pending), err)
	}
	if err := s.matches(name, info); err != nil {
		return stagingHold(fmt.Sprintf("Partial log %q changed before quarantine", name), err)
	}
	dir := ".bootstrap-quarantine-" + rand.Text()
	if err := s.root.Mkdir(dir, 0700); err != nil {
		return err
	}
	if err := s.root.Rename(name, filepath.Join(dir, name)); err != nil {
		return err
	}
	q, err := s.root.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer q.Close()
	return errors.Join((logStage{root: q}).syncParent((*os.File).Sync), s.syncParent((*os.File).Sync))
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
