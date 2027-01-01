package localfs

import (
	"errors"
	"os"
)

// HeldLock is a file this process has locked. Close releases the lock at
// once. Closing the file alone does not: a process being started holds a
// copy of it until it runs its own program.
type HeldLock struct{ *os.File }

func (l *HeldLock) Close() error { return errors.Join(unlock(l.File), l.File.Close()) }

// TryLockCurrent rejects a lock opened before its containing state was retired.
func TryLockCurrent(f *os.File) error {
	if err := TryLock(f); err != nil {
		return err
	}
	opened, err := f.Stat()
	if err != nil {
		return err
	}
	current, err := os.Stat(f.Name())
	if err != nil {
		return err
	}
	if !os.SameFile(opened, current) {
		return errors.New("state lock was replaced while opening it")
	}
	return nil
}
