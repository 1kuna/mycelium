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
