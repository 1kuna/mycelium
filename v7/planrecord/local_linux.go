package planrecord

import (
	"errors"
	"fmt"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

func openLocal(dir string) (root *os.Root, lock *os.File, err error) {
	root, err = os.OpenRoot(dir)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if err != nil {
			if lock != nil {
				_ = lock.Close()
			}
			_ = root.Close()
		}
	}()
	lock, err = root.Open(".")
	if err != nil {
		return
	}
	info, err := lock.Stat()
	if err != nil {
		return root, lock, err
	}
	if stat, ok := info.Sys().(*syscall.Stat_t); !ok || stat.Uid != uint32(os.Geteuid()) || info.Mode().Perm() != 0o700 {
		return root, lock, errors.New("plan recording directory must be owned by the queue account and have mode 0700")
	}
	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(lock.Fd()), &fs); err != nil {
		return root, lock, err
	}
	switch uint32(fs.Type) {
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC, unix.BTRFS_SUPER_MAGIC, unix.TMPFS_MAGIC, unix.OVERLAYFS_SUPER_MAGIC:
	default:
		return root, lock, errors.New("plan recording requires a supported local filesystem")
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return root, lock, fmt.Errorf("cannot lock recording directory: %w", err)
	}
	return root, lock, nil
}
