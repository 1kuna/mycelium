package myce

import (
	"errors"

	"golang.org/x/sys/unix"
)

type cleanupMount struct {
	fsid  unix.Fsid
	mount string
}

func cleanupMountForFD(fd int) (cleanupMount, error) {
	var st unix.Statfs_t
	if err := unix.Fstatfs(fd, &st); err != nil {
		return cleanupMount{}, err
	}
	return cleanupMount{fsid: st.Fsid, mount: unix.ByteSliceToString(st.Mntonname[:])}, nil
}

func cleanupMountPoints() ([]string, error) {
	n, err := unix.Getfsstat(nil, unix.MNT_NOWAIT)
	if err != nil {
		return nil, err
	}
	table := make([]unix.Statfs_t, n+1)
	n, err = unix.Getfsstat(table, unix.MNT_NOWAIT)
	if err != nil {
		return nil, err
	}
	if n <= 0 || n >= len(table) {
		return nil, errors.New("cleanup mount table changed while reading")
	}
	mounts := make([]string, 0, n)
	for _, entry := range table[:n] {
		mounts = append(mounts, unix.ByteSliceToString(entry.Mntonname[:]))
	}
	return mounts, nil
}
