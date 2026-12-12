//go:build linux || darwin

package memberfs

import (
	"errors"
	"fmt"
	"os"
	"syscall"
)

func incarnation(root *os.Root, name string, info os.FileInfo) (string, error) {
	dir, err := root.Open(".")
	if err != nil {
		return "", err
	}
	defer dir.Close()
	parent, err := dir.Stat()
	if err != nil {
		return "", err
	}
	volume, err := volumeUUID(dir)
	if err != nil {
		if errors.Is(err, ErrVolumeID) {
			return "", err
		}
		return "", errors.Join(ErrVolumeID, err)
	}
	st := info.Sys().(*syscall.Stat_t)
	sec, nsec, err := birthTime(dir, name, st)
	if err != nil {
		return "", err
	}
	return objectID(volume, parent.Sys().(*syscall.Stat_t), st, sec, nsec)
}

func objectID(volume [16]byte, parent, file *syscall.Stat_t, sec, nsec int64) (string, error) {
	// Device numbers only establish that the live object is on the
	// volume queried through the directory. They can change at remount.
	if parent.Dev != file.Dev {
		return "", ErrMemberCopy
	}
	if volume == ([16]byte{}) {
		return "", ErrVolumeID
	}
	if file.Ino == 0 {
		return "", ErrUnstableIdentity
	}
	if sec == 0 {
		return "", ErrBirthTime
	}
	return fmt.Sprintf("%x:%x:%x:%x", volume, file.Ino, sec, nsec), nil
}
