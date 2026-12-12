package memberfs

import (
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

func volumeUUID(dir *os.File) ([16]byte, error) {
	request := unix.Attrlist{
		Bitmapcount: unix.ATTR_BIT_MAP_COUNT,
		Commonattr:  unix.ATTR_CMN_RETURNED_ATTRS,
		Volattr:     unix.ATTR_VOL_INFO | unix.ATTR_VOL_UUID,
	}
	// fgetattrlist returns a length, attribute_set_t and the requested UUID.
	var result struct {
		length                                uint32
		common, volume, directory, file, fork uint32
		uuid                                  [16]byte
	}
	_, _, errno := syscall.Syscall6(unix.SYS_FGETATTRLIST, dir.Fd(), uintptr(unsafe.Pointer(&request)),
		uintptr(unsafe.Pointer(&result)), unsafe.Sizeof(result), 0, 0)
	if errno != 0 {
		return [16]byte{}, errno
	}
	if uintptr(result.length) != unsafe.Sizeof(result) || result.volume&unix.ATTR_VOL_UUID == 0 {
		return [16]byte{}, ErrVolumeID
	}
	return result.uuid, nil
}

func birthTime(_ *os.File, _ string, st *syscall.Stat_t) (int64, int64, error) {
	return st.Birthtimespec.Sec, st.Birthtimespec.Nsec, nil
}
