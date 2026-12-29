package localfs

import (
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

// PunchHole deallocates file blocks without changing their logical offsets.
func PunchHole(file *os.File, offset, length int64) error {
	h := windows.Handle(file.Fd())
	var done uint32
	if err := windows.DeviceIoControl(h, windows.FSCTL_SET_SPARSE, nil, 0, nil, 0, &done, nil); err != nil {
		return err
	}
	span := [2]int64{offset, offset + length} // FILE_ZERO_DATA_INFORMATION
	return windows.DeviceIoControl(h, windows.FSCTL_SET_ZERO_DATA, (*byte)(unsafe.Pointer(&span)), uint32(unsafe.Sizeof(span)), nil, 0, &done, nil)
}
