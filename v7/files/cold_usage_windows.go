package files

import (
	"os"
	"unsafe"

	"golang.org/x/sys/windows"

	"mycelium/v7/localfs"
)

var getDiskFreeSpace = windows.NewLazySystemDLL("kernel32.dll").NewProc("GetDiskFreeSpaceW")

func coldUsage(root *os.Root) (free, total uint64, err error) {
	dir, err := root.Open(".")
	if err != nil {
		return 0, 0, err
	}
	defer dir.Close()
	_, free, total, err = localfs.VolumeUsage(dir)
	return free, total, err
}

func coldAllocation(root *os.Root) (uint64, error) {
	dir, err := root.Open(".")
	if err != nil {
		return 0, err
	}
	defer dir.Close()
	id, _, _, err := localfs.VolumeUsage(dir)
	if err != nil {
		return 0, err
	}
	name, err := windows.UTF16PtrFromString(id)
	if err != nil {
		return 0, err
	}
	var sectors, bytes, free, total uint32
	ok, _, err := getDiskFreeSpace.Call(uintptr(unsafe.Pointer(name)), uintptr(unsafe.Pointer(&sectors)),
		uintptr(unsafe.Pointer(&bytes)), uintptr(unsafe.Pointer(&free)), uintptr(unsafe.Pointer(&total)))
	if ok == 0 {
		return 0, err
	}
	return uint64(sectors) * uint64(bytes), nil
}
