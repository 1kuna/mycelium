package localfs

import (
	"os"
	"path/filepath"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

func Usage(path string) (free, total uint64, err error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, 0, err
	}
	err = windows.GetDiskFreeSpaceEx(name, &free, &total, nil)
	return free, total, err
}

// AllocatedBytes reports the device and allocated bytes of a uniquely
// linked regular file. Directory metadata does not earn a credit.
func AllocatedBytes(path string, info os.FileInfo) (device, bytes uint64) {
	if info.IsDir() {
		device, _ = Device(path)
		return device, 0
	}
	file, err := os.Open(path)
	if err != nil {
		return 0, 0
	}
	defer file.Close()
	handle := windows.Handle(file.Fd())
	var id windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &id); err != nil {
		return 0, 0
	}
	var stat struct {
		allocationSize int64
		endOfFile      int64
		numberOfLinks  uint32
		deletePending  byte
		directory      byte
		_              [2]byte
	}
	if err := windows.GetFileInformationByHandleEx(handle, windows.FileStandardInfo,
		(*byte)(unsafe.Pointer(&stat)), uint32(unsafe.Sizeof(stat))); err == nil &&
		stat.numberOfLinks == 1 && stat.allocationSize > 0 {
		bytes = uint64(stat.allocationSize)
	}
	return uint64(id.VolumeSerialNumber), bytes
}

func volumeRoot(path string) (string, error) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", err
	}
	name, err := windows.UTF16PtrFromString(resolved)
	if err != nil {
		return "", err
	}
	root := make([]uint16, 32768)
	if err := windows.GetVolumePathName(name, &root[0], uint32(len(root))); err != nil {
		return "", err
	}
	return windows.UTF16ToString(root), nil
}

func Volume(path string) (string, error) {
	root, err := volumeRoot(path)
	if err != nil {
		return "", err
	}
	name, err := windows.UTF16PtrFromString(root)
	if err != nil {
		return "", err
	}
	var id [64]uint16
	if err := windows.GetVolumeNameForVolumeMountPoint(name, &id[0], uint32(len(id))); err != nil {
		return "", err
	}
	return strings.ToLower(windows.UTF16ToString(id[:])), nil
}

// VolumeState includes the filesystem flags for the volume.
func VolumeState(path string) (id string, flags uint64, err error) {
	id, err = Volume(path)
	if err != nil {
		return "", 0, err
	}
	root, err := windows.UTF16PtrFromString(id)
	if err != nil {
		return "", 0, err
	}
	var fsFlags uint32
	err = windows.GetVolumeInformation(root, nil, 0, nil, nil, &fsFlags, nil, 0)
	return id, uint64(fsFlags), err
}

func Device(path string) (uint64, error) {
	root, err := volumeRoot(path)
	if err != nil {
		return 0, err
	}
	name, err := windows.UTF16PtrFromString(root)
	if err != nil {
		return 0, err
	}
	var serial uint32
	err = windows.GetVolumeInformation(name, nil, 0, &serial, nil, nil, nil, 0)
	return uint64(serial), err
}
