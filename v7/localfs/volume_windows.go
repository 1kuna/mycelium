package localfs

import (
	"path/filepath"
	"strings"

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

// Windows does not launch protected image copies. Use the usual NTFS
// maximum cluster size for portable copy estimates.
func AllocationBlockSize(string) (uint64, error) { return 64 << 10, nil }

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
