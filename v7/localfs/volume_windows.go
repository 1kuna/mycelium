package localfs

import (
	"os"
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

func HandleDevice(f *os.File) (uint64, error) {
	var serial uint32
	err := windows.GetVolumeInformationByHandle(windows.Handle(f.Fd()), nil, 0, &serial, nil, nil, nil, 0)
	return uint64(serial), err
}

func HandleReadOnly(f *os.File) (bool, error) {
	var flags uint32
	err := windows.GetVolumeInformationByHandle(windows.Handle(f.Fd()), nil, 0, nil, nil, &flags, nil, 0)
	return flags&windows.FILE_READ_ONLY_VOLUME != 0, err
}

func HandleUsage(f *os.File) (free, total uint64, id string, err error) {
	var path [32768]uint16
	n, err := windows.GetFinalPathNameByHandle(windows.Handle(f.Fd()), &path[0], uint32(len(path)), 0)
	if err != nil {
		return 0, 0, "", err
	}
	if n >= uint32(len(path)) {
		return 0, 0, "", os.ErrInvalid
	}
	err = windows.GetDiskFreeSpaceEx(&path[0], &free, &total, nil)
	if err != nil {
		return 0, 0, "", err
	}
	id, _ = Volume(windows.UTF16ToString(path[:n]))
	return free, total, id, nil
}
