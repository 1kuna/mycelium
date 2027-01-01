package localfs

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/windows"
)

// CheckDataDrive applies the same fixed-drive and permission requirements
// to personal worker data and offered storage.
func CheckDataDrive(path string) error {
	root, err := volumeRoot(path)
	if err != nil {
		return err
	}
	name, err := windows.UTF16PtrFromString(root)
	if err != nil {
		return err
	}
	if windows.GetDriveType(name) != windows.DRIVE_FIXED {
		return errors.New("choose a fixed local data drive")
	}
	var fs [64]uint16
	if err := windows.GetVolumeInformation(name, nil, 0, nil, nil, nil, &fs[0], uint32(len(fs))); err != nil {
		return err
	}
	if windows.UTF16ToString(fs[:]) != "NTFS" {
		return errors.New("choose an NTFS volume for WSL and native job permissions")
	}
	return nil
}

func Usage(path string) (free, total uint64, err error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, 0, err
	}
	err = windows.GetDiskFreeSpaceEx(name, &free, &total, nil)
	return free, total, err
}

// Use a conservative cluster size for portable write estimates.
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

// FileDevice identifies the filesystem of an open file or directory.
func FileDevice(file *os.File) (uint64, error) {
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(file.Fd()), &info); err != nil {
		return 0, err
	}
	return uint64(info.VolumeSerialNumber), nil
}

// FileIdentity identifies an open file within its filesystem.
func FileIdentity(file *os.File) ([2]uint64, error) {
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(file.Fd()), &info); err != nil {
		return [2]uint64{}, err
	}
	index := uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow)
	return [2]uint64{uint64(info.VolumeSerialNumber), index}, nil
}

// VolumeUsage measures the local volume by the GUID of the held handle.
func VolumeUsage(file *os.File) (id string, free, total uint64, err error) {
	const volumeNameGUID = 1
	var buf [32768]uint16
	n, err := windows.GetFinalPathNameByHandle(windows.Handle(file.Fd()), &buf[0], uint32(len(buf)), volumeNameGUID)
	if err != nil {
		return "", 0, 0, err
	}
	if n >= uint32(len(buf)) {
		return "", 0, 0, windows.ERROR_INSUFFICIENT_BUFFER
	}
	prefix, _, ok := strings.Cut(windows.UTF16ToString(buf[:n]), "}\\")
	if !ok {
		return "", 0, 0, windows.ERROR_INVALID_NAME
	}
	id = strings.ToLower(prefix + "}\\")
	free, total, err = Usage(id)
	return id, free, total, err
}

// Writable can't be told from the directory alone on Windows.
func Writable(string) error { return nil }

func Allocated(info os.FileInfo) uint64 { return uint64(info.Size()) }

// LinkedInode can't be told from the entry alone on Windows.
func LinkedInode(os.FileInfo) any { return nil }

func OwnedBy(os.FileInfo, int) bool { return false }
