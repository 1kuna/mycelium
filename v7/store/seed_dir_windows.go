package store

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/windows"
)

func seedDirectoryID(dir *os.Root) (string, error) {
	f, err := dir.Open(".")
	if err != nil {
		return "", err
	}
	defer f.Close()
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); err != nil {
		return "", err
	}
	return fmt.Sprintf("%x:%x:%x", info.VolumeSerialNumber, info.FileIndexHigh, info.FileIndexLow), nil
}

// Deny rename/delete of the private directory for the duration of the
// two-name operation. Verify the locked handle against both opened roots.
func (s seedStage) withPrivateName(fn func(string) error) error {
	name, err := windows.UTF16PtrFromString(s.private.Name())
	if err != nil {
		return err
	}
	h, err := windows.CreateFile(name, windows.GENERIC_READ, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
		nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return err
	}
	f := os.NewFile(uintptr(h), s.private.Name())
	defer f.Close()
	locked, err := f.Stat()
	if err != nil {
		return err
	}
	original, err := s.private.Stat(".")
	if err != nil {
		return err
	}
	dir := ".queue-seed-" + s.id
	current, err := s.parent.Lstat(dir)
	if err != nil {
		return err
	}
	if !os.SameFile(locked, original) || !os.SameFile(locked, current) {
		return errSeedCleanup
	}
	return fn(dir)
}

func captureSeed(s seedStage) error {
	return s.withPrivateName(func(dir string) error {
		return s.parent.Rename(filepath.Base(s.path), filepath.Join(dir, "seed.db.expired"))
	})
}

func linkSeed(s seedStage, file string) error {
	return s.withPrivateName(func(dir string) error {
		return s.parent.Link(filepath.Join(dir, file), filepath.Base(s.path))
	})
}
