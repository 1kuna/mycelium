package store

import (
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/windows"
)

// The Win32 SQLite VFS needs a drive path. Hold every ancestor without
// FILE_SHARE_DELETE, then compare the locked parent with the opened root.
func (f *seedFile) location(name string) (string, string, error) {
	path, err := filepath.EvalSymlinks(f.dir.Name())
	if err != nil {
		return "", "", err
	}
	if !filepath.IsAbs(path) {
		return "", "", errSeedDirectory
	}
	volume := filepath.VolumeName(path)
	dir := volume + "\\"
	for _, part := range strings.Split(strings.TrimPrefix(path, dir), "\\") {
		dir = filepath.Join(dir, part)
		ptr, err := windows.UTF16PtrFromString(dir)
		if err != nil {
			return "", "", err
		}
		h, err := windows.CreateFile(ptr, windows.GENERIC_READ, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE,
			nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
		if err != nil {
			return "", "", err
		}
		lock := os.NewFile(uintptr(h), dir)
		f.locks = append(f.locks, lock)
		info, err := lock.Stat()
		if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
			return "", "", errSeedDirectory
		}
	}
	info, err := f.dir.Stat()
	if err != nil {
		return "", "", err
	}
	locked, err := f.locks[len(f.locks)-1].Stat()
	if err != nil || !os.SameFile(locked, info) {
		return "", "", errSeedDirectory
	}
	db, err := sqlitePath(filepath.Join(path, name))
	return db, "", err
}
