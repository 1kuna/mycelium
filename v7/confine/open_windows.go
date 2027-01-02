package confine

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"unsafe"

	"golang.org/x/sys/windows"
)

// Move is unavailable without a confined handle-based Windows rename.
func Move(dir, rel, dest string) error { return errors.ErrUnsupported }

// Open walks relative to an open directory handle, refusing reparse points,
// alternate streams and multiply linked files before reading any job bytes.
func Open(dir, rel string) (*os.File, error) {
	full := filepath.Join(dir, filepath.FromSlash(rel))
	fail := func(err error) (*os.File, error) {
		return nil, &fs.PathError{Op: "open", Path: full, Err: err}
	}
	if !clean(rel) || strings.ContainsAny(rel, "\\:") {
		return fail(fs.ErrInvalid)
	}
	failRoot := func(err error) (*os.File, error) {
		return nil, &fs.PathError{Op: "open", Path: dir, Err: err}
	}
	dirName, err := windows.UTF16PtrFromString(dir)
	if err != nil {
		return failRoot(err)
	}
	const read = windows.FILE_GENERIC_READ
	const share = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE
	root, err := windows.CreateFile(dirName, read, share, nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return failRoot(err)
	}
	defer windows.CloseHandle(root)
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(root, &info); err != nil {
		return failRoot(err)
	}
	if info.FileAttributes&(windows.FILE_ATTRIBUTE_DIRECTORY|windows.FILE_ATTRIBUTE_REPARSE_POINT) != windows.FILE_ATTRIBUTE_DIRECTORY {
		return failRoot(ErrNotRegular)
	}
	name, err := windows.NewNTUnicodeString(filepath.FromSlash(rel))
	if err != nil {
		return fail(err)
	}
	attributes := windows.OBJECT_ATTRIBUTES{
		RootDirectory: root, ObjectName: name, Attributes: windows.OBJ_CASE_INSENSITIVE | windows.OBJ_DONT_REPARSE,
	}
	attributes.Length = uint32(unsafe.Sizeof(attributes))
	var file windows.Handle
	err = windows.NtCreateFile(&file, read, &attributes, &windows.IO_STATUS_BLOCK{}, nil, 0, share, windows.FILE_OPEN,
		windows.FILE_NON_DIRECTORY_FILE|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	if err != nil {
		switch {
		case errors.Is(err, windows.STATUS_REPARSE_POINT_ENCOUNTERED),
			errors.Is(err, windows.STATUS_NOT_A_DIRECTORY), errors.Is(err, windows.STATUS_FILE_IS_A_DIRECTORY):
			return fail(ErrNotRegular)
		}
		if status, ok := err.(windows.NTStatus); ok {
			err = status.Errno()
		}
		return fail(err)
	}
	if err = windows.GetFileInformationByHandle(file, &info); err == nil {
		var typ uint32
		typ, err = windows.GetFileType(file)
		if err == nil && (typ != windows.FILE_TYPE_DISK || info.NumberOfLinks != 1 || info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0) {
			err = ErrNotRegular
		}
	}
	if err != nil {
		windows.CloseHandle(file)
		return fail(err)
	}
	return os.NewFile(uintptr(file), full), nil
}
