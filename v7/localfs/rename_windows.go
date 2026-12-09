package localfs

import "golang.org/x/sys/windows"

// RenameDurable publishes a synced file or staged directory on one volume.
// FlushFileBuffers does not support the directory handles opened by os.Open.
// Request write-through on the rename itself instead.
func RenameDurable(from, to string) error {
	src, err := windows.UTF16PtrFromString(from)
	if err != nil {
		return err
	}
	dst, err := windows.UTF16PtrFromString(to)
	if err != nil {
		return err
	}
	return windows.MoveFileEx(src, dst, windows.MOVEFILE_REPLACE_EXISTING|windows.MOVEFILE_WRITE_THROUGH)
}

// SyncParent is implicit in RenameDurable on Windows.
func SyncParent(string) error { return nil }
