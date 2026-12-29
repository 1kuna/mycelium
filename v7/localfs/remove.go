package localfs

import (
	"io/fs"
	"os"
)

// MountBoundaryError gives the full path of the mounted file or directory
// that stopped deletion.
type MountBoundaryError struct{ Path string }

func (e *MountBoundaryError) Error() string {
	return "cannot remove mounted filesystem at " + e.Path
}

// MakeDirsRemovable restores owner access without following links.
func MakeDirsRemovable(parent *os.Root, name string) error {
	return fs.WalkDir(parent.FS(), name, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.IsDir() {
			return err
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		if info.Mode().Perm()&0700 != 0700 {
			return parent.Chmod(path, info.Mode().Perm()|0700)
		}
		return nil
	})
}
