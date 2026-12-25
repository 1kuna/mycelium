// Package memberfs names a file or folder so that a copy of it gets another
// name: by its disk, its inode and when it was created.
package memberfs

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

var (
	ErrCopy      = errors.New("this is another file than the one opened")
	ErrVolumeID  = errors.New("persistent volume identity unavailable")
	ErrBirthTime = errors.New("filesystem did not supply an object creation time")
	ErrInode     = errors.New("filesystem did not supply an inode")
)

// DirectoryID names a folder, also after its disk was mounted again.
func DirectoryID(root *os.Root) (string, error) {
	parent, err := root.Stat(".")
	if err != nil {
		return "", err
	}
	return incarnation(root, ".", parent)
}

// Custody names the file called name in root, with its folder.
func Custody(root *os.Root, name string, expected os.FileInfo) (string, error) {
	if !filepath.IsLocal(name) || filepath.Base(name) != name || name == "." {
		return "", ErrCopy
	}
	dirID, err := DirectoryID(root)
	if err != nil {
		return "", err
	}
	current, err := root.Lstat(name)
	if err != nil {
		return "", err
	}
	if !current.Mode().IsRegular() || !os.SameFile(current, expected) {
		return "", ErrCopy
	}
	fileID, err := incarnation(root, name, current)
	return fmt.Sprintf("%s/%s/%s", dirID, fileID, name), err
}
