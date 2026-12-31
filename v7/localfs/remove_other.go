//go:build !darwin && !linux

package localfs

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

func RemoveInstalledTree(string, string) error {
	return errors.New("safe installed-state removal is supported on macOS and Linux")
}

func CheckRemoveMounts(string) error {
	return errors.New("safe installed-state removal is supported on macOS and Linux")
}

func RemoveTree(path string) error {
	parent, err := os.OpenRoot(filepath.Dir(path))
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer parent.Close()
	name := filepath.Base(path)
	if err := parent.RemoveAll(name); err != nil {
		if fixErr := MakeDirsRemovable(parent, name); fixErr != nil {
			return errors.Join(err, fixErr)
		}
		if err := parent.RemoveAll(name); err != nil {
			return err
		}
	}
	if _, err := parent.Lstat(name); !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("tree %q still present or unreadable after removal: %v", path, err)
	}
	return nil
}
