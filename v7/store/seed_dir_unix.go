//go:build darwin || linux

package store

import (
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/unix"
)

func seedDirectoryID(dir *os.Root) (string, error) {
	info, err := dir.Stat(".")
	if err != nil {
		return "", err
	}
	stat := info.Sys().(*syscall.Stat_t)
	return fmt.Sprintf("%x:%x", stat.Dev, stat.Ino), nil
}

func (s seedStage) withDirectories(fn func(parent, private int) error) error {
	parent, err := s.parent.Open(".")
	if err != nil {
		return err
	}
	defer parent.Close()
	private, err := s.private.Open(".")
	if err != nil {
		return err
	}
	defer private.Close()
	return fn(int(parent.Fd()), int(private.Fd()))
}

func captureSeed(s seedStage) error {
	return s.withDirectories(func(parent, private int) error {
		return unix.Renameat(parent, filepath.Base(s.path), private, "seed.db.expired")
	})
}

func linkSeed(s seedStage, file string) error {
	return s.withDirectories(func(parent, private int) error {
		return unix.Linkat(private, file, parent, filepath.Base(s.path), 0)
	})
}
