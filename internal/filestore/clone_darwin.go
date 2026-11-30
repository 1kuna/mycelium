package filestore

import (
	"os"

	"golang.org/x/sys/unix"
)

func cloneFrom(root *os.Root, name string, src *os.File) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return unix.Fclonefileat(int(src.Fd()), int(dir.Fd()), name, 0)
}
