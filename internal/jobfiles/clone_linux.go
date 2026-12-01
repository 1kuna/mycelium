package jobfiles

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func cloneFrom(root *os.Root, name string, src *os.File) error {
	f, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = errors.Join(unix.IoctlFileClone(int(f.Fd()), int(src.Fd())), f.Close())
	if err != nil {
		return errors.Join(err, root.Remove(name))
	}
	return nil
}
