package bytestore

import (
	"os"

	"golang.org/x/sys/unix"
)

// clone makes name a reflink of src when the volume supports it.
var clone = func(root *os.Root, name string, src *os.File) error {
	dst, err := root.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = unix.IoctlFileClone(int(dst.Fd()), int(src.Fd()))
	if closeErr := dst.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		root.Remove(name)
	}
	return err
}
