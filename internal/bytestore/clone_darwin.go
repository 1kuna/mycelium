package bytestore

import (
	"os"

	"golang.org/x/sys/unix"
)

// clone makes name a copy-on-write copy of src, when the volume supports it.
func clone(root *os.Root, name string, src *os.File) error {
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	return unix.Fclonefileat(int(src.Fd()), int(dir.Fd()), name, 0)
}
