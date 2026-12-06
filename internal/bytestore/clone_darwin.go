package bytestore

import (
	"os"

	"golang.org/x/sys/unix"
)

// clone makes name a copy-on-write copy of src when the volume supports it.
var clone = func(root *os.Root, name string, src *os.File) error {
	dir, err := root.Open(".")
	if err == nil {
		err = unix.Fclonefileat(int(src.Fd()), int(dir.Fd()), name, unix.CLONE_NOFOLLOW)
		dir.Close()
	}
	return err
}
