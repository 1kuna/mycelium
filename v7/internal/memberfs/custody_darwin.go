package memberfs

import (
	"fmt"
	"os"
	"syscall"
)

func incarnation(_ *os.Root, _ string, info os.FileInfo) (string, error) {
	st := info.Sys().(*syscall.Stat_t)
	if st.Birthtimespec.Sec == 0 {
		return "", errNoBirth
	}
	return fmt.Sprintf("%x:%x:%x:%x", st.Dev, st.Ino, st.Birthtimespec.Sec, st.Birthtimespec.Nsec), nil
}
