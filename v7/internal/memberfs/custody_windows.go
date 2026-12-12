package memberfs

import (
	"fmt"
	"os"

	"golang.org/x/sys/windows"
)

func incarnation(root *os.Root, name string, info os.FileInfo) (string, error) {
	f, err := root.Open(name)
	if err != nil {
		return "", err
	}
	defer f.Close()
	current, err := f.Stat()
	if err != nil {
		return "", err
	}
	if !os.SameFile(info, current) {
		return "", ErrMemberCopy
	}
	var st windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &st); err != nil {
		return "", err
	}
	if st.VolumeSerialNumber == 0 {
		return "", ErrVolumeID
	}
	if st.FileIndexLow == 0 && st.FileIndexHigh == 0 {
		return "", ErrUnstableIdentity
	}
	if st.CreationTime == (windows.Filetime{}) {
		return "", ErrBirthTime
	}
	return fmt.Sprintf("%x:%x:%x:%x", st.VolumeSerialNumber, st.FileIndexHigh, st.FileIndexLow, st.CreationTime.Nanoseconds()), nil
}
