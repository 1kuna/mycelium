package localfs

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

func ReservationPathKey(parent, target string) string {
	const caseSensitive = 11 // Darwin _PC_CASE_SENSITIVE
	target = norm.NFD.String(target)
	if sensitive, err := unix.Pathconf(parent, caseSensitive); err == nil && sensitive == 1 {
		return target
	}
	return cases.Fold().String(target)
}

func Preallocate(file *os.File, size int64) (bool, error) {
	store := unix.Fstore_t{Flags: unix.F_ALLOCATEALL, Posmode: unix.F_PEOFPOSMODE, Length: size}
	err := unix.FcntlFstore(file.Fd(), unix.F_PREALLOCATE, &store)
	if errors.Is(err, unix.ENOTSUP) || errors.Is(err, unix.EINVAL) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := file.Truncate(size); err != nil {
		return false, err
	}
	return hasAllocatedBlocks(file, size)
}
