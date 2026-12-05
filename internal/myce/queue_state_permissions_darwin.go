package myce

import (
	"fmt"
	"os"
	"os/exec"
	"strings"

	"golang.org/x/sys/unix"
)

func openQueuePathForPermissions(path string) (*os.File, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	flags := unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC
	if info.IsDir() {
		flags |= unix.O_DIRECTORY
		if info.Mode().Perm()&0100 != 0 {
			// Darwin's O_SEARCH is O_DIRECTORY plus this flag. It opens a
			// searchable directory without asking to list its contents.
			flags |= 0x40000000
		}
	} else if info.Mode().IsRegular() && info.Mode().Perm()&0600 == 0200 {
		flags |= unix.O_WRONLY
	}
	fd, err := unix.Open(path, flags, 0)
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), path), nil
}

func chmodQueuePath(file *os.File, mode os.FileMode) error {
	return file.Chmod(mode)
}

func removeQueueACL(file *os.File, _ bool) error {
	// Use the same open file for ACL removal, even if its name changes.
	cmd := exec.Command("/bin/chmod", "-N", "/dev/fd/3")
	cmd.Env = []string{"LC_ALL=C"}
	cmd.ExtraFiles = []*os.File{file}
	if output, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("remove ACL: %w: %s", err, strings.TrimSpace(string(output)))
	}
	return nil
}
