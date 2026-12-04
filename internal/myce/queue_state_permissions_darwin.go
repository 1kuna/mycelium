package myce

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"strconv"
	"strings"
	"syscall"
)

func checkQueueDirectoryACL(dir *os.File, info os.FileInfo) error {
	// macOS ACL grants are independent of the mode bits. The system ls
	// decodes them, including on volumes where an ACL is not an xattr.
	cmd := exec.Command("/bin/ls", "-ldeb", "--", dir.Name())
	cmd.Env = []string{"LC_ALL=C"}
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("inspect ACL: %w", err)
	}
	_, entries, _ := strings.Cut(string(out), "\n")
	for _, entry := range strings.Split(strings.TrimSpace(entries), "\n") {
		_, rule, _ := strings.Cut(entry, ": ")
		principal, _, grant := strings.Cut(rule, " allow ")
		if !grant {
			continue
		}
		if strings.HasPrefix(principal, "user:") {
			owner, err := user.LookupId(strconv.FormatUint(uint64(info.Sys().(*syscall.Stat_t).Uid), 10))
			if err == nil && principal == "user:"+owner.Username {
				continue
			}
		}
		return errors.New("ACL can grant access to other users; remove the ACL")
	}
	return nil
}
