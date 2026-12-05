package myce

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
)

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
