// Package testhost coordinates resource-intensive native test binaries.
package testhost

import (
	"os"
	"os/exec"
	"strconv"
	"strings"
)

const slotFD = "MYCE_TEST_SLOT_FD"

var suiteSlots []*os.File

// InheritSlot keeps a replay or crash fixture inside its parent's test slots.
// A parent that exits early cannot release the slots while its fixture is live.
func InheritSlot(cmd *exec.Cmd) {
	if len(suiteSlots) == 0 {
		return
	}
	descriptors := make([]string, 0, len(suiteSlots))
	for _, file := range suiteSlots {
		descriptors = append(descriptors, strconv.Itoa(len(cmd.ExtraFiles)+3))
		cmd.ExtraFiles = append(cmd.ExtraFiles, file)
	}
	cmd.Env = append(cmd.Environ(), slotFD+"="+strings.Join(descriptors, ","))
}
