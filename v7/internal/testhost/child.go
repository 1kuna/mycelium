// Package testhost coordinates resource-intensive native test binaries.
package testhost

import (
	"os"
	"os/exec"
	"strconv"
)

const slotFD = "MYCE_TEST_SLOT_FD"

var suiteSlot *os.File

// InheritSlot keeps a replay or crash fixture inside its parent's test slot.
// A parent that exits early cannot release the slot while its fixture is live.
func InheritSlot(cmd *exec.Cmd) {
	if suiteSlot == nil {
		return
	}
	cmd.Env = append(cmd.Environ(), slotFD+"="+strconv.Itoa(len(cmd.ExtraFiles)+3))
	cmd.ExtraFiles = append(cmd.ExtraFiles, suiteSlot)
}
