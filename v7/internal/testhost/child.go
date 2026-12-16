// Package testhost coordinates resource-intensive native test binaries.
package testhost

import (
	"fmt"
	"os"
	"os/exec"
)

const slotFD = "MYCE_TEST_SLOT_FD"

var suiteSlot *os.File

// InheritSlot keeps a replay or crash fixture inside its parent's test slot.
// A parent that exits early cannot release the slot while its fixture is live.
func InheritSlot(cmd *exec.Cmd) {
	if suiteSlot == nil {
		return
	}
	cmd.ExtraFiles = append(cmd.ExtraFiles, suiteSlot)
	cmd.Env = append(cmd.Environ(), fmt.Sprintf("%s=%d", slotFD, len(cmd.ExtraFiles)+2))
}
