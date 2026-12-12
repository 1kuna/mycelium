package procenv

import (
	"os"
	"os/exec"
)

const BackgroundArg = "__myce_background"

// Background wraps the resolved executable, preserving its argv, file
// descriptors and environment. RunChild sets priority before exec so even
// the first threads created by a multithreaded program inherit it.
func Background(cmd *exec.Cmd) {
	if cmd.Err != nil {
		return
	}
	self, err := os.Executable()
	if err != nil {
		cmd.Err = err
		return
	}
	cmd.Args = append([]string{self, BackgroundArg, cmd.Path}, cmd.Args...)
	cmd.Path = self
}
