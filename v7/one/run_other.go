//go:build !linux

package one

import (
	"os"
	"os/exec"
)

// Guest and Reexec belong to Linux, where children can run elsewhere.
func Guest()  {}
func Reexec() {}

// Run runs the command here: no other machine can show it a Mac's or a
// Windows machine's files yet.
func Run(args []string) (int, error) {
	if off() {
		return 2, ErrOff
	}
	path, err := exec.LookPath(args[0])
	if err != nil {
		return 127, err
	}
	return replace(path, args, os.Environ())
}
