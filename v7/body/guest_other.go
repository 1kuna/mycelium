//go:build !darwin && !linux

package body

import (
	"errors"
	"os"
	"runtime"
)

// GuestOS is what processes from elsewhere find here.
const GuestOS = runtime.GOOS

func startGuest(string, string, Machine, *os.File) (guest, error) {
	return nil, errors.New("this machine can't run a guest yet")
}

// Virtual says whether a guest here is a machine with a kernel of its own.
const Virtual = true

// Intel reports whether guests here can run Intel programs.
func Intel(string) bool { return false }
