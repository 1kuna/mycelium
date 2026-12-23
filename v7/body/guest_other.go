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

// Intel reports whether guests here can run Intel programs.
func Intel() bool { return false }

// Guests reports whether the system lets this program start guests.
func Guests() bool { return true }
