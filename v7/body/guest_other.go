//go:build !darwin && !linux

package body

import (
	"errors"
	"os"
	"runtime"
)

// GuestOS is what processes from elsewhere find here.
const GuestOS = runtime.GOOS

func startGuest(string, string, int, uint64, []Share, string, bool, *os.File) (guest, error) {
	return nil, errors.New("this machine can't run a guest yet")
}
