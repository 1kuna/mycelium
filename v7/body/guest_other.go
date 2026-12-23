//go:build !darwin && !linux

package body

import (
	"errors"
	"os"
)

func startGuest(string, string, Machine, *os.File) (guest, error) {
	return nil, errors.New("this machine can't run a guest yet")
}

// Guests reports whether the system lets this program start guests.
func Guests() bool { return false }
