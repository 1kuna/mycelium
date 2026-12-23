//go:build !linux

package body

import "io"

func IsGuest() bool                  { return false }
func Guest(func(io.ReadWriteCloser)) {}
func Reexec()                        {}
