//go:build !linux

package body

import "io"

// Gate limits how many processes a guest runs at once.
type Gate struct{}

func IsGuest() bool                         { return false }
func Guest(func(io.ReadWriteCloser, *Gate)) {}
func Reexec()                               {}
