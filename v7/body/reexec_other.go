//go:build !linux

package body

// Gate limits how many processes a guest runs at once.
type Gate struct{}

func IsGuest() bool { return false }
func Reexec()       {}
