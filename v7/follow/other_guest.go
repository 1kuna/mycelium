//go:build !linux

package follow

import "io"

// InGuest serves one connection of a guest, which is always Linux.
func InGuest(io.ReadWriteCloser) {}
