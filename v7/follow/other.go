//go:build !linux && !windows

package follow

import (
	"context"
	"errors"

	"golang.org/x/sys/unix"
)

func newDisk(context.Context, string) ([]extent, error) { return nil, errors.New("not a donor") }

func makesDisks() string { return "" }

// clone copies a disk without copying what it holds.
func clone(from, to string) error { return unix.Clonefile(from, to, 0) }
