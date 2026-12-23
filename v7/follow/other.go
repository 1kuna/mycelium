//go:build !linux && !windows

package follow

import (
	"context"
	"errors"

	"golang.org/x/sys/unix"
)

func uname() [3]string { return [3]string{} }

func newDisk(context.Context, string) ([]extent, error) { return nil, errors.New("not a donor") }

func makesDisks() string { return "" }

// clone copies a file without taking room for it.
func clone(from, to string) error { return unix.Clonefile(from, to, 0) }
