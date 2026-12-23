//go:build !linux && !windows

package follow

import (
	"context"
	"errors"

	"golang.org/x/sys/unix"
)

// Uname is what this system calls itself.
func Uname() [3]string { return uname() }

func uname() [3]string { return [3]string{} }

func newDisk(context.Context, string) ([]extent, error) { return nil, errors.New("not a donor") }

// clone copies a file without taking room for it.
func clone(from, to string) error { return unix.Clonefile(from, to, 0) }
