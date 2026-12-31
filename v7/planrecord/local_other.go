//go:build !linux

package planrecord

import (
	"errors"
	"os"
)

func openLocal(string) (*os.Root, *os.File, error) {
	return nil, nil, errors.New("plan recording is supported on Linux queue hosts")
}
