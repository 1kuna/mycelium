//go:build !linux

package files

import (
	"errors"
	"os"
)

func openColdRead(root *os.Root, path string, direct bool) (*os.File, []byte, func(), error) {
	if direct {
		return nil, nil, nil, errors.New("cold tier verification on a mounted share requires Linux direct I/O")
	}
	f, err := root.Open(path)
	return f, nil, func() {}, err
}

func coldUsage(root *os.Root) (free, total uint64, err error) {
	return usage(root.Name())
}
