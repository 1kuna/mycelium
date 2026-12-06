//go:build !darwin && !linux

package bytestore

import (
	"errors"
	"os"
)

func clone(*os.Root, string, *os.File) error { return errors.ErrUnsupported }
