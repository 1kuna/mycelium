//go:build !darwin && !linux

package jobfiles

import (
	"errors"
	"os"
)

func cloneFrom(*os.Root, string, *os.File) error { return errors.ErrUnsupported }
