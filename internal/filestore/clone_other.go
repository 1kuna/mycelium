//go:build !darwin && !linux

package filestore

import (
	"errors"
	"os"
)

func cloneFrom(*os.Root, string, *os.File) error { return errors.ErrUnsupported }
