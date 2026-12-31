//go:build !darwin && !linux

package localfs

import (
	"errors"
	"os"
)

func Clone(src, dst string) error { return errors.ErrUnsupported }

func CloneFile(src *os.File, dst string) error { return errors.ErrUnsupported }
