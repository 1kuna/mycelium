//go:build !darwin && !linux

package files

import "errors"

func cloneFile(src, dst string) error { return errors.ErrUnsupported }
