//go:build !darwin && !linux

package localfs

import "errors"

func Clone(src, dst string) error { return errors.ErrUnsupported }
