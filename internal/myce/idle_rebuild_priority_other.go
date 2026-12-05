//go:build !linux && !darwin

package myce

import "errors"

func lowerIdleRebuildIOPriority() error {
	return errors.New("OS does not support background I/O priority")
}
