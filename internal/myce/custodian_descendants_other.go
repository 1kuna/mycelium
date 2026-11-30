//go:build !darwin || !cgo

package myce

import (
	"errors"
	"runtime"
)

func custodianDescendantCheck() (func(bool) error, error) {
	if runtime.GOOS == "darwin" {
		return nil, errors.New("custodian resource coalition inspection requires cgo")
	}
	return nil, nil // Linux already verifies its cgroup in the runner.
}
