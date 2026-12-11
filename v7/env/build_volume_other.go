//go:build !linux && !darwin

package env

import (
	"context"
	"errors"
)

var errBuildVolumeUnsupported = errors.New("worker has no bounded build volume support")

func checkBuildVolumeDependencies() error { return errBuildVolumeUnsupported }

func createBuildVolume(context.Context, string, string, uint64) error {
	return errBuildVolumeUnsupported
}

func unmountBuildVolume(context.Context, string) error { return errBuildVolumeUnsupported }
