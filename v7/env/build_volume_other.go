//go:build !linux && !darwin

package env

import (
	"context"
	"errors"

	"mycelium/v7/contract"
)

var errBuildVolumeUnsupported = errors.New("worker has no bounded build volume support")

const buildVolumeBacking = "staging"

func buildVolumeDependencyProblem() string { return errBuildVolumeUnsupported.Error() }

func createBuildVolume(context.Context, string, string, uint64, contract.DiskReservation) error {
	return errBuildVolumeUnsupported
}

func unmountBuildVolume(context.Context, string) error { return errBuildVolumeUnsupported }
