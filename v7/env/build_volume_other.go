//go:build !linux && !darwin

package env

import (
	"context"
	"errors"
	"os"
)

var errBuildVolumeUnsupported = errors.New("worker has no bounded build volume support")

const buildVolumeBacking = "staging"

func buildVolumeDependencyProblem() string { return errBuildVolumeUnsupported.Error() }

const ballastChunk = 1
const ballastSplits = false

func allocatedBytes(string) (uint64, error)                 { return 0, errBuildVolumeUnsupported }
func allocateBallast(string, uint64) (*os.File, error)      { return nil, errBuildVolumeUnsupported }
func (v *buildVolume) create(context.Context, uint64) error { return errBuildVolumeUnsupported }

func unmountBuildVolume(context.Context, string) error { return errBuildVolumeUnsupported }

func abortBuildVolume(string) error { return nil }

func DetachStoppedMacBuildVolumes(context.Context, string) error { return nil }
