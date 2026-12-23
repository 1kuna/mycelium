//go:build !linux && !darwin

package env

import (
	"context"
	"errors"
)

var errBuildVolumeUnsupported = errors.New("worker has no bounded build volume support")

const buildVolumeBacking = "staging"

func buildVolumeDependencyProblem() string { return errBuildVolumeUnsupported.Error() }

func (v *buildVolume) create(context.Context) error { return errBuildVolumeUnsupported }
func (v *buildVolume) mount(context.Context) error  { return errBuildVolumeUnsupported }
func (v *buildVolume) settle() error                { return errBuildVolumeUnsupported }
func (v *buildVolume) extend(context.Context, uint64) (bool, error) {
	return false, errBuildVolumeUnsupported
}

func unmountBuildVolume(context.Context, string) error { return errBuildVolumeUnsupported }

func abortBuildVolume(string) error { return nil }
