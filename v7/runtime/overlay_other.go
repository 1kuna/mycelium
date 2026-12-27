//go:build !linux

package runtime

import (
	"context"
	"errors"

	"mycelium/v7/contract"
)

func (r *Runner) prepareVolatileOverlays(context.Context, contract.AttemptDirs, bool) ([]contract.EnvironmentOverlay, error) {
	return nil, errors.New("volatile temporary storage is unavailable on this platform")
}

func cleanupVolatileOverlays(*plan) {}
