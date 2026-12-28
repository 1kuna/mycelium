//go:build darwin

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

func (r *Runner) prepareNPMOverlay(context.Context, *plan, string, string) string { return "" }

func openNPMOverlay([]string) error { return errors.New("npm overlays require Linux") }
