//go:build !linux

package probe

import (
	"context"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/runtime"
)

type memoryDevices struct{}

func (p *local) memoryReadings(ctx context.Context, devs []contract.Device, attempts []contract.Process) ([]contract.AttemptReading, map[string]uint64, time.Time) {
	readings := runtime.Readings(ctx, attempts)
	free, err := deviceFree(ctx, devs)
	if err != nil {
		p.emit(contract.SignalInventory)
	}
	return readings, free, time.Time{}
}
