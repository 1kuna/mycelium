package myce

import (
	"context"
	"errors"
	"time"
)

func resolveWorkerJoining(ctx context.Context, resolve func(context.Context) (Client, error), pause func(context.Context, time.Duration) error) (Client, error) {
	for {
		if err := ctx.Err(); err != nil {
			return Client{}, err
		}
		client, err := resolve(ctx)
		if !errors.Is(err, ErrLocalNetworkAccess) {
			return client, err
		}
		// A LaunchAgent must remain alive for macOS to present its consent alert.
		// Keep each retry bounded; cancellation still stops the owned service.
		if err := pause(ctx, 2*time.Second); err != nil {
			return Client{}, err
		}
	}
}
