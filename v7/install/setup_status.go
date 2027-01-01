package install

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"mycelium/v7/contract"
)

// waitForWorker only verifies the queue's report. An ordinary fleet job is
// subject to the owner's policy and is never part of joining the fleet.
func (s Setup) waitForWorker(ctx context.Context, out io.Writer) error {
	c, err := s.joinStatusClient()
	if err != nil {
		return err
	}
	ctx, stop := context.WithTimeout(ctx, 2*time.Minute)
	defer stop()
	var onHold bool
	for {
		var status contract.CompactStatus
		if err := c.Call(ctx, http.MethodGet, "/api/status?sections=machines", nil, &status); err != nil {
			if ctx.Err() != nil {
				return workerCheckinError(onHold, ctx.Err())
			}
			return fmt.Errorf("confirm this computer connected: %w", err)
		}
		onHold = false
		for _, m := range status.Machines {
			if m.ID != s.Node.Host {
				continue
			}
			onHold = m.State == "off"
			// Keep accepting the connected states reported by older queues.
			connected := m.Connected || m.State == "idle" || m.State == "busy" || m.State == "not lending"
			if m.Version == Version && connected {
				_, err := fmt.Fprintln(out, "The queue sees this computer connected and current.")
				return err
			}
		}
		if err := pause(ctx); err != nil {
			return workerCheckinError(onHold, err)
		}
	}
}

func workerCheckinError(onHold bool, err error) error {
	if onHold {
		return fmt.Errorf("the queue could not confirm a current check-in while this computer is off for maintenance. Older queues cannot report check-in separately from the hold. Update the queue and retry setup: %w", err)
	}
	return fmt.Errorf("the queue has not seen this computer connect with version %s: %w", Version, err)
}
