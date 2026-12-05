package myce

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"mycelium/internal/jobfiles"
)

const checkpointQueueUnavailable = "queue_unavailable"

var errCheckpointQueueUnavailable = errors.New("queue unavailable during checkpoint transfer")

type checkpointRestoreTransferKey struct{}

// Each call owns one resumable blob transfer or one exact-attempt queue
// operation. Start the reconnect window at the first failure, so healthy
// transfers do not spend it. RestartGrace covers the observed 44-second
// listener gap in a managed takeover (#2635).
func (c Client) retryCheckpointTransfer(ctx context.Context, retryable func(error) bool, transfer func(Client) error) error {
	one := c.WithoutRetries()
	var until time.Time
	var last error
	var backoff retryBackoff
	for {
		if err := c.ownerError(ctx); err != nil {
			return err
		}
		started := c.clock().Now()
		if !until.IsZero() && !started.Before(until) {
			return fmt.Errorf("%w: %w", errCheckpointQueueUnavailable, last)
		}
		err := transfer(one)
		if stopped := c.ownerError(ctx); stopped != nil {
			return stopped
		}
		if err == nil {
			return nil
		}
		var local *fs.PathError
		var api *HTTPError
		if errors.Is(err, errFileTransferLocal) || errors.Is(err, jobfiles.ErrIntegrity) || errors.As(err, &local) ||
			errors.As(err, &api) && api.Code == "checkpoint_mirror_unavailable" ||
			!retryable(err) && !errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		now := c.clock().Now()
		if until.IsZero() {
			until = now.Add(RestartGrace)
		}
		last = err
		c.publication.failed(err)
		if remaining := until.Sub(now); remaining > 0 {
			delay := backoff.next(err, now.Sub(started), c.Jitter)
			if err := c.pause(ctx, min(delay, remaining)); err != nil {
				return err
			}
		}
	}
}
