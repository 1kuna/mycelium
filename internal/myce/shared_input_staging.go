package myce

import (
	"context"
	"sync/atomic"
	"time"
)

type sharedInputStaging struct {
	key      string
	done     chan struct{}
	ctx      context.Context
	deadline atomic.Int64
}

type sharedInputWaitKey struct{}

// A local sync can be in progress without reporting bytes, particularly while
// a colocated queue shuts down or opens its database. Keep the original writer
// and its build lock for one restart window beyond the ordinary stall budget.
// A failed sync still returns its errno and publication still requires success.
func syncSharedInput(ctx context.Context, sync func() error) error {
	if wait, ok := ctx.Value(sharedInputWaitKey{}).(func(time.Duration)); ok {
		wait(checkpointAvailabilityStallBudget + RestartGrace)
		defer wait(checkpointAvailabilityStallBudget)
	}
	return sync()
}

func sharedInputProgress(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if progress, ok := ctx.Value(ioProgressKey{}).(func()); ok {
		progress()
	}
	return ctx.Err()
}

func sharedInputPath(ctx context.Context, root, relative string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	path, err := confinedPath(root, relative)
	if err == nil {
		err = sharedInputProgress(ctx)
	}
	return path, err
}

// watchBundle lets an attempt stop while an uninterruptible source syscall is
// still returning. The detached goroutine retains its own per-bundle locks.
func (c *SharedInputCache) watchBundle(parent context.Context, key string, build func(context.Context) (string, error)) (string, error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	c.mu.Lock()
	for pending := range c.staging {
		select {
		case <-pending.done:
			delete(c.staging, pending)
		default:
			if pending.key == key && pending.ctx.Err() != nil {
				c.mu.Unlock()
				return "", errCheckpointIOPending
			}
		}
	}
	pending := &sharedInputStaging{key: key, done: make(chan struct{}), ctx: ctx}
	if c.staging == nil {
		c.staging = map[*sharedInputStaging]struct{}{}
	}
	c.staging[pending] = struct{}{}
	c.mu.Unlock()
	wait := func(d time.Duration) { pending.deadline.Store(c.cache.Clock.Now().Add(d).UnixNano()) }
	progress := func() { wait(checkpointAvailabilityStallBudget) }
	progress()
	ctx = context.WithValue(ctx, ioProgressKey{}, progress)
	ctx = context.WithValue(ctx, sharedInputWaitKey{}, wait)
	type buildResult struct {
		path string
		err  error
	}
	finished := make(chan buildResult, 1)
	go func() {
		defer close(pending.done)
		defer c.refreshCapacityIfTracked()
		path, err := build(ctx)
		finished <- buildResult{path, err}
	}()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	defer func() {
		cancel()
		if c.afterStageCancel != nil {
			c.afterStageCancel()
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case result := <-finished:
			if err := ctx.Err(); err != nil {
				return "", err
			}
			<-pending.done
			return result.path, result.err
		case <-tick.C:
			if c.cache.Clock.Now().UnixNano() >= pending.deadline.Load() {
				return "", tracedSharedError(ctx, errCheckpointIOTimeout)
			}
		}
	}
}
