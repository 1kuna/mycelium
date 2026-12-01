package myce

import (
	"context"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"
)

type sharedInputStaging struct {
	key       string
	done      chan struct{}
	ctx       context.Context
	withdrawn bool
	deadline  atomic.Int64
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

func (c *SharedInputCache) stageInputNamed(parent context.Context, key string, populate func(context.Context, string) error, publish func(string) error) (stageErr error) {
	if err := parent.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(parent)
	if ctx.Value(sharedInputTraceKey{}) == nil {
		ctx = context.WithValue(ctx, sharedInputTraceKey{}, &sharedInputTrace{detail: StagingCause{Operation: "shared_input", Stage: "prepare", PathClass: "cache"}})
	}
	defer func() { stageErr = tracedSharedError(ctx, stageErr) }()
	c.mu.Lock()
	for pending := range c.staging {
		select {
		case <-pending.done:
			delete(c.staging, pending)
		default:
			if pending.withdrawn || pending.ctx.Err() != nil {
				c.mu.Unlock()
				cancel()
				return errCheckpointIOPending
			}
		}
	}
	b := &sharedInputStaging{done: make(chan struct{}), ctx: ctx}
	if c.staging == nil {
		c.staging = map[*sharedInputStaging]struct{}{}
	}
	c.staging[b] = struct{}{}
	c.mu.Unlock()
	defer func() {
		// Serialize withdrawal (including stall) with registration before returning
		// control to an actor that releases the original use/build/execution locks.
		c.mu.Lock()
		b.withdrawn = true
		cancel()
		c.mu.Unlock()
		if c.afterStageCancel != nil {
			c.afterStageCancel()
		}
	}()
	wait := func(d time.Duration) { b.deadline.Store(c.cache.Clock.Now().Add(d).UnixNano()) }
	progress := func() { wait(checkpointAvailabilityStallBudget) }
	progress()
	ctx = context.WithValue(ctx, ioProgressKey{}, progress)
	ctx = context.WithValue(ctx, sharedInputWaitKey{}, wait)
	// Named stages retain resumable immutable prefixes. Anonymous test/scratch
	// stages keep the original disposable lifecycle. Each writer owns its build
	// lock through detached cancellation tails, independently of execution.
	stageKey := identityHash(ID())
	if key != "" {
		stageKey = identityHash("input-stage:" + key)
	}
	stage := filepath.Join(c.cache.Root, stageKey+".partial")
	result, consumed := make(chan error), make(chan struct{})
	completed := false
	defer func() {
		close(consumed)
		if completed {
			<-b.done
		}
	}()
	go func() {
		defer close(b.done)
		// Run after reservation/partial cleanup and build-lock release, including
		// detached cancellation tails. A copied heartbeat must not retain a
		// reservation whose writer has already exited.
		defer c.refreshCapacityIfTracked()
		if key == "" {
			defer os.Remove(filepath.Join(c.cache.Root, "locks", stageKey+".build"))
		}
		lock, err := c.cache.lock(ctx, stageKey+".build", syscall.LOCK_EX)
		if err == nil {
			defer unlockEnvironment(lock)
			defer func() {
				// Retain interrupted/space-refused prefixes for a later owner retry.
				// Integrity/invalid-source failures cannot become reusable identity.
				if key == "" || err != nil && contains([]string{"identity_mismatch", "invalid_source", "invalid_cache_entry", "invalid_input"}, stagingErrorName(err)) {
					_ = RemoveOwnedTree(stage)
				}
			}()
			err = os.MkdirAll(stage, 0700)
			if err == nil && key != "" {
				err = os.WriteFile(filepath.Join(stage, "resume"), []byte(key), 0600)
			}
			if err == nil {
				err = populate(ctx, stage)
			}
		}
		err = tracedSharedError(ctx, err)
		select {
		case result <- err:
			// Publication/cleanup must finish before the writer removes scratch.
			<-consumed
		case <-ctx.Done():
		}
	}()
	// Reuse the measured 30s operation-stall bound (#306/#308). Completed
	// metadata operations and copied bytes renew progress; there is no total cap.
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-result:
			completed = true
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				return err
			}
			traceSharedInput(ctx, "publish", "cache")
			return publish(stage)
		case <-tick.C:
			if c.cache.Clock.Now().UnixNano() >= b.deadline.Load() {
				return tracedSharedError(ctx, errCheckpointIOTimeout)
			}
		}
	}
}
