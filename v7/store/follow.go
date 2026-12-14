package store

import (
	"context"
	"errors"

	"mycelium/v7/internal/paged"
)

// The writer only closes a channel. Copying, journal reads and conversion
// all run on the migration side, outside the queue lock.
func (d *DB) wakeReaders() {
	if d.advanced != nil {
		close(d.advanced)
		d.advanced = nil
	}
}

func (d *DB) waitAfter(ctx context.Context, seq uint64) error {
	d.wmu.Lock()
	if d.seq > seq {
		d.wmu.Unlock()
		return ctx.Err()
	}
	if d.advanced == nil {
		d.advanced = make(chan struct{})
	}
	changed := d.advanced
	d.wmu.Unlock()
	select {
	case <-ctx.Done():
		return context.Cause(ctx)
	case <-changed:
		return nil
	}
}

// FollowSeed drains journal records into the durable SQL copy even while
// conversion reads an earlier WAL snapshot. Once replay commits a record,
// seed_delta can drive projection recovery without retaining its source
// journal bytes. A stopped source can finish with a final CatchUp call.
func (j *Journal) FollowSeed(ctx context.Context, seed *DB, dst *paged.Store, ready func(paged.Root) error) error {
	if seed.role != migrationSeed {
		return errSeed
	}
	var pin string
	if err := seed.r.QueryRowContext(ctx, "SELECT pin FROM seed_pin WHERE singleton=1").Scan(&pin); err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			if err := j.db.waitAfter(ctx, seed.Seq()); err != nil {
				cancel(err)
				return
			}
			tail := j.db.Seq()
			for seed.Seq() < tail {
				if err := j.ReplayNext(ctx, seed); err != nil {
					cancel(err)
					return
				}
			}
			if err := j.AdvanceSeed(pin, seed.Seq()); err != nil {
				cancel(err)
				return
			}
		}
	}()
	defer func() { cancel(context.Canceled); <-done }()
	for {
		if err := seed.refreshProjection(ctx, dst, pin); err != nil {
			if errors.Is(err, context.Canceled) {
				return context.Cause(ctx)
			}
			return err
		}
		if err := dst.PrepareIndex(ctx); err != nil {
			return err
		}
		root := dst.Current()
		if ready != nil {
			if err := ready(root); err != nil {
				return err
			}
		}
		if err := seed.waitAfter(ctx, root.Sequence); err != nil {
			return err
		}
	}
}
