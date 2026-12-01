package installation

import (
	"context"
	"errors"
	"time"
)

// Enrollment coordinates local activation with two queue observations: the
// authorized drain before replacement and the installed session's readiness.
type Enrollment struct {
	State   string
	Plan    Plan
	Manager Manager

	// A fresh worker leaves Drain unset. Existing workers must keep their
	// drain recovery state until the new installation passes readiness.
	Drain *DrainRecovery
	Owner string
	Ready func(context.Context) error
	// PreviousReady proves that a restored release can take work.
	PreviousReady func(context.Context) error
	Wait          func(context.Context) error
}

func (e Enrollment) Apply(ctx context.Context) error {
	if e.Ready == nil {
		return errors.New("enrollment requires an installed-session readiness check")
	}
	if e.Drain == nil {
		if err := Apply(ctx, e.State, e.Plan, e.Manager); err != nil {
			return err
		}
		// First activation can await local consent across invocations.
		return e.Ready(ctx)
	}
	if e.PreviousReady == nil {
		return errors.New("replacement requires a restored-session readiness check")
	}
	owned, err := e.Drain.Start(ctx, e.Owner)
	if err != nil {
		return err
	}
	if err := e.waitForDrain(ctx, owned); err != nil {
		return errors.Join(err, e.resumeIfReady(ctx, owned))
	}
	install, err := Begin(ctx, e.State, e.Plan, e.Manager)
	if err != nil {
		return errors.Join(err, e.resumeIfReady(ctx, owned))
	}
	if err = e.Ready(ctx); err != nil {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
		defer cancel()
		if restore := install.Rollback(cleanup); restore != nil {
			return errors.Join(err, restore)
		}
		return errors.Join(err, e.resumeIfReady(cleanup, owned))
	}
	if err := install.Commit(); err != nil {
		return err
	}
	return e.Drain.Finish(ctx, owned)
}

func (e Enrollment) waitForDrain(ctx context.Context, owned DrainStatus) error {
	for {
		status, err := e.Drain.Queue.Observe(ctx, e.Drain.Host)
		if err != nil {
			return err
		}
		if status.Mode != owned.Mode || owned.Owner != "" &&
			(status.Owner != owned.Owner || !status.Updated.Equal(owned.Updated)) {
			return errors.New("maintenance changed while waiting for enrollment")
		}
		if status.Quiescent || owned.Unregistered && status.Unregistered {
			return nil
		}
		if e.Wait == nil {
			return errors.New("maintenance is waiting for custody release")
		}
		if err := e.Wait(ctx); err != nil {
			return err
		}
	}
}

func (e Enrollment) resumeIfReady(ctx context.Context, owned DrainStatus) error {
	if owned.Owner == "" {
		return nil
	}
	verify, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	defer cancel()
	if err := e.PreviousReady(verify); err != nil {
		return err
	}
	return e.Drain.Finish(verify, owned)
}
