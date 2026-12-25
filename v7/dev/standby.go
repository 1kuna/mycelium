package dev

import (
	"context"
	"errors"

	"mycelium/v7/core"
	"mycelium/v7/standby"
)

// openStandby has the queue send its commits through a log other machines can
// hold, and waits until this machine may run it. Without that setting, it
// first folds an earlier log back into the database.
func (n *QueueNode) openStandby(ctx context.Context, config *core.Config) error {
	if n.cfg.Standby == nil {
		return standby.End(ctx, n.claim)
	}
	c := *n.cfg.Standby
	c.Queue = n.claim
	shipped, err := n.claim.Shipped()
	if err != nil {
		return err
	}
	if !c.Joins && !shipped {
		if err := n.claim.Plain(""); err != nil { // before an empty queue is made
			return err
		}
		db, err := n.claim.Open(config.Clock, nil) // creates or checks it, and folds in its WAL
		if err != nil {
			return err
		}
		if err := errors.Join(db.Close(), standby.Seed(c)); err != nil {
			return err
		}
	}
	if n.standby, err = standby.Start(c); err != nil {
		return err
	}
	config.Shipping, err = n.standby.Lead(ctx)
	config.Confirm = n.standby.Confirm
	return err
}

// release lets another process have the queue. Its database is closed.
func (n *QueueNode) release() error {
	if n.standby != nil {
		return n.standby.Close()
	}
	return n.claim.Close()
}
