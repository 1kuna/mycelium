package dev

import (
	"context"

	"mycelium/v7/core"
	"mycelium/v7/standby"
	"mycelium/v7/store"
)

// openStandby has the queue send its commits through a log other machines can
// hold, and waits until this machine may run it. Without that setting, it
// first folds an earlier log back into the database.
func (n *QueueNode) openStandby(ctx context.Context, config *core.Config) error {
	if n.cfg.Standby == nil {
		return standby.End(ctx, config.DB)
	}
	c := *n.cfg.Standby
	c.DB = config.DB
	if !c.Joins && !standby.Seeded(c.DB) {
		db, err := store.Open(c.DB, config.Clock) // creates or checks it, and folds in its WAL
		if err != nil {
			return err
		}
		if err := db.Close(); err != nil {
			return err
		}
		if err := standby.Seed(c); err != nil {
			return err
		}
	}
	var err error
	if n.standby, err = standby.Start(c); err != nil {
		return err
	}
	if config.Shipping, err = n.standby.Lead(ctx); err != nil {
		n.closeStandby()
	}
	return err
}

func (n *QueueNode) closeStandby() error {
	if n.standby == nil {
		return nil
	}
	return n.standby.Close()
}
