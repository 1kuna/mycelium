package cli

import (
	"context"
	"errors"

	"mycelium/internal/myce"
)

func (a CLI) fleet(ctx context.Context, args []string) error {
	const usage = "usage: myce fleet upgrade [--release VERSION] [--urgency normal|critical] [--host HOST]"
	if len(args) == 0 {
		return errors.New(usage)
	}
	if args[0] != "upgrade" {
		return unknownCommand("fleet " + args[0])
	}
	f, authority := a.flags("fleet upgrade")
	var request myce.FleetUpgradeRequest
	f.StringVar(&request.Release, "release", "", "approved signed release (default: current approval)")
	f.StringVar(&request.Urgency, "urgency", "normal", "normal: take over running work or defer; critical: may stop work")
	f.StringVar(&request.Host, "host", "", "update only this host's worker service")
	if err := parseExactArgs(f, args[1:], 0, usage); err != nil {
		return err
	}
	return a.call(ctx, authority, "POST", "/api/fleet/upgrade", request)
}
