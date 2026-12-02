package cli

import (
	"context"
	"errors"
	"flag"
	"io"

	"mycelium/internal/myce"
)

const fleetUsage = "usage: myce fleet upgrade [--release VERSION] [--urgency normal|critical] [--host HOST]"

func fleetCommand(ctx context.Context, args []string, out io.Writer) error {
	if len(args) > 0 && args[0] == "lease" {
		return myce.RemovedProductionLease()
	}
	if len(args) == 0 || args[0] != "upgrade" {
		return errors.New(fleetUsage)
	}
	f := flag.NewFlagSet("fleet upgrade", flag.ContinueOnError)
	authority := bindAuthority(f)
	release := f.String("release", "", "approved signed release (default: current approval)")
	urgency := f.String("urgency", "normal", "normal: take over running work or defer the worker update; critical: may stop work when takeover is impossible")
	host := f.String("host", "", "update only this host's worker service; the queue service and other hosts stay as they are")
	if err := parseExactArgs(f, args[1:], 0, fleetUsage); err != nil {
		return err
	}
	client, err := authority.client()
	if err != nil {
		return err
	}
	request := myce.FleetUpgradeRequest{Urgency: *urgency, Release: *release, Host: *host}
	return printQueueResponse[myce.FleetUpgradeStatus](ctx, client, "POST", "/api/fleet/upgrade", request, out)
}
