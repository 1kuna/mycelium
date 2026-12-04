package cli

import (
	"context"
	"errors"
	"flag"
	"io"
	"os"

	"mycelium/internal/myce"
)

const fleetUsage = "usage: myce fleet upgrade [--release VERSION] [--urgency normal|critical] [--host HOST]"
const fleetCloseUsage = "usage: myce fleet close --release-manifest FILE OPERATION"

func fleetCommand(ctx context.Context, args []string, out io.Writer) error {
	if len(args) > 0 {
		switch args[0] {
		case "upgrade":
			return fleetUpgradeCommand(ctx, args[1:], out)
		case "close":
			return fleetCloseCommand(ctx, args[1:], out)
		}
	}
	return errors.New(fleetUsage + "\n" + fleetCloseUsage)
}

func fleetUpgradeCommand(ctx context.Context, args []string, out io.Writer) error {
	f := flag.NewFlagSet("fleet upgrade", flag.ContinueOnError)
	authority := bindAuthority(f)
	release := f.String("release", "", "approved signed release (default: current approval)")
	urgency := f.String("urgency", "normal", "normal: take over running work or defer the worker update; critical: may stop work when takeover is impossible")
	host := f.String("host", "", "update only this host's worker service; the queue service and other hosts stay as they are")
	if err := parseExactArgs(f, args, 0, fleetUsage); err != nil {
		return err
	}
	client, err := authority.client()
	if err != nil {
		return err
	}
	request := myce.FleetUpgradeRequest{Urgency: *urgency, Release: *release, Host: *host}
	return printQueueResponse[myce.FleetUpgradeStatus](ctx, client, "POST", "/api/fleet/upgrade", request, out)
}

func fleetCloseCommand(ctx context.Context, args []string, out io.Writer) error {
	f := flag.NewFlagSet("fleet close", flag.ContinueOnError)
	authority := bindAuthority(f)
	manifest := f.String("release-manifest", "", "signed manifest for the restored worker release")
	if err := ParseFlags(f, args); err != nil {
		return err
	}
	if f.NArg() != 1 || *manifest == "" {
		return errors.New(fleetCloseUsage)
	}
	signed, err := os.ReadFile(*manifest)
	if err != nil {
		return err
	}
	client, err := authority.client()
	if err != nil {
		return err
	}
	request := myce.FleetCloseRequest{Operation: f.Arg(0), SignedRelease: signed}
	return printQueueResponse[myce.FleetUpgradeStatus](ctx, client, "POST", "/api/fleet/upgrade/close", request, out)
}
