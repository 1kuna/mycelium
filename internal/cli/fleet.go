package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"

	"mycelium/internal/myce"
)

const fleetCloseUsage = "usage: myce fleet close --config WORKER_CONFIG --release-manifest FILE OPERATION"

func (a CLI) fleet(ctx context.Context, args []string) error {
	const usage = "usage: myce fleet upgrade [--release VERSION] [--urgency normal|critical] [--host HOST]"
	if len(args) == 0 {
		return errors.New(usage + "\n" + fleetCloseUsage)
	}
	switch args[0] {
	case "close":
		return a.fleetClose(ctx, args[1:])
	case "upgrade":
	default:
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

func (a CLI) fleetClose(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("fleet close", flag.ContinueOnError)
	f.SetOutput(a.Err)
	config := f.String("config", "", "the recovered worker's installed config")
	manifest := f.String("release-manifest", "", "signed manifest for the restored worker release")
	if err := parsePositionals(f, args, 1, fleetCloseUsage); err != nil {
		return err
	}
	if *config == "" || *manifest == "" {
		return errors.New(fleetCloseUsage)
	}
	signed, err := os.ReadFile(*manifest)
	if err != nil {
		return err
	}
	closed, err := myce.CloseFleetUpgradeOnWorker(ctx, *config, f.Arg(0), signed)
	if err != nil {
		return err
	}
	return json.NewEncoder(a.Out).Encode(closed)
}
