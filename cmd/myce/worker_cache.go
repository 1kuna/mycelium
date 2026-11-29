package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"io"

	"mycelium/internal/myce"
)

func workerCacheCommand(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 || args[0] != "prune" {
		return errors.New("usage: myce worker cache prune --state-dir DIR [--apply]")
	}
	f := flag.NewFlagSet("worker cache prune", flag.ContinueOnError)
	stateDir := f.String("state-dir", "", "running worker's local state directory")
	apply := f.Bool("apply", false, "remove eligible cache entries")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if *stateDir == "" || f.NArg() != 0 {
		return errors.New("worker cache prune requires --state-dir DIR and no positional arguments")
	}
	report, err := myce.PruneWorkerCache(ctx, *stateDir, *apply)
	if report.Entries == nil {
		return err
	}
	encoder := json.NewEncoder(out)
	encoder.SetIndent("", "  ")
	return errors.Join(err, encoder.Encode(report))
}
