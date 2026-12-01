package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"mycelium/internal/myce"
)

func workerEnvCommand(ctx context.Context, args []string, out io.Writer) error {
	if len(args) < 2 || args[0] != "env" || args[1] != "prune" {
		return errors.New("usage: myce worker env prune [--config FILE] [--environment-cache DIR] [--apply]")
	}
	f := flag.NewFlagSet("worker env prune", flag.ContinueOnError)
	config := f.String("config", "", "installed worker config")
	root := f.String("environment-cache", "", "prepared environment cache (default: installed worker cache)")
	address := f.String("queue", os.Getenv("MYCE_QUEUE"), "queue address (default: installed authority)")
	joining := f.String("joining-file", os.Getenv("MYCE_JOINING_FILE"), "private pinned joining authority")
	apply := f.Bool("apply", false, "remove unlocked, unreferenced environments unused for at least 24h")
	if err := f.Parse(args[2:]); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("worker env prune accepts no positional arguments")
	}
	report, err := myce.PruneInstalledEnvironments(ctx, *config, *joining, *address, os.Getenv("MYCE_TOKEN"), *root, *apply)
	if report == nil {
		return err
	}
	fmt.Fprintln(out, "KEY AGE SIZE_BYTES REFERENCED LOCKED RECENT REMOVED")
	for _, v := range report.Entries {
		fmt.Fprintf(out, "%s %s %d %t %t %t %t\n", v.Key, v.Age.Round(time.Second), v.Bytes, v.Referenced, v.Locked, v.Recent, v.Removed)
	}
	fmt.Fprintf(out, "apply=%t reclaimed_bytes=%d\n", report.Apply, report.ReclaimedBytes)
	return err
}
