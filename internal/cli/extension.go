package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"mycelium/internal/myce"
)

const extensionConvert = "convert each folder once with myce adapter convert --extension DIR --project PROJECT --out .mycelium/converted.yaml --apply, then run it with myce run --entry NAME (docs/adapter.md#move-extensions-to-entries)"

// extensionCommand keeps registration working for one release (MY-69): a
// translatable version is stored and its jobs run as entry jobs. Everything
// else in the retired command refuses with the convert steps.
func extensionCommand(args []string, out, errOut io.Writer) error {
	if len(args) == 0 || args[0] != "add" {
		return errors.New("myce extension is retired: adapter entries with variants replace extensions (MY-22); " + extensionConvert)
	}
	f := flag.NewFlagSet("extension add", flag.ContinueOnError)
	authority := bindAuthority(f)
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != 1 {
		return errors.New("usage: myce extension add FOLDER")
	}
	files, err := myce.ReadExtensionFolder(f.Arg(0))
	if err != nil {
		return err
	}
	client, err := authority.client()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	var registration myce.ExtensionRegistration
	if err := client.Call(ctx, "POST", "/api/extensions", map[string]any{"files": files}, &registration); err != nil {
		return err
	}
	for _, warning := range registration.Warnings {
		fmt.Fprintln(errOut, warning)
	}
	fmt.Fprintf(out, "registered %s (deprecated: %s)\n", f.Arg(0), extensionConvert)
	return nil
}
