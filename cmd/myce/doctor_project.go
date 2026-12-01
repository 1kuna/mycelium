package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

// Project diagnosis shares run's decoder/source contract and resolve's read-only
// request. It never invokes installation probes, commands from the adapter,
// result checks, uploads or worker NAS inspections.
func projectDoctor(ctx context.Context, args []string, out, errOut io.Writer) error {
	return projectDoctorWithAuthority(ctx, args, out, errOut, func(f clientFlags) (myce.Client, error) { return f.client() })
}

func projectDoctorWithAuthority(ctx context.Context, args []string, out, errOut io.Writer, authority func(clientFlags) (myce.Client, error)) error {
	f := flag.NewFlagSet("doctor --project", flag.ContinueOnError)
	var optionOutput bytes.Buffer
	f.SetOutput(&optionOutput)
	project := f.Bool("project", false, "diagnose a consumer project, read-only; no installation checks or changes")
	adapter := f.String("adapter", ".mycelium/adapter.yaml", "project adapter (paths resolve from the current project directory, as with run)")
	entry := f.String("entry", "", "adapter entry (default: adapter default)")
	asJSON := f.Bool("json", false, "structured checks and next action")
	credentials := installedClientFlags(f)
	if err := f.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, writeErr := io.WriteString(errOut, authoring.RedactDiagnosis(optionOutput.String(), os.Getenv("MYCE_TOKEN"), *credentials.token, *credentials.queue, *credentials.config, *credentials.joining))
			return writeErr
		}
		return waitError(2, "invalid project doctor options; use myce doctor --project --help")
	}
	if !*project || f.NArg() != 0 {
		return waitError(2, "usage: myce doctor --project [--adapter FILE] [--entry NAME] [--json]")
	}
	privateValues := []string{os.Getenv("MYCE_TOKEN"), *credentials.token, *credentials.queue, *credentials.config, *credentials.joining}
	report := authoring.DiagnoseProject(ctx, *adapter, *entry, func() (myce.Client, error) {
		return authority(credentials)
	}, privateValues...)
	if *asJSON {
		if err := json.NewEncoder(out).Encode(report); err != nil {
			return err
		}
	} else {
		fmt.Fprintf(out, "Project %s; next owner: %s; action: %s\n", report.State, report.Owner, report.Action)
		for _, c := range report.Checks {
			fmt.Fprintf(out, "  %s: %s — %s", c.Name, c.State, c.Action)
			if c.Owner != "" {
				fmt.Fprintf(out, " (owner: %s)", c.Owner)
			}
			if c.Evidence != "" {
				fmt.Fprintf(out, "; %s", c.Evidence)
			}
			fmt.Fprintln(out)
		}
	}
	if report.State == "blocked" {
		return waitError(1, "project diagnosis found a blocker")
	}
	return nil
}
