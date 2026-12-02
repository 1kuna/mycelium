package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"

	"mycelium/internal/authoring"
	"mycelium/internal/myce"
)

// Conversion changes authored files only. In particular it never registers a
// recipe, migrates a report, or changes a saved operation's frozen identity.
func adapterCommand(ctx context.Context, args []string, out, errOut io.Writer) error {
	if len(args) == 0 || args[0] != "convert" {
		return errors.New("usage: myce adapter convert --profile PATH | --extension DIR [--project NAME] [--target OS/ARCH/PLATFORM] [--default ENTRY] [--out PATH] [--apply]\n       myce adapter convert --inputs FILE [--apply]")
	}
	f := flag.NewFlagSet("adapter convert", flag.ContinueOnError)
	f.SetOutput(errOut)
	var sources []authoring.ConversionSource
	for _, kind := range []string{"profile", "extension"} {
		f.Func(kind, "explicit source (repeatable)", func(path string) error {
			if path == "" {
				return errors.New("source path cannot be empty")
			}
			sources = append(sources, authoring.ConversionSource{Kind: kind, Path: path})
			return nil
		})
	}
	inputs := f.String("inputs", "", "job spec or adapter whose shared_inputs and model_snapshots move into inputs")
	project := f.String("project", "", "project for extension-only conversion; must match profiles")
	def := f.String("default", "", "default entry (otherwise first name in sorted order)")
	path := f.String("out", "", "reviewed new output path; no write without --apply")
	apply := f.Bool("apply", false, "create --out exclusively; never overwrite")
	var targets []myce.ExecutionTarget
	f.Func("target", "explicit legacy target OS/ARCH/PLATFORM (repeatable)", func(value string) error {
		parts := strings.Split(value, "/")
		if len(parts) != 3 || !authoring.ValidName(parts[0]) || !authoring.ValidName(parts[1]) || !myce.ValidPlatform(parts[2]) {
			return errors.New("target must be exact OS/ARCH/PLATFORM")
		}
		t := myce.ExecutionTarget{OS: parts[0], Arch: parts[1], Platform: parts[2]}
		if slices.Contains(targets, t) {
			return fmt.Errorf("duplicate target %s", value)
		}
		targets = append(targets, t)
		return nil
	})
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if f.NArg() != 0 || (len(sources) == 0) == (*inputs == "") || *apply && *path == "" && *inputs == "" {
		return errors.New("conversion requires explicit --profile/--extension sources or one --inputs file; --apply requires --out PATH")
	}
	var plan authoring.Conversion
	var err error
	if *inputs != "" {
		if len(targets) > 0 || *project != "" || *def != "" || *path != "" {
			// A converted copy beside the original inside the source tree would
			// make the old file payload, change the default key and start a
			// second job; rewriting the file the job is run from keeps both.
			return errors.New("--inputs rewrites FILE in place with --apply so its default key and job stay the same; --out, --project, --target and --default belong to profile and extension conversion")
		}
		plan, err = authoring.ConvertInputs(*inputs)
	} else {
		var root string
		if root, err = os.Getwd(); err != nil {
			return err
		}
		plan, err = authoring.ConvertAdapter(ctx, authoring.ConversionOptions{
			Root: root, Sources: sources, Targets: targets, Project: *project,
			Default: *def, Output: *path,
		})
	}
	if err != nil {
		var refused *authoring.ConversionRefused
		if errors.As(err, &refused) {
			for _, problem := range refused.Problems {
				fmt.Fprintf(errOut, "Conversion refused: %v\n", problem)
			}
		}
		return err
	}
	for _, line := range plan.Notes {
		fmt.Fprintln(errOut, line)
	}
	if *inputs == "" {
		fmt.Fprintf(errOut, "Project: %s; default entry: %s. Review source roots, caller inputs and the YAML before apply. Existing profiles/extensions, queued jobs, keys, receipts and checkpoints are unchanged.\n", plan.Project, plan.Default)
	}
	if _, err = out.Write(plan.YAML); err != nil {
		return err
	}
	if *inputs != "" {
		if !*apply {
			fmt.Fprintf(errOut, "Plan: rewrite %s in place; no files written. Repeat with --apply after review.\n", *inputs)
			return nil
		}
		backup, err := plan.ApplyInPlace(*inputs)
		if err != nil {
			return err
		}
		if backup != "" {
			fmt.Fprintf(errOut, "Rewrote %s in place; previous version saved at %s. Its default key and job are unchanged.\n", *inputs, backup)
		}
		return nil
	}
	if !*apply {
		if *path != "" {
			fmt.Fprintf(errOut, "Plan: create %s; no files written. Repeat with --apply after review.\n", *path)
		}
		return nil
	}
	if err := plan.Write(ctx, *path); err != nil {
		return err
	}
	fmt.Fprintf(errOut, "Created %s exclusively.\n", *path)
	return nil
}
