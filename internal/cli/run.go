package cli

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"mycelium/internal/authoring"
	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"
)

type runEntry struct {
	Authority
	Adapter, Entry, Key, OutDir string
	Args                        []string
	Inputs                      map[string]string
	Overrides                   authoring.SubmissionOverrides
	Wait                        bool
	Notify                      string
}

func (a CLI) run(ctx context.Context, args []string) (resultErr error) {
	f, auth := a.flags("run")
	entryPlatform := f.String("platform", "", "narrow an adapter entry to one allowed platform")
	gpu := f.String("gpu", "", "required accelerator: cuda, xpu or metal (default: CPU only)")
	cpu := f.Int("cpu", 0, "runtime thread hint; omit to use the default")
	project := f.String("project", "default", "project")
	class := f.String("class", "", "job class (default: experiment)")
	deadline := f.String("deadline", "", "RFC3339 deadline (required for deadline priority/class)")
	name := f.String("name", "", "job name (default: command basename)")
	detach := f.Bool("detach", false, "print job ID and return without waiting")
	wait := f.Bool("wait", false, "with an adapter entry: wait, stream logs and return the command's exit code (125: Mycelium/run failure; 126: detached, job continues)")
	outDir := f.String("out", "", "download verified outputs into DIR after success; implies --wait")
	var outputs []string
	f.Func("output", "inline command output NAME to return with --out (repeatable)", func(value string) error {
		outputs = append(outputs, value)
		return nil
	})
	adapter := f.String("adapter", "", "project adapter YAML (default: .mycelium/adapter.yaml)")
	entry := f.String("entry", "", "named adapter entry (default: adapter default)")
	supersedes := f.String("supersedes", "", "replace this same-project job for completion notification (does not cancel execution)")
	key := f.String("key", "", "submission key (entries default to content-derived; reuse to recover)")
	notify := f.String("notify", os.Getenv("MYCE_NOTIFY"), "completion webhook target registered for this project")
	var inputFlags []string
	f.Func("input", "per-submission file DEST=PATH (repeatable; requires an adapter entry)", func(value string) error {
		inputFlags = append(inputFlags, value)
		return nil
	})
	if err := f.Parse(args); err != nil {
		return err
	}
	// --wait and --out opt into the run_wait.go exit contract.
	waitMode := *wait || *outDir != ""
	if *notify != "" {
		if !myce.ValidCompletionTarget(*notify) {
			return failure(64, "--notify requires a registered target name")
		}
		ctx = myce.WithCompletionTarget(ctx, *notify)
	}
	if waitMode && (*detach || *notify != "") {
		return failure(64, "--wait and --out require an attached run without --notify")
	}
	itemInputs := map[string]string{}
	for _, value := range inputFlags {
		dest, local, ok := strings.Cut(value, "=")
		if !ok || !jobfiles.SourceInputName(dest) || local == "" {
			return failure(64, "entry_input_invalid: expected a clean DEST=PATH")
		}
		if _, exists := itemInputs[dest]; exists {
			return failure(64, "entry_input_invalid: duplicate destination")
		}
		itemInputs[dest] = local
	}
	if *adapter != "" || *entry != "" || f.NArg() == 0 {
		entryArgs := runEntry{
			Adapter: *adapter, Entry: *entry, Args: f.Args(),
			Inputs: itemInputs, Key: *key, OutDir: *outDir, Wait: waitMode,
			Notify:    *notify,
			Authority: *auth,
		}
		for _, name := range []string{"gpu", "cpu", "project", "name", "detach", "output"} {
			if flagSet(f, name) {
				return fmt.Errorf("--%s is not supported with an adapter entry", name)
			}
		}
		entryArgs.Overrides = authoring.SubmissionOverrides{
			Platform: explicitValue(f, "platform", entryPlatform), Supersedes: explicitValue(f, "supersedes", supersedes),
			Class: explicitValue(f, "class", class), Deadline: explicitValue(f, "deadline", deadline), Foreground: waitMode,
		}
		return a.runAuthored(ctx, entryArgs)
	}
	if flagSet(f, "platform") {
		return errors.New("--platform requires an adapter entry")
	}
	if len(itemInputs) > 0 {
		return errors.New("--input requires an adapter entry")
	}
	if (*outDir == "") != (len(outputs) == 0) {
		return failure(64, "--out and --output go together: myce run --out DIR --output NAME -- <command>")
	}
	if flagSet(f, "cpu") && *cpu <= 0 {
		return errors.New("cpu must be positive")
	}
	prepared, err := myce.PrepareInlineRun(myce.Spec{
		Name: *name, Project: *project, Class: *class,
		Supersedes: *supersedes, SubmissionKey: *key, Run: myce.RunSpec{Command: f.Args()},
		Needs: myce.ResourceNeeds{CPUCores: *cpu},
	}, *gpu, *deadline, 0, outputs)
	if err != nil {
		if errors.Is(err, myce.ErrRunOutputPath) {
			return &ExitError{64, err}
		}
		return err
	}
	defer prepared.Close()
	s := prepared.Spec
	client, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer client.close()
	defer func() { resultErr = redactRunError(resultErr, client.Token) }()
	job, err := prepared.Submit(ctx, client.Client)
	if errors.Is(err, myce.ErrInlineSubmitInterrupted) {
		return detachRunJob("", s.Project, s.SubmissionKey)
	}
	if err != nil {
		return err
	}
	if *detach || *notify != "" {
		_, err = fmt.Fprintln(a.Out, job.ID)
		return err
	}
	return a.followRunJob(ctx, client.Client, job.ID, s.Project, s.SubmissionKey, waitMode, *outDir)
}
