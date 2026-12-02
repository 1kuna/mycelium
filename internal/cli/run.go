package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"

	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"
)

type runEntry struct {
	Authority
	Adapter, Entry, Key, OutDir           string
	Args                                  []string
	Inputs                                map[string]string
	Platform, Supersedes, Class, Deadline *string
	Wait                                  bool
	Notify                                string
}

func (a CLI) run(ctx context.Context, args []string) (resultErr error) {
	f, auth := a.flags("run")
	entryPlatform := f.String("platform", "", "narrow an adapter entry to one allowed platform")
	gpu := f.String("gpu", "", "required accelerator: cuda, xpu or metal (default: CPU only)")
	cpu := f.Int("cpu", 0, "runtime thread hint; omit to use the default")
	mem := f.String("mem", "", "host RAM for CPU jobs; accelerator RAM with --gpu (G/GiB or M/MiB); omit to let Mycelium learn it")
	hostMem := f.String("host-mem", "", "additional host RAM hint for GPU jobs")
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
	profile := f.String("profile", "", "removed; convert profiles to adapter entries (see myce adapter convert)")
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
		if waitMode {
			return failure(64, "--notify cannot be combined with --wait or --out")
		}
		ctx = myce.WithCompletionTarget(ctx, *notify)
	}
	if waitMode && *detach {
		return failure(64, "--detach cannot be combined with --wait or --out")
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
	if *profile != "" {
		path := *profile
		if !strings.ContainsAny(path, "/\\") && !strings.HasSuffix(path, ".yaml") && !strings.HasSuffix(path, ".yml") {
			path = ".mycelium/profiles/" + path + ".yaml"
		}
		return failure(64, "profiles were removed: convert once with `myce adapter convert --profile "+myce.ShellQuote(path)+" --out FILE --apply`, move its entries into .mycelium/adapter.yaml, then run `myce run --entry NAME` with the same arguments and flags (a generated profile can stay a file: `myce run --adapter FILE --entry NAME` from the same directory)")
	}
	if *adapter != "" || *entry != "" || f.NArg() == 0 {
		entryArgs := runEntry{
			Adapter: *adapter, Entry: *entry, Args: f.Args(),
			Inputs: itemInputs, Key: *key, OutDir: *outDir, Wait: waitMode,
			Notify:    *notify,
			Authority: *auth,
		}
		var unsupported string
		f.Visit(func(v *flag.Flag) {
			switch v.Name {
			case "platform":
				entryArgs.Platform = entryPlatform
			case "supersedes":
				entryArgs.Supersedes = supersedes
			case "class":
				entryArgs.Class = class
			case "deadline":
				entryArgs.Deadline = deadline
			case "gpu", "cpu", "mem", "host-mem", "project", "name", "detach", "output":
				unsupported = v.Name
			}
		})
		if unsupported != "" {
			return fmt.Errorf("--%s is not supported with an adapter entry", unsupported)
		}
		return a.runAuthored(ctx, entryArgs)
	}
	set := map[string]bool{}
	f.Visit(func(v *flag.Flag) { set[v.Name] = true })
	if set["platform"] {
		return errors.New("--platform requires an adapter entry")
	}
	if len(itemInputs) > 0 {
		return errors.New("--input requires an adapter entry")
	}
	if (*outDir == "") != (len(outputs) == 0) {
		return failure(64, "--out and --output go together: myce run --out DIR --output NAME -- <command>")
	}
	if set["cpu"] && *cpu <= 0 {
		return errors.New("cpu must be positive")
	}
	memory, err := runMemory(*mem)
	if err != nil {
		return err
	}
	hostMemory, err := runMemory(*hostMem)
	if err != nil {
		return err
	}
	prepared, err := myce.PrepareInlineRun(myce.Spec{
		Name: *name, Project: *project, Class: *class,
		Supersedes: *supersedes, SubmissionKey: *key, Run: myce.RunSpec{Command: f.Args()},
		Needs: myce.ResourceNeeds{CPUCores: *cpu, MemoryGB: memory},
	}, *gpu, *deadline, hostMemory, outputs)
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
	defer func() { resultErr = RedactRunError(resultErr, client.Token) }()
	job, err := prepared.Submit(ctx, client.Client)
	if errors.Is(err, myce.ErrInlineSubmitInterrupted) {
		return DetachRunJob("", s.Project, s.SubmissionKey)
	}
	if err != nil {
		return err
	}
	if *detach || *notify != "" {
		_, err = fmt.Fprintln(a.Out, job.ID)
		return err
	}
	return a.FollowRunJob(ctx, client.Client, job, s.Project, s.SubmissionKey, waitMode, *outDir)
}

func runMemory(value string) (float64, error) {
	if value == "" {
		return 0, nil // Omitted: the queue learns it.
	}
	raw := strings.ToUpper(value)
	scale := 1.0
	for _, suffix := range []string{"GIB", "GB", "G", "MIB", "MB", "M"} {
		if strings.HasSuffix(raw, suffix) {
			raw = strings.TrimSuffix(raw, suffix)
			if strings.HasPrefix(suffix, "M") {
				scale = 1.0 / 1024
			}
			break
		}
	}
	n, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || n <= 0 {
		return 0, errors.New("memory must be positive, for example 8G or 512M (binary units)")
	}
	return n * scale, nil
}
