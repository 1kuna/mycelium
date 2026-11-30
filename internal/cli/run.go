package cli

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"mycelium/internal/myce"
)

type RunEntry struct {
	Authority
	Profile, Adapter, Entry, Key, Notify, OutDir string
	Args                                         []string
	Inputs                                       map[string]string
	Platform, Supersedes, Class, Deadline        *string
	Wait, NotifySet                              bool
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
	priority := f.String("priority", "", "legacy priority: production, deadline or experiment")
	deadline := f.String("deadline", "", "RFC3339 deadline (required for deadline priority/class)")
	name := f.String("name", "", "job name (default: command basename)")
	detach := f.Bool("detach", false, "print job ID and return without waiting")
	wait := f.Bool("wait", false, "with an adapter entry or profile: wait, stream logs and return the command's exit code (125: Mycelium/run failure; 126: detached, job continues)")
	outDir := f.String("out", "", "download verified outputs into DIR after success; implies --wait")
	var outputs []string
	f.Func("output", "inline command output NAME to return with --out (repeatable)", func(value string) error {
		outputs = append(outputs, value)
		return nil
	})
	adapter := f.String("adapter", "", "project adapter YAML (default: .mycelium/adapter.yaml)")
	entry := f.String("entry", "", "named adapter entry (default: adapter default)")
	profile := f.String("profile", "", "project execution profile name or YAML path (returns a JSON receipt)")
	supersedes := f.String("supersedes", "", "replace this same-project job for completion notification (does not cancel execution)")
	key := f.String("key", "", "submission key (entries default to content-derived; reuse to recover)")
	var inputFlags []string
	f.Func("input", "per-submission file DEST=PATH (repeatable; requires --profile or an adapter entry)", func(value string) error {
		inputFlags = append(inputFlags, value)
		return nil
	})
	notify := f.String("notify", os.Getenv("MYCE_NOTIFY"), "local notifier executable; must support --check and JSON on stdin")
	if err := f.Parse(args); err != nil {
		return err
	}
	// --wait and --out opt into the run_wait.go exit contract.
	waitMode := *wait || *outDir != ""
	if waitMode && *detach {
		return failure(64, "--detach cannot be combined with --wait or --out")
	}
	itemInputs := map[string]string{}
	for _, value := range inputFlags {
		dest, local, ok := strings.Cut(value, "=")
		if !ok || !PortableJobPath(dest) || dest == ".myce-source.tar" || dest == ".myce-inputs" || strings.HasPrefix(dest, ".myce-inputs/") || local == "" {
			return failure(64, "profile_input_invalid: expected a clean DEST=PATH")
		}
		if _, exists := itemInputs[dest]; exists {
			return failure(64, "profile_input_invalid: duplicate destination")
		}
		itemInputs[dest] = local
	}
	if *profile != "" && (*adapter != "" || *entry != "") {
		return errors.New("choose profile or adapter")
	}
	if *profile != "" || *adapter != "" || *entry != "" || f.NArg() == 0 {
		entryArgs := RunEntry{
			Profile: *profile, Adapter: *adapter, Entry: *entry, Args: f.Args(),
			Inputs: itemInputs, Key: *key, Notify: *notify, OutDir: *outDir, Wait: waitMode,
			Authority: *auth,
		}
		var unsupported string
		f.Visit(func(v *flag.Flag) {
			switch v.Name {
			case "platform":
				if *profile != "" {
					unsupported = v.Name
				} else {
					entryArgs.Platform = entryPlatform
				}
			case "supersedes":
				entryArgs.Supersedes = supersedes
			case "class":
				entryArgs.Class = class
			case "deadline":
				entryArgs.Deadline = deadline
			case "gpu", "cpu", "mem", "host-mem", "project", "priority", "name", "detach", "output":
				unsupported = v.Name
			case "notify":
				entryArgs.NotifySet = true
			}
		})
		if unsupported != "" {
			return fmt.Errorf("--%s is not supported with a profile or adapter", unsupported)
		}
		return a.RunEntry(ctx, entryArgs)
	}
	set := map[string]bool{}
	f.Visit(func(v *flag.Flag) { set[v.Name] = true })
	if set["platform"] {
		return errors.New("--platform requires an adapter entry")
	}
	if set["notify"] || len(itemInputs) > 0 {
		return errors.New("--notify and --input require --profile or an adapter entry")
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
	platform := "cpu"
	if *gpu != "" {
		if !myce.PhysicalAcceleratorPlatform(*gpu) {
			return errors.New("gpu must be cuda, xpu or metal")
		}
		platform = *gpu
	}
	if *name == "" {
		*name = filepath.Base(f.Arg(0))
	}
	s := myce.Spec{Supersedes: *supersedes, AuthoringOrigin: myce.OriginCommand, Name: *name, Project: *project, Class: *class, Priority: *priority,
		SubmissionKey: "run-" + rand.Text(), Run: myce.RunSpec{Command: f.Args()},
		Needs: myce.ResourceNeeds{CPUCores: *cpu, MemoryGB: memory, Platform: myce.Platform{Required: []string{platform}}}}
	if *key != "" {
		s.SubmissionKey = *key
	}
	var manifest string
	if len(outputs) > 0 {
		var cleanup func()
		if manifest, cleanup, err = AttachRunOutputs(&s, outputs); err != nil {
			return err
		}
		defer cleanup()
	}
	if *gpu != "" {
		s.Needs.HostMemoryGB = hostMemory
	}
	if *deadline != "" {
		d, e := time.Parse(time.RFC3339, *deadline)
		if e != nil {
			return errors.New("deadline must be RFC3339")
		}
		s.Deadline = &d
	}
	if err = s.Validate(); err != nil {
		return err
	}
	client, err := a.connect(*auth)
	if err != nil {
		return err
	}
	defer client.close()
	defer func() { resultErr = RedactRunError(resultErr, client.Token) }()
	if manifest != "" {
		if err = client.UploadJobInput(myce.WithFileStoreSubmission(ctx, s), manifest, s.Files[RunOutputManifest]); err != nil {
			if ctx.Err() != nil {
				return errors.New("run interrupted before submission; nothing submitted")
			}
			return fmt.Errorf("output manifest upload failed: %w", err)
		}
	}
	j, err := client.Submit(ctx, s)
	if err != nil {
		if ctx.Err() != nil {
			return DetachRunJob("", s.Project, s.SubmissionKey)
		}
		return fmt.Errorf("submit failed (project %s, submission key %s): %w", s.Project, s.SubmissionKey, err)
	}
	if *detach {
		_, err = fmt.Fprintln(a.Out, j.ID)
		return err
	}
	return a.FollowRunJob(ctx, client.Client, j, s.Project, s.SubmissionKey, waitMode, *outDir)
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
