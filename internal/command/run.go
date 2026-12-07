package command

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/internal/authoring"
	"mycelium/internal/jobfiles"
	"mycelium/internal/myce"
	"mycelium/internal/submission"
)

// Exit codes under --wait and --out: 0 success, the command's own code when
// it failed, 1 for another failed or cancelled job. 125 means Mycelium or the
// run failed; 126 means the waiter detached and the job continues. A signal
// never cancels the job.
const (
	RunInfraExit    = 125
	RunDetachedExit = 126
)

// outputManifest is an inline run's one stored input: it lists the --output
// names, so the verified file store returns them.
const outputManifest = ".myce-outputs"

func run(ctx context.Context, std stdio, args []string) error {
	f, a := newFlags(std, "run")
	platform := f.String("platform", "", "narrow an adapter entry to one allowed platform")
	gpu := f.String("gpu", "", "required accelerator: cuda, xpu or metal (default: CPU only)")
	cpu := f.Int("cpu", 0, "runtime thread hint; omit to use the default")
	project := f.String("project", "default", "project")
	class := f.String("class", "", "job class (default: experiment)")
	deadline := f.String("deadline", "", "RFC3339 deadline (required for deadline priority/class)")
	name := f.String("name", "", "job name (default: command basename)")
	detach := f.Bool("detach", false, "print job ID and return without waiting")
	waitFlag := f.Bool("wait", false, "wait, stream logs and return the command's exit code (125: Mycelium/run failure; 126: detached, job continues)")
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
	target := notifyFlag(f)
	inputs := map[string]string{}
	f.Func("input", "per-submission file DEST=PATH (repeatable; requires an adapter entry)", func(value string) error {
		dest, local, ok := strings.Cut(value, "=")
		if _, exists := inputs[dest]; !ok || !jobfiles.SourceInputName(dest) || local == "" || exists {
			return failure(64, "entry_input_invalid: expected a clean, unique DEST=PATH")
		}
		inputs[dest] = local
		return nil
	})
	if err := f.Parse(args); err != nil {
		return err
	}
	waiting := *waitFlag || *outDir != ""
	if waiting && (*detach || *target != "") {
		return failure(64, "--wait and --out require an attached run without --notify")
	}
	ctx, err := withNotify(ctx, *target)
	if err != nil {
		return err
	}
	if *adapter != "" || *entry != "" || f.NArg() == 0 {
		for _, option := range []string{"gpu", "cpu", "project", "name", "detach", "output"} {
			if flagSet(f, option) {
				return fmt.Errorf("--%s is not supported with an adapter entry", option)
			}
		}
		receipt, err := submission.RunSource(ctx, *adapter, *entry, submission.Options{
			Args: f.Args(), Inputs: inputs, Key: *key,
			Authority: a.resolved(), Address: a.address, Token: a.token,
			Overrides: authoring.SubmissionOverrides{
				Platform: explicitValue(f, "platform", platform), Supersedes: explicitValue(f, "supersedes", supersedes),
				Class: explicitValue(f, "class", class), Deadline: explicitValue(f, "deadline", deadline), Foreground: waiting,
			},
		}, std.Err)
		return runEntry(ctx, std, a, receipt, err, waiting, *outDir)
	}
	switch {
	case flagSet(f, "platform"):
		return errors.New("--platform requires an adapter entry")
	case len(inputs) > 0:
		return errors.New("--input requires an adapter entry")
	case (*outDir == "") != (len(outputs) == 0):
		return failure(64, "--out and --output go together: myce run --out DIR --output NAME -- <command>")
	case flagSet(f, "cpu") && *cpu <= 0:
		return errors.New("cpu must be positive")
	}
	spec := myce.Spec{
		AuthoringOrigin: myce.OriginCommand, Name: *name, Project: *project, Class: *class, Supersedes: *supersedes,
		SubmissionKey: *key, Run: myce.RunSpec{Command: f.Args()},
		Needs: myce.ResourceNeeds{CPUCores: *cpu, Platform: myce.Platform{Required: []string{"cpu"}}},
	}
	if *gpu != "" {
		if !myce.PhysicalAcceleratorPlatform(*gpu) {
			return errors.New("gpu must be cuda, xpu or metal")
		}
		spec.Needs.Platform.Required = []string{*gpu}
	}
	if spec.Name == "" {
		spec.Name = filepath.Base(spec.Run.Command[0])
	}
	if spec.SubmissionKey == "" {
		spec.SubmissionKey = "run-" + rand.Text()
	}
	if *deadline != "" {
		parsed, err := time.Parse(time.RFC3339, *deadline)
		if err != nil {
			return errors.New("deadline must be RFC3339")
		}
		spec.Deadline = &parsed
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	defer closeClient(c)
	if len(outputs) > 0 {
		if err := attachOutputs(ctx, c, &spec, outputs); err != nil {
			return err
		}
	} else if err := spec.Validate(); err != nil {
		return err
	}
	job, err := c.Submit(ctx, spec)
	if err != nil && ctx.Err() != nil {
		return detached("", spec.Project, spec.SubmissionKey)
	}
	if err != nil {
		return redacted(fmt.Errorf("submit failed (project %s, submission key %s): %w", spec.Project, spec.SubmissionKey, err), c.Token)
	}
	if *detach || *target != "" {
		_, err = fmt.Fprintln(std.Out, job.ID)
		return err
	}
	return redacted(follow(ctx, std, c, job.ID, spec.Project, spec.SubmissionKey, waiting, *outDir), c.Token)
}

// attachOutputs declares an inline run's outputs and uploads the manifest
// that carries them.
func attachOutputs(ctx context.Context, c myce.Client, spec *myce.Spec, outputs []string) error {
	spec.Outputs = map[string]string{}
	for _, name := range outputs {
		if !jobfiles.PortablePath(name) || name == outputManifest {
			return failure(64, "--output must be a clean relative path")
		}
		spec.Outputs[name] = "results"
	}
	dir, err := os.MkdirTemp("", "myce-run-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "outputs")
	names := strings.Join(slices.Sorted(maps.Keys(spec.Outputs)), "\n") + "\n"
	if err := os.WriteFile(path, []byte(names), 0600); err != nil {
		return err
	}
	ref, err := myce.IdentifyFile(path)
	if err != nil {
		return err
	}
	spec.Files = myce.FileManifest{outputManifest: ref}
	if err := spec.Validate(); err != nil {
		return err
	}
	if err := c.UploadJobInput(myce.WithFileStoreSubmission(ctx, *spec), path, ref); err != nil {
		if ctx.Err() != nil {
			return errors.New("run interrupted before submission; nothing submitted")
		}
		return fmt.Errorf("output manifest upload failed: %w", err)
	}
	return nil
}

// runEntry prints an adapter entry's receipt, or follows the job it names.
func runEntry(ctx context.Context, std stdio, a *authority, receipt *submission.Receipt, err error, waiting bool, outDir string) error {
	if !waiting {
		if receipt == nil {
			return err
		}
		if err = errors.Join(err, printJSON(std.Out, receipt)); err != nil {
			return err
		}
		if slices.Contains([]string{"queued", "running", "stopping", "paused"}, receipt.Status) && myce.CompletionTarget(ctx) == "" {
			fmt.Fprintf(std.Err, "wake: myce wait %s\n", receipt.JobID)
		}
		return nil
	}
	parsed := receipt != nil && receipt.Key != "" && receipt.Project != ""
	if err != nil && (ctx.Err() == nil || parsed && receipt.ImportFailure != nil) {
		if receipt != nil {
			_ = printJSON(std.Err, receipt)
		}
		return err
	}
	if ctx.Err() != nil {
		if !parsed {
			return failure(RunDetachedExit, "detached before a receipt was written; submission may have been accepted; rerun the same command with the same key to recover its job ID; cancel explicitly with myce cancel --project PROJECT --key KEY")
		}
		return detached(receipt.JobID, receipt.Project, receipt.Key)
	}
	if !parsed || receipt.JobID == "" {
		return failure(RunInfraExit, "submission returned no job receipt")
	}
	c, err := a.client()
	if err != nil {
		return failure(RunInfraExit, "job "+receipt.JobID+" accepted, but its queue authority is unavailable: "+err.Error())
	}
	defer closeClient(c)
	reused := ""
	if receipt.SubmissionReused {
		reused = " (reused)"
	}
	fmt.Fprintf(std.Err, "%s submitted%s: project %s, key %s\n", receipt.JobID, reused, receipt.Project, receipt.Key)
	return redacted(follow(ctx, std, c, receipt.JobID, receipt.Project, receipt.Key, true, outDir), c.Token)
}

// follow waits for an accepted job with the same loop as myce wait, streams
// its logs and fetches its outputs. A signal or a gone parent detaches.
func follow(ctx context.Context, std stdio, c myce.Client, id, project, key string, contract bool, outDir string) error {
	ctx, cancel := myce.ContextUntilParentExit(ctx)
	defer cancel()
	var cursor int64
	var last myce.WaitState
	_, err := waitJobs(ctx, c, []string{id}, func(s myce.WaitState, changed bool) error {
		last = s
		if changed {
			fmt.Fprintln(std.Err, s.ID, s.StatusLine())
		}
		return drainLogs(ctx, c, s.ID, &cursor, func(chunk myce.Log) error {
			_, err := fmt.Fprint(std.Out, chunk.Text)
			return err
		})
	})
	if ctx.Err() != nil {
		return detached(id, project, key)
	}
	if err != nil {
		if contract || last.ID != "" {
			return failure(RunInfraExit, err.Error())
		}
		return err
	}
	if last.State != "succeeded" {
		var j myce.Job
		if err := c.Call(ctx, http.MethodGet, jobPath(last.ID), nil, &j); err != nil {
			return failure(RunInfraExit, err.Error())
		}
		return failure(commandExit(&j), j.ID+" "+myce.JobStatusLine(&j))
	}
	if outDir == "" {
		return nil
	}
	count, err := fetchResult(ctx, c, id, outDir, 0, true)
	if ctx.Err() != nil {
		return detached(id, project, key)
	}
	if err != nil {
		return failure(RunInfraExit, err.Error())
	}
	fmt.Fprintf(std.Err, "%s outputs verified: %d file(s) in %s\n", id, count, outDir)
	return nil
}

// commandExit is the command's own exit code when it failed, else 1.
func commandExit(j *myce.Job) int {
	if cause := j.ExecutionCause; cause != nil && cause.Class == "command_exit" && cause.ExitCode != nil && *cause.ExitCode > 0 && *cause.ExitCode <= 255 {
		return *cause.ExitCode
	}
	return 1
}

// detached changes nothing in the queue, including after an uncertain submit.
func detached(id, project, key string) error {
	if id == "" {
		id = "ID unknown (submission reply interrupted)"
	}
	return failure(RunDetachedExit, fmt.Sprintf("detached; job %s continues; re-attach: rerun the same command with the same --key %q (project %q); cancel explicitly: myce cancel --project %q --key %q", id, key, project, project, key))
}

func redacted(err error, token string) error {
	if err == nil || token == "" || !strings.Contains(err.Error(), token) {
		return err
	}
	return failure(ExitStatus(err), strings.ReplaceAll(err.Error(), token, "[redacted]"))
}
