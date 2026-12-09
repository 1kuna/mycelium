package cli

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
)

// Exit codes under --wait and --out: the command's own code when it failed,
// 1 for another failed or cancelled job, 125 when Mycelium or the run
// failed, 126 when the waiter detached and the job continues.
const (
	exitInfra    = 125
	exitDetached = 126
	exitUsage    = 64
	exitBusy     = 75
)

// SourceBundle is the Files name of a frozen source bundle (prepare_source).
const SourceBundle = ".myce-source.tar"

var targetPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$`)

func notifyFlag(f *flag.FlagSet) *string {
	return f.String("notify", os.Getenv("MYCE_NOTIFY"), "completion webhook target registered for this project")
}

func checkNotify(target string) error {
	if target != "" && !targetPattern.MatchString(target) {
		return fail(exitUsage, "--notify requires a registered target name")
	}
	return nil
}

func run(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "run")
	platform := f.String("platform", "", "narrow an adapter entry to one allowed platform")
	gpu := f.String("gpu", "", "required accelerator: cuda, xpu or metal (default: CPU only)")
	cpu := f.Int("cpu", 0, "runtime thread hint; omit to use the default")
	project := f.String("project", "default", "project")
	class := f.String("class", "", "job class (default: experiment)")
	deadline := f.String("deadline", "", "RFC3339 deadline (required for deadline class)")
	name := f.String("name", "", "job name (default: command basename)")
	detach := f.Bool("detach", false, "print job ID and return without waiting")
	waitFlag := f.Bool("wait", false, "wait, stream logs and return the command's exit code (125: Mycelium/run failure; 126: detached, job continues)")
	outDir := f.String("out", "", "download verified outputs into DIR after success; implies --wait")
	var outputs []string
	f.Func("output", "inline command output NAME to return with --out (repeatable)", func(v string) error {
		outputs = append(outputs, v)
		return nil
	})
	adapter := f.String("adapter", "", "project adapter YAML (default: .mycelium/adapter.yaml)")
	entry := f.String("entry", "", "named adapter entry (default: adapter default)")
	supersedes := f.String("supersedes", "", "replace this same-project job for completion notification (does not cancel execution)")
	key := f.String("key", "", "submission key (entries default to content-derived; reuse to recover)")
	target := notifyFlag(f)
	var inputArgs []string
	f.Func("input", "per-submission file DEST=PATH (repeatable; requires an adapter entry)", func(v string) error {
		inputArgs = append(inputArgs, v)
		return nil
	})
	if err := f.Parse(args); err != nil {
		return err
	}
	// Checked after parsing: the flag package would turn a refusal from the
	// flag's own function into an untyped error and lose the usage code.
	inputs := map[string]string{}
	for _, v := range inputArgs {
		dest, local, ok := strings.Cut(v, "=")
		if _, dup := inputs[dest]; !ok || !cleanName(dest) || local == "" || dup {
			return fail(exitUsage, "entry_input_invalid: expected a clean, unique DEST=PATH")
		}
		inputs[dest] = local
	}
	waiting := *waitFlag || *outDir != ""
	if waiting && (*detach || *target != "") {
		return fail(exitUsage, "--wait and --out require an attached run without --notify")
	}
	if err := checkNotify(*target); err != nil {
		return err
	}
	o := contract.Overrides{Class: explicit(f, "class", class), Deadline: explicit(f, "deadline", deadline),
		Supersedes: explicit(f, "supersedes", supersedes), Key: *key}
	if *adapter != "" || *entry != "" || f.NArg() == 0 {
		for _, opt := range []string{"gpu", "cpu", "project", "name", "detach", "output"} {
			if isSet(f, opt) {
				return fmt.Errorf("--%s is not supported with an adapter entry", opt)
			}
		}
		o.Platform, o.Args, o.Inputs = explicit(f, "platform", platform), f.Args(), inputs
		sub, err := author.Entry(ctx, cmpOr(*adapter, filepath.Join(".mycelium", "adapter.yaml")), *entry, o)
		if err != nil {
			return err
		}
		return runEntry(ctx, s, a, sub, *target, waiting, *outDir)
	}
	switch {
	case isSet(f, "platform"):
		return errors.New("--platform requires an adapter entry")
	case len(inputs) > 0:
		return errors.New("--input requires an adapter entry")
	case (*outDir == "") != (len(outputs) == 0):
		return fail(exitUsage, "--out and --output go together: myce run --out DIR --output NAME -- <command>")
	case isSet(f, "cpu") && *cpu <= 0:
		return errors.New("cpu must be positive")
	case *gpu != "" && !slices.Contains([]string{"cuda", "xpu", "metal"}, *gpu):
		return errors.New("gpu must be cuda, xpu or metal")
	}
	if *deadline != "" {
		if _, err := time.Parse(time.RFC3339, *deadline); err != nil {
			return errors.New("deadline must be RFC3339")
		}
	}
	o.Key = cmpOr(*key, "run-"+rand.Text())
	spec, err := author.Command(o, f.Args(), *gpu, *cpu, *project, *class, *name)
	if err != nil {
		return err
	}
	for _, out := range outputs {
		if !cleanName(out) {
			return fail(exitUsage, "--output must be a clean relative path")
		}
		if spec.Outputs == nil {
			spec.Outputs = map[string]string{}
		}
		spec.Outputs[out] = "results"
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	job, err := c.Submit(ctx, spec, *target)
	if err != nil && ctx.Err() != nil {
		return detached("", spec.Project, spec.SubmissionKey)
	}
	if err != nil {
		return fmt.Errorf("submit failed (project %s, submission key %s): %w", spec.Project, spec.SubmissionKey, err)
	}
	if *detach || *target != "" {
		_, err = fmt.Fprintln(s.out, job.ID)
		return err
	}
	return follow(ctx, s, c, job.ID, spec.Project, spec.SubmissionKey, waiting, *outDir)
}

func cleanName(name string) bool {
	return name != "" && name != "." && fs.ValidPath(strings.TrimSuffix(name, "/")) && !strings.ContainsAny(name, `\:`)
}

// receipt is what an entry run prints; author.RecordJob records the job
// in the checkout's receipt.
type receipt struct {
	Key             string                `json:"key"`
	Project         string                `json:"project"`
	JobID           string                `json:"job_id,omitempty"`
	Status          contract.JobState     `json:"status"`
	FilesExpired    bool                  `json:"files_expired,omitempty"`
	ResultReference contract.FileManifest `json:"result_reference,omitempty"`
	Spec            contract.Spec         `json:"spec"`
	Uploads         map[string]string     `json:"uploads"`
}

// runEntry uploads an entry's local files, submits it once per checkout at a
// time, records the receipt, and prints it or follows the job.
func runEntry(ctx context.Context, s stdio, a *authority, sub contract.Submission, target string, waiting bool, out string) error {
	c, err := a.client()
	if err != nil {
		return err
	}
	unlock, err := lockCheckout(ctx, s, sub.Receipt)
	if err != nil {
		return err
	}
	defer unlock()
	if err := registerExtension(ctx, c, sub.Extension); err != nil {
		return err
	}
	uploads, err := upload(ctx, c, &sub.Spec, sub.LocalInputs, sub.Source)
	if err != nil {
		return err
	}
	job, err := c.Submit(ctx, sub.Spec, target)
	if err != nil && ctx.Err() != nil {
		return detached("", sub.Spec.Project, sub.Spec.SubmissionKey)
	}
	if err != nil {
		return err
	}
	r := receipt{Key: sub.Spec.SubmissionKey, Project: sub.Spec.Project, JobID: job.ID, Status: job.State,
		FilesExpired: job.FilesExpired, ResultReference: job.OutputRefs, Spec: sub.Spec, Uploads: uploads}
	if sub.Receipt != "" {
		if err := author.RecordJob(sub.Receipt, job); err != nil {
			return err
		}
	}
	unlock()
	if !waiting {
		if err := printJSON(s.out, r); err != nil {
			return err
		}
		if !job.State.Terminal() && target == "" {
			fmt.Fprintf(s.err, "wake: myce wait %s\n", job.ID)
		}
		return nil
	}
	fmt.Fprintf(s.err, "%s submitted: project %s, key %s\n", job.ID, r.Project, r.Key)
	return follow(ctx, s, c, job.ID, r.Project, r.Key, true, out)
}

// upload sends local inputs and the source bundle, naming each in
// spec.Files. A name the spec already holds must keep the same bytes.
// registerExtension registers a variant entry's frozen extension, so the
// submit that names its digest finds it. Registering again is harmless.
func registerExtension(ctx context.Context, c *client.Client, x *contract.Extension) error {
	if x == nil {
		return nil
	}
	return c.Call(ctx, http.MethodPost, "/api/extensions", x, nil)
}

func upload(ctx context.Context, c *client.Client, spec *contract.Spec, inputs map[string]string, source string) (map[string]string, error) {
	files := maps.Clone(inputs)
	if source != "" {
		if files == nil {
			files = map[string]string{}
		}
		files[SourceBundle] = source
	}
	uploads := map[string]string{}
	for _, name := range slices.Sorted(maps.Keys(files)) {
		ref, err := c.PutPath(ctx, files[name])
		if err != nil {
			return nil, fmt.Errorf("upload %s: %w", name, err)
		}
		if old, ok := spec.Files[name]; ok && old != ref {
			return nil, fmt.Errorf("upload %s: the file changed after the entry was read", name)
		}
		if spec.Files == nil {
			spec.Files = contract.FileManifest{}
		}
		spec.Files[name], uploads[name] = ref, ref.SHA256
	}
	return uploads, nil
}

// lockCheckout serializes entry runs from one checkout. A run waits behind a
// concurrent one for up to 30 minutes, then exits 75 submission_busy.
func lockCheckout(ctx context.Context, s stdio, receiptPath string) (func(), error) {
	if receiptPath == "" {
		return func() {}, nil
	}
	dir := filepath.Dir(receiptPath)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(filepath.Join(dir, ".submit.lock"), os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	unlock := func() { f.Close() } // closing releases the lock; repeat calls are harmless
	deadline, told := time.Now().Add(30*time.Minute), false
	for syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) != nil {
		if !told {
			fmt.Fprintln(s.err, "waiting for another run from this checkout to finish submitting")
			told = true
		}
		select {
		case <-ctx.Done():
			unlock()
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
		if time.Now().After(deadline) {
			unlock()
			return nil, fail(exitBusy, "submission_busy: this checkout's submission lock is still held; retry once it finishes")
		}
	}
	return unlock, nil
}

func writeJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if err = errors.Join(printJSON(f, v), f.Close()); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// follow waits for a job like myce wait, streams its logs to stdout and
// fetches its outputs. A signal detaches; the job continues.
func follow(ctx context.Context, s stdio, c *client.Client, id, project, key string, strict bool, out string) error {
	var cursor int64
	var last contract.WaitState
	_, err := waitJobs(ctx, c, []string{id}, func(w contract.WaitState, changed bool) error {
		last = w
		if changed {
			fmt.Fprintln(s.err, waitLine(w))
		}
		return drainLogs(ctx, c, w.ID, &cursor, func(l contract.Log) error {
			_, err := fmt.Fprint(s.out, l.Text)
			return err
		})
	})
	if ctx.Err() != nil {
		return detached(id, project, key)
	}
	if err != nil {
		if strict || last.ID != "" {
			return fail(exitInfra, "%s", err)
		}
		return err
	}
	if last.State != contract.StateSucceeded {
		j, err := c.Job(ctx, last.ID, "")
		if err != nil {
			return fail(exitInfra, "%s", err)
		}
		return fail(commandExit(j), "%s %s", j.ID, statusLine(j))
	}
	if out == "" {
		return nil
	}
	n, err := fetchResult(ctx, c, id, out, 0, true)
	if ctx.Err() != nil {
		return detached(id, project, key)
	}
	if err != nil {
		return fail(exitInfra, "%s", err)
	}
	fmt.Fprintf(s.err, "%s outputs verified: %d file(s) in %s\n", id, n, out)
	return nil
}

// commandExit is the command's own exit code when it failed, else 1.
func commandExit(j contract.Job) int {
	if j.ExitCode != nil && *j.ExitCode > 0 && *j.ExitCode <= 255 {
		return *j.ExitCode
	}
	return 1
}

// detached changes nothing in the queue, even after an uncertain submit.
func detached(id, project, key string) error {
	if id == "" {
		id = "ID unknown (submission reply interrupted)"
	}
	return fail(exitDetached, "detached; job %s continues; re-attach: rerun the same command with the same --key %q (project %q); cancel explicitly: myce cancel --project %q --key %q", id, key, project, project, key)
}
