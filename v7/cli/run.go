package cli

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"golang.org/x/sync/errgroup"
	"gopkg.in/yaml.v3"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
)

// Exit codes under --wait, --summary and --out: the command's own code when it failed,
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

func notifyFlag(f *flag.FlagSet) *string {
	return f.String("notify", os.Getenv("MYCE_NOTIFY"), "completion receiver registered for this project (defaults to MYCE_NOTIFY)")
}

func checkNotify(target string) error {
	if target != "" && !contract.ValidReceiverName(target) {
		return fail(exitUsage, "--notify requires a registered target name")
	}
	return nil
}

// Apply scheduling choices after deriving the entry key.
func applyPriority(spec *contract.Spec, o contract.Overrides) {
	if o.JobPriority != "" {
		spec.JobPriority = o.JobPriority
	}
	spec.Preemptible = spec.Preemptible || o.Preemptible
}

func run(ctx context.Context, s stdio, args []string) (err error) {
	f, a := newFlags(s, "run")
	helpAll := f.Bool("help-all", false, "show all run options")
	portable := f.Bool("portable", false, "send the checkout, keep declared outputs, and return a JSON receipt by default; --portable=false runs in an empty directory")
	resumable := f.Bool("resumable", false, "save and restore local file checkpoints on restart")
	needs := f.String("needs", "", "requirements, e.g. '{tools: [xcodebuild]}'")
	lock := f.String("lock", "", "project lock or none (default: detect; implies --portable)")
	osFlag := f.String("os", "", "required OS or test coverage, e.g. 'linux: tests Linux file locking'")
	reason := f.String("reason", "", "why the required OS is needed (also accepted after a colon in --os)")
	resolve := f.Bool("resolve", false, "check placement without submitting")
	noToolHints := f.Bool("no-tool-hints", false, "ignore tools inferred from project files")
	verified := f.Bool("verified", false, "require a prior reference match on these inputs")
	qualify := f.Bool("qualify", false, "repeat a safe command against --reference; --verified or --out adds a final verified run")
	references := map[string]string{}
	f.Func("reference", "match local OUTPUT=FILE (repeatable; implies --portable and --output)", func(value string) error {
		dest, local, ok := strings.Cut(value, "=")
		if !ok || !cleanName(dest) || local == "" || references[dest] != "" {
			return errors.New("expected a unique OUTPUT=FILE")
		}
		references[dest] = local
		return nil
	})
	platform := f.String("platform", "", "require one supported entry platform for this run")
	const gpuHelp = "Request a GPU. Name the backend if the setup doesn't show it."
	gpu := f.String("gpu", "", gpuHelp+" The optional `[BACKEND]` is cuda, xpu or metal.")
	cpu := f.Int("cpu", 0, "runtime thread hint")
	project := f.String("project", "default", "job project (saved entries use their declared project)")
	priority := f.String("priority", "normal", "urgent, normal or low (low requires resumable saves or --preemptible)")
	preemptible := f.Bool("preemptible", false, "allow restart from scratch to make room for higher-priority work")
	class := f.String("class", "", "job class (default: experiment)")
	deadline := f.String("deadline", "", "RFC3339 deadline (required for deadline class)")
	name := f.String("name", "", "job label")
	detach := f.Bool("detach", false, "print job ID and return without waiting")
	idOnly := f.Bool("id-only", false, "return only the accepted job ID; ignore MYCE_NOTIFY")
	waitFlag := f.Bool("wait", false, "wait, stream logs and return the command's exit code (125: Mycelium/run failure; 126: detached, job continues)")
	summary := f.Bool("summary", false, "wait for a compact outcome; group decisions with --resolve")
	outDir := f.String("out", "", "wait and download verified outputs into DIR after success")
	var outputs []string
	f.Func("output", "output NAME to keep for myce result or --out (repeatable)", func(v string) error {
		outputs = append(outputs, v)
		return nil
	})
	adapter := f.String("adapter", "", "project adapter YAML (default: .mycelium/adapter.yaml)")
	entry := f.String("entry", "", "named adapter entry (default: adapter default)")
	supersedes := f.String("supersedes", "", "replace a same-project job for notification only")
	key := f.String("key", "", "reuse a submission with the same spec; change the key to rerun")
	githubStatus := f.String("github-status", "", "report an attached test result to GitHub as mycelium/NAME")
	target := notifyFlag(f)
	var inputArgs []string
	f.Func("input", "send PATH or rename with DEST=PATH (repeatable; entries need DEST=PATH files)", func(v string) error {
		inputArgs = append(inputArgs, v)
		return nil
	})
	usage := func(full bool) {
		fmt.Fprintln(s.err, `Usage: myce run [options] -- COMMAND [ARGS...]
       myce run --summary --entry NAME [--out DIR]

In a checkout, Mycelium sends your files, waits and brings back changed files.

Options:`)
		if full {
			f.SetOutput(s.err)
			f.PrintDefaults()
			return
		}
		fmt.Fprintln(s.err, `  --entry NAME                 Run a saved job.
  --input PATH                 Send a file or folder the checkout doesn't include.
  --output NAME --out DIR      Keep an output and download it into DIR.
  --gpu [cuda|xpu|metal]       `+gpuHelp+`
  --resolve                    Check placement without submitting.
  --wait                       Stream logs and return the command's exit code.
  --id-only                    Submit and print the job ID.
  --help-all                   Show every option.`)
	}
	f.Usage = func() {}
	f.SetOutput(io.Discard)
	if err := parseOptions(f, optionalGPU(f, args)); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			usage(*helpAll)
			return err
		}
		return fail(exitUsage, "%s. See myce run --help.", strings.TrimSuffix(err.Error(), "."))
	}
	if *helpAll {
		usage(true)
		return nil
	}
	ctx = context.WithValue(ctx, recoveryFlagsKey{}, f)
	defer func() {
		var conflict *author.ReceiptKeyConflict
		if errors.As(err, &conflict) {
			err = fmt.Errorf("%w\n%s", err, waitForOriginal(f, a, conflict.JobID))
			return
		}
		var recovery runRecovery
		if errors.As(err, &recovery) && (a.queue != "" || a.joining != "" ||
			slices.ContainsFunc([]string{"queue", "config", "joining-file", "token"}, func(name string) bool { return isSet(f, name) })) {
			err = fmt.Errorf("%w\nReuse the same Mycelium environment and any --queue, --config, --joining-file or --token options you ran with.", err)
		}
	}()
	// Checked after parsing: the flag package would turn a refusal from the
	// flag's own function into an untyped error and lose the usage code.
	inputs := map[string]string{}
	var files []string
	useEntry := *adapter != "" || *entry != "" || f.NArg() == 0
	for _, v := range inputArgs {
		dest, local, ok := strings.Cut(v, "=")
		if _, err := os.Stat(v); !useEntry && v != "" && (err == nil || !ok) {
			files = append(files, v)
			continue
		}
		if _, dup := inputs[dest]; !ok || !cleanName(dest) || local == "" || dup {
			return fail(exitUsage, "entry_input_invalid: expected a clean, unique DEST=PATH")
		}
		inputs[dest] = local
	}
	command, trials := f.Args(), []string(nil)
	if i := slices.Index(command, ":::"); i >= 0 {
		if command, trials = command[:i], command[i+1:]; len(command) == 0 || len(trials) == 0 {
			return fail(exitUsage, "to run a command once per value: myce run -- COMMAND {} ::: VALUE VALUE")
		}
	}
	// In a checkout a command means the project in front of the caller, and
	// the caller wants its answer. --portable=false is the one-off without it.
	alone := isSet(f, "portable") && !*portable
	if !useEntry && !alone {
		if err := author.CheckScript(command); err != nil {
			return err
		}
	}
	plain := !useEntry && !isSet(f, "portable") && (author.InCheckout(ctx) || slices.ContainsFunc(command, author.LocalFile))
	if plain {
		*portable = true
		if !*resolve && !*qualify && !*detach && !*idOnly && !*waitFlag && !isSet(f, "notify") {
			*summary = true
		}
	}
	if !useEntry && !alone && len(trials) > 0 {
		*portable = true
	}
	waiting := *waitFlag || *outDir != "" || *summary && !*resolve
	if *qualify {
		if len(references) == 0 || *resolve || *idOnly || *detach || isSet(f, "notify") || isSet(f, "supersedes") {
			return fail(exitUsage, "--qualify runs repeatable trials and waits for the results, use --reference OUTPUT=FILE with a safe test input")
		}
		*target = ""
	}
	if *resolve {
		if waiting || *detach || *idOnly || isSet(f, "notify") || isSet(f, "key") || isSet(f, "supersedes") {
			return fail(exitUsage, "--resolve checks a project command without submission, completion or recovery options")
		}
		if !useEntry {
			*portable = true
		}
		*target = ""
	}
	if (waiting || *idOnly) && !isSet(f, "notify") {
		*target = ""
	}
	if *idOnly && (waiting || *target != "") {
		return fail(exitUsage, "--id-only cannot be combined with --wait, --summary, --out or a completion receiver")
	}
	if *idOnly || *summary {
		a.err = io.Discard
	}
	if waiting && (*detach || *target != "") {
		return fail(exitUsage, "--wait, --summary and --out require an attached run without --notify")
	}
	if err := checkNotify(*target); err != nil {
		return err
	}
	if !contract.ValidPriority(*priority) {
		return fail(exitUsage, "--priority must be urgent, normal or low")
	}
	o := contract.Overrides{Preemptible: *preemptible, Class: explicit(f, "class", class), Deadline: explicit(f, "deadline", deadline),
		Supersedes: explicit(f, "supersedes", supersedes), Key: *key, NoToolHints: *noToolHints}
	var resources author.RunNeeds
	if isSet(f, "needs") {
		*portable = true
	}
	if isSet(f, "lock") {
		if *lock == "" {
			return fail(exitUsage, "--lock needs a lock file in the project root, or none")
		}
		*portable = true
	}
	if isSet(f, "os") && !useEntry {
		*portable = true
	}
	if len(references) != 0 || *verified {
		*portable = true
	}
	if *resumable && !*portable {
		return fail(exitUsage, "use --portable --resumable for a checkpoint-aware project command, or set advanced.resumable and advanced.checkpoint in the adapter")
	}
	if *portable && alone {
		return fail(exitUsage, "--portable=false runs in an empty folder. Remove it to use project options. Examples:\n"+
			"myce run --resolve --needs '{tools: [git]}' -- git --version\n"+
			"myce run --portable=false --wait -- uname -s")
	}
	if *portable && useEntry {
		return fail(exitUsage, "use myce run --portable -- COMMAND ARGS without --adapter or --entry")
	}
	selector, selected := *osFlag, isSet(f, "os")
	if isSet(f, "needs") {
		resources, err = author.ParseRunNeeds(*needs)
		if err != nil {
			return fail(exitUsage, "%s", err)
		}
		if resources.OS != nil {
			if selected {
				return fail(exitUsage, "put the OS in either --os or --needs")
			}
			selector, selected = *resources.OS, true
		}
	}
	system, osReason, inlineReason := strings.Cut(selector, ":")
	system, osReason = strings.TrimSpace(system), strings.TrimSpace(osReason)
	if isSet(f, "reason") {
		if !selected || inlineReason {
			return fail(exitUsage, "use --reason with an OS and give the reason once")
		}
		osReason = strings.TrimSpace(*reason)
	}
	if selected && (system == "" || ((inlineReason || isSet(f, "reason")) && osReason == "") ||
		strings.ContainsAny(selector+*reason, "\r\n")) {
		return fail(exitUsage, "give an OS and a reason, e.g. --os 'linux: tests Linux file locking'")
	}
	if isSet(f, "priority") {
		o.JobPriority = *priority
	}
	// Resolve locally before writing the arguments into a receipt. Preserve
	// local usage errors when there is no queue configured yet.
	credentialClient, clientErr := a.client()
	if clientErr == nil {
		if slices.ContainsFunc(f.Args(), func(arg string) bool { return credentialClient.Redact(arg) != arg }) {
			return fail(exitUsage, "keep the queue credential out of command arguments")
		}
		if credentialClient.Redact(osReason) != osReason {
			return fail(exitUsage, "keep the queue credential out of the --os reason")
		}
	}
	o.OSReason = osReason
	opts := entryOptions{target: *target, out: *outDir, waiting: waiting, idOnly: *idOnly || *detach || plain && *target != "", summary: *summary}
	github := &githubReport{out: s.err, explicit: isSet(f, "github-status"), name: *githubStatus}
	if clientErr == nil {
		github.redact = credentialClient.Redact
	}
	if waiting && !*resolve && !*qualify && (useEntry || *portable) {
		if github.explicit || useEntry {
			opts.github = github
		}
	} else {
		github.skip("reporting requires an attached checkout run")
	}
	bareOS := selected && osReason == "" && !*resolve
	if useEntry {
		o.RequireOSReason = bareOS
		o.OS, o.Project, o.Name, o.Outputs = system, explicit(f, "project", project), explicit(f, "name", name), outputs
		if isSet(f, "gpu") {
			return errors.New("--gpu is not supported with an adapter entry. Use --platform to select one of the entry's supported platforms")
		}
		if isSet(f, "cpu") {
			return errors.New("--cpu is not supported with an adapter entry. Set cpu_cores in its platform's needs")
		}
		o.Platform, o.Args, o.Inputs = explicit(f, "platform", platform), f.Args(), inputs
		if *resolve {
			sub, err := author.PreviewEntry(ctx, *adapter, *entry, o)
			if err != nil {
				return err
			}
			applyPriority(&sub.Spec, o)
			return resolveSubmission(ctx, s, a, sub, false, "project entry", nil, *summary)
		}
		return runEntry(ctx, s, a, cmpOr(*adapter, filepath.Join(".mycelium", "adapter.yaml")), *entry, o, opts)
	}
	switch {
	case isSet(f, "platform"):
		return errors.New("--platform requires an adapter entry")
	case len(inputs)+len(files) > 0 && !*portable:
		return errors.New("--input requires an adapter entry or --portable")
	case *outDir != "" && len(outputs) == 0 && len(references) == 0 && !*portable:
		return fail(exitUsage, "--out requires --output for inline commands: myce run --out DIR --output NAME -- <command>")
	case isSet(f, "cpu") && *cpu <= 0:
		return errors.New("cpu must be positive")
	case *gpu != "" && *gpu != author.InferGPU && !slices.Contains([]string{"cuda", "xpu", "metal"}, *gpu):
		return errors.New("gpu must be cuda, xpu or metal")
	case *gpu == author.InferGPU && !*portable:
		return fail(exitUsage, "--gpu found no project setup to inspect. Use --gpu cuda, --gpu xpu or --gpu metal")
	}
	if *deadline != "" {
		if _, err := time.Parse(time.RFC3339, *deadline); err != nil {
			return errors.New("deadline must be RFC3339")
		}
	}
	if bareOS {
		if err := author.CheckOSReason(system, *class, *deadline != "", ""); err != nil {
			return err
		}
	}
	if *portable {
		o.Inputs = inputs
		if !isSet(f, "project") {
			*project = ""
		}
		// With --verified or --out, freeze the final job once. Its trials use
		// the same bytes and never own the final submission receipt.
		verifiedRun := *verified || *qualify && *outDir != ""
		cmd := author.PortableOptions{Name: *name, Command: command, Trials: trials, Files: files, Lock: *lock, Outputs: outputs, Project: *project, References: references,
			VerifiedOnly: verifiedRun, Qualify: *qualify && !verifiedRun, Resumable: *resumable,
			GPU: *gpu, CPU: *cpu, Needs: resources, OS: system, Resolve: *resolve, Discovery: &author.Discovery{},
			// Programs that ask for --portable declare the outputs they want.
			Return: !isSet(f, "portable") && !*resumable && !*qualify && len(references) == 0}
		if opts.github != nil {
			opts.github.prepare(ctx, "", "", nil)
		}
		cmd.ReportNamed = func(total string, names []string) {
			fmt.Fprintf(s.err, "Also sending %s total: %s\n", total, shortList(names))
		}
		cmd.CheckProject = func(project string, owners []author.FileOwner) error {
			c, err := a.client()
			if err != nil {
				return err
			}
			var doc contract.PolicyDocument
			if err := c.Call(ctx, http.MethodGet, "/api/policy", nil, &doc); err != nil {
				return err
			}
			return checkProject(project, owners, doc.YAML, cmpOr(*class, "experiment"), func(owner author.FileOwner, move bool) string {
				return projectRetry(c, f, args, owners[0].Root, owner, move)
			})
		}
		var checked contract.WorkKey
		if *qualify {
			cmd.BeforePublish = func(sub contract.Submission) error {
				c, err := a.client()
				if err != nil {
					return err
				}
				applyPriority(&sub.Spec, o)
				checked = sub.Spec.ComparisonWork()
				return opts.qualifyCommand(ctx, s, c, sub, o.Key)
			}
		}
		sub, unlock, err := author.Portable(ctx, cmd, o)
		if err != nil {
			return recoverEntry(ctx, s, a, o, opts, err)
		}
		if note := unusedLocks(cmd.Discovery); note != "" && !*resolve {
			fmt.Fprintln(a.err, "note: "+note)
		}
		for _, note := range cmd.Discovery.Notes {
			fmt.Fprintln(s.err, "note: "+note)
		}
		if supplied := cmd.Discovery.Inferred.Supplied; len(supplied) > 0 && !*resolve {
			fmt.Fprintln(s.err, "Supplied "+strings.Join(supplied, ", ")+".")
		}
		if *resolve {
			applyPriority(&sub.Spec, o)
			label := "portable command"
			if len(sub.Spec.Targets) == 1 {
				t := sub.Spec.Targets[0]
				label += " (" + t.OS + "/" + t.Arch + ")"
			}
			return resolveSubmission(ctx, s, a, sub, false, label, cmd.Discovery, *summary)
		}
		if *qualify {
			// Standalone trials and retries using an existing upload pin
			// don't publish a new stage. Qualify those exact bytes too.
			if checked == "" {
				err = cmd.BeforePublish(sub)
			} else if checked != sub.Spec.ComparisonWork() {
				err = fail(65, "submission_key_conflict: a concurrent submission froze different source, use a new --key")
			}
			if err != nil || cmd.Qualify {
				unlock()
				return err
			}
		}
		return submitEntry(ctx, s, a.client, sub, unlock, o, opts)
	}
	o.Key = cmpOr(*key, "run-"+rand.Text())
	spec, err := author.Command(o, f.Args(), *gpu, *cpu, *project, *class, *name)
	if err != nil {
		return err
	}
	applyPriority(&spec, o)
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
		return detached(spec.Project, spec.SubmissionKey)
	}
	if err != nil {
		return fmt.Errorf("submit failed (project %s, submission key %s): %w", spec.Project, spec.SubmissionKey, err)
	}
	freshKey := ""
	if *key != "" {
		freshKey = "a new --key"
	}
	submissionNotice(s.err, job, spec, freshKey)
	if !*idOnly && !*summary {
		printHostHold(s.err, job)
	}
	if *idOnly || *detach || *target != "" {
		_, err = fmt.Fprintln(s.out, job.ID)
		return err
	}
	return follow(ctx, s, c, job, spec, waiting, *summary, *outDir, nil)
}

func printHostHold(out io.Writer, job contract.Job) {
	if h := job.Hold; h != nil && h.Code == contract.ReasonMachineOff && h.By != nil {
		fmt.Fprintln(out, h.Summary())
	}
}

func cleanName(name string) bool {
	return name != "" && name != "." && fs.ValidPath(strings.TrimSuffix(name, "/")) && !strings.ContainsAny(name, `\:`)
}

// entryRunReply is the JSON an unattached entry run prints to stdout.
type entryRunReply struct {
	PieceHolds      []contract.PieceHold     `json:"piece_holds,omitempty"`
	Hold            *contract.Hold           `json:"hold,omitempty"`
	Key             string                   `json:"key"`
	Project         string                   `json:"project"`
	JobID           string                   `json:"job_id,omitempty"`
	Status          contract.JobState        `json:"status"`
	FilesExpired    bool                     `json:"files_expired,omitempty"`
	ResultReference contract.FileManifest    `json:"result_reference,omitempty"`
	Portability     *contract.JobPortability `json:"portability,omitempty"`
	Spec            contract.Spec            `json:"spec"`
	Uploads         map[string]string        `json:"uploads"`
}

type entryOptions struct {
	github                   *githubReport
	target, out              string
	waiting, idOnly, summary bool
	uploads                  map[string]string
}

func runEntry(ctx context.Context, s stdio, a *authority, adapter, entry string, o contract.Overrides, opts entryOptions) error {
	var observe func(string, string, []byte)
	if opts.github != nil {
		opts.github.modified = len(o.Args)+len(o.Inputs)+len(o.Outputs) > 0 || o.OS != "" ||
			o.Platform != nil || o.Project != nil || o.Name != nil || o.Class != nil
		observe = func(name, path string, data []byte) {
			opts.github.prepare(ctx, name, path, data)
		}
	}
	sub, unlock, err := author.LockEntryObserved(ctx, adapter, entry, o, observe)
	if err != nil {
		return recoverEntry(ctx, s, a, o, opts, err)
	}
	if sub.LeftUntracked {
		fmt.Fprintln(s.err, "note: "+author.UnstagedNote)
	}
	if sub.CredentialNote != "" {
		fmt.Fprintln(s.err, "note: "+sub.CredentialNote)
	}
	return submitEntry(ctx, s, a.client, sub, unlock, o, opts)
}

func submitEntry(ctx context.Context, s stdio, getClient func() (*client.Client, error), sub contract.Submission, unlock func(), o contract.Overrides, opts entryOptions) error {
	defer unlock()
	applyPriority(&sub.Spec, o)
	if err := sub.Spec.ValidateTranslation(); err != nil {
		return err
	}
	c, err := getClient()
	if err != nil {
		return err
	}
	opts.github = opts.github.verify(ctx, sub)
	if sent := author.ReceiptSource(sub.Receipt); sent != nil {
		if note := sourceNote(sent); note != "" {
			fmt.Fprintln(s.err, "Sending "+note)
		}
		if len(sent.Left) > 0 {
			fmt.Fprintln(s.err, "Left out "+shortList(sent.Left))
		}
	}
	uploads := opts.uploads
	if uploads == nil && sub.Spec.Needs.Translate != "" {
		preview := sub.Spec
		preview.Inputs = nil
		var report env.ResolveReport
		if err := c.Call(ctx, http.MethodPost, "/api/resolve", adviceRequest{Spec: &preview}, &report); err != nil {
			return err
		}
		if !report.TranslationChecked {
			return errors.New("update the queue before submitting opt-in CUDA translation")
		}
		if len(report.Findings) != 0 {
			return errors.New(report.Findings[0].Problem)
		}
	}
	if len(sub.Spec.ToolHints) != 0 {
		previewToolHints(ctx, s.err, c, &sub.Spec)
	}
	if uploads == nil {
		uploads, err = upload(ctx, c, &sub.Spec, sub.LocalInputs, sub.Source, sub.Receipt != "")
		if err != nil {
			return err
		}
	}
	if err := registerExtension(ctx, c, sub.Extension); err != nil {
		return err
	}
	job, err := c.Submit(ctx, sub.Spec, opts.target)
	if err != nil && ctx.Err() != nil {
		return detached(sub.Spec.Project, sub.Spec.SubmissionKey)
	}
	if err != nil {
		return err
	}
	return finishEntry(ctx, s, c, sub, unlock, opts, uploads, job)
}

func previewToolHints(ctx context.Context, out io.Writer, c *client.Client, spec *contract.Spec) {
	preview := *spec
	preview.Inputs = nil
	var report env.ResolveReport
	if err := c.Call(ctx, http.MethodPost, "/api/resolve", adviceRequest{Spec: &preview}, &report); err != nil || !report.ToolHintsChecked {
		// Older queues don't understand the optional field at admission.
		spec.ToolHints = nil
		return
	}
	if report.ToolHintsPending {
		probe, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		var checked env.ResolveReport
		if err := c.Call(probe, http.MethodPost, "/api/resolve?check_tools=1", adviceRequest{Spec: &preview}, &checked); err == nil {
			report = checked
		}
	}
	if report.ToolHintsPending {
		fmt.Fprintln(out, "Tool checks are still pending. Usual placement is available.")
	}
	for _, note := range report.Notes {
		if strings.HasPrefix(note, "No available worker has all inferred tools") {
			fmt.Fprintln(out, note)
		}
	}
}

func recoverEntry(ctx context.Context, s stdio, a *authority, o contract.Overrides, opts entryOptions, cause error) error {
	var blocked *author.BlockedRetry
	if !errors.As(cause, &blocked) {
		return cause
	}
	applyPriority(&blocked.Spec, o)
	c, err := a.client()
	var job contract.Job
	if err == nil {
		job, err = c.SubmissionJob(ctx, contract.SubmissionLookup{Project: blocked.Spec.Project, Key: blocked.Spec.SubmissionKey, Fingerprint: blocked.Fingerprint})
	}
	if err != nil {
		var api *contract.APIError
		if errors.As(err, &api) {
			switch api.Code {
			case contract.CodeJobUnknown:
				return cause
			case "route_unknown":
				return fail(exitUsage, "this queue cannot look up saved submissions. Please update the queue, then retry with the same key")
			}
		}
		return fail(exitUsage, "cannot verify the saved submission with the queue. Retry with the same key: %v", err)
	}
	sub := contract.Submission{Spec: blocked.Spec, Receipt: blocked.Receipt}
	if note := sourceNote(author.ReceiptSource(sub.Receipt)); note != "" {
		fmt.Fprintln(s.err, job.ID+" source: "+note)
	}
	if opts.github != nil {
		opts.github.skip("the frozen files are unavailable")
		opts.github = nil
	}
	return finishEntry(ctx, s, c, sub, func() {}, opts, nil, job)
}

func finishEntry(ctx context.Context, s stdio, c *client.Client, sub contract.Submission, unlock func(), opts entryOptions, uploads map[string]string, job contract.Job) error {
	var err error
	sub.Spec.JobPriority = job.Spec.JobPriority
	submissionNotice(s.err, job, sub.Spec, "a new --key")
	r := entryRunReply{PieceHolds: job.PieceHolds, Hold: job.Hold, Key: sub.Spec.SubmissionKey, Project: sub.Spec.Project, JobID: job.ID, Status: job.State,
		FilesExpired: job.FilesExpired, ResultReference: job.OutputRefs, Portability: job.Portability, Spec: sub.Spec, Uploads: uploads}
	if sub.Receipt != "" {
		err = author.RecordJob(sub.Receipt, job)
		if err != nil {
			cause := "the local receipt could not be updated"
			switch {
			case errors.Is(err, os.ErrNotExist):
				cause = "a local receipt file is missing"
			case errors.Is(err, os.ErrPermission):
				cause = "permission denied updating the local receipt"
			}
			err = fail(exitInfra, "%s accepted, but %s; next: myce wait %s", job.ID, cause, job.ID)
		}
	}
	unlock()
	if opts.idOnly {
		// Return the accepted ID even if updating the local receipt failed.
		_, outputErr := fmt.Fprintln(s.out, job.ID)
		return errors.Join(err, outputErr)
	}
	if err != nil {
		return err
	}
	if !opts.summary {
		printHostHold(s.err, job)
	}
	if !opts.waiting {
		_ = printPortability(s.err, job.Portability)
		if err := printJSON(s.out, r); err != nil {
			return err
		}
		if !job.State.Terminal() && opts.target == "" {
			fmt.Fprintf(s.err, "wake: myce wait %s\n", job.ID)
		}
		return nil
	}
	if !opts.summary && !job.State.Terminal() {
		fmt.Fprintf(s.err, "%s submitted: project %s, key %s\n", job.ID, r.Project, r.Key)
	}
	return follow(ctx, s, c, job, sub.Spec, true, opts.summary, opts.out, opts.github)
}

func submissionNotice(out io.Writer, job contract.Job, submitted contract.Spec, freshKey string) {
	if p := job.Portability; job.State == contract.StateQueued && p != nil && len(p.MissingTools) != 0 {
		fmt.Fprintf(out, "This job is waiting. No computer that could run it has: %s. It will start when one does.\n", strings.Join(p.MissingTools, ", "))
		if !slices.ContainsFunc(p.MissingTools, func(tool string) bool { return author.ToolPackage(tool) == "" }) {
			fmt.Fprintln(out, "Mycelium can supply tools through a project lock or a portable run's --needs. See https://github.com/1kuna/mycelium/blob/main/docs/environments.md#tools-for-a-command")
		}
	}
	if gpu := submitted.Needs.GPU; gpu != nil && len(gpu.Devices) == 1 && submitted.RequirementReasons["device"] == "" {
		device := cmpOr(gpu.Devices[0], "DEVICE_ID")
		fmt.Fprintf(out, "Ignored needs.gpu.devices. Mycelium chooses the GPU. If this job requires that device, remove the list and use advanced: {pin: {device: %q, reason: %q}}.\n",
			device, "why this exact GPU is required")
	}
	if freshKey != "" && job.State.Terminal() {
		when := ""
		if job.FinishedAt != nil {
			when = " from " + job.FinishedAt.Local().Format("Jan 2 3:04 PM MST")
		}
		fmt.Fprintf(out, "%s reusing saved outcome%s (%s). Use %s to run again.\n",
			job.ID, when, displayState(job.State), freshKey)
	}
}

// registerExtension registers a variant entry's frozen extension, so the
// submit that names its digest finds it. Registering again is harmless. Upload
// first: an input can be one of its assets, which the queue may have removed.
func registerExtension(ctx context.Context, c *client.Client, x *contract.Extension) error {
	if x == nil {
		return nil
	}
	return c.Call(ctx, http.MethodPost, "/api/extensions", x, nil)
}

// upload sends local inputs and the source bundle, naming each in
// spec.Files. A name the spec already holds must keep the same bytes.
func upload(ctx context.Context, c *client.Client, spec *contract.Spec, inputs map[string]string, source string, frozen bool) (map[string]string, error) {
	files := maps.Clone(inputs)
	if source != "" {
		if files == nil {
			files = map[string]string{}
		}
		files[SourceBundle] = source
	}
	uploads := map[string]string{}
	names := slices.Sorted(maps.Keys(files))
	refs := make([]contract.FileRef, len(names))
	if frozen {
		reuseFrozenInputs(ctx, c, names, spec.Files, refs)
	}
	// Each file costs several round trips and disk syncs, however small.
	// Several at once keep the network busy meanwhile.
	sending, sendCtx := errgroup.WithContext(ctx)
	sending.SetLimit(4)
	for i, name := range names {
		sending.Go(func() (err error) {
			// Preserve the frozen-receipt check even for a file we won't
			// transfer, including receipts resumed after a client restart.
			if refs[i].SHA256 != "" {
				if err := sendCtx.Err(); err != nil {
					return err
				}
				found, err := client.Identify(files[name])
				if err != nil {
					return fmt.Errorf("read frozen input %s: %w", name, err)
				}
				if found != refs[i] {
					return fmt.Errorf("upload %s: the file changed after the entry was read", name)
				}
			} else if refs[i], err = c.PutPath(sendCtx, files[name]); err != nil {
				return fmt.Errorf("upload %s: %w", name, err)
			}
			return nil
		})
	}
	if err := sending.Wait(); err != nil {
		return nil, err
	}
	for i, name := range names {
		ref := refs[i]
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

// The receipt already hashes frozen copies. An older queue, a failed
// retention renewal or a cold/missing blob falls back to the regular upload.
func reuseFrozenInputs(ctx context.Context, c *client.Client, names []string, manifest contract.FileManifest, refs []contract.FileRef) {
	for names := range slices.Chunk(names, contract.ReuseFilesLimit) {
		want := make([]contract.FileRef, 0, len(names))
		for _, name := range names {
			if ref, ok := manifest[name]; ok {
				want = append(want, ref)
			}
		}
		if len(want) > 1 {
			hits, err := c.ReuseFiles(ctx, want)
			if err != nil {
				return
			}
			confirmed := make(map[contract.FileRef]bool, len(hits))
			for _, ref := range hits {
				confirmed[ref] = true
			}
			for i, name := range names {
				if ref := manifest[name]; confirmed[ref] {
					refs[i] = ref
				}
			}
		}
		refs = refs[len(names):]
	}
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

// follow waits for a job and fetches its outputs. Attached runs stream logs
// unless summary mode is selected. A signal detaches; the job continues.
func follow(ctx context.Context, s stdio, c *client.Client, accepted contract.Job, submitted contract.Spec, strict, summary bool, out string, github *githubReport) error {
	id := accepted.ID
	logsOff := accepted.Spec.Logs == "none" || submitted.Logs == "none"
	limit := summaryLogLimit(accepted.Spec, summaryLogLimit(submitted, outcomeBytes))
	var cursor int64
	var last contract.WaitState
	if github != nil {
		defer func() {
			state := last.State
			if !state.Terminal() {
				state = accepted.State
			}
			if s.after != nil {
				*s.after = func() { github.finish(ctx, state) }
			} else {
				github.finish(ctx, state)
			}
		}()
	}
	var progress waitProgress
	retries := retryNotes{client: c, job: id}
	var streamed logSummary
	attempt := -1
	_, err := waitJobs(ctx, c, []string{id}, summary, func(w contract.WaitState, changed bool) error {
		last = w
		if err := retries.show(ctx, s.err, retryAttempt(w.Attempt, w.State)); err != nil {
			return err
		}
		if summary {
			progress.show(s.err, w)
			return nil
		}
		if changed && !w.State.Terminal() {
			fmt.Fprintln(s.err, waitLine(w))
		}
		if logsOff {
			return nil
		}
		return drainLogs(ctx, c, w.ID, &cursor, func(l contract.Log) error {
			if err := retries.show(ctx, s.err, l.Attempt); err != nil {
				return err
			}
			if l.Attempt != attempt {
				attempt = l.Attempt
				streamed = logSummary{limit: outcomeBytes, failed: true}
			}
			streamed.add(l.Text)
			_, err := fmt.Fprint(s.out, l.Text)
			return err
		})
	})
	if ctx.Err() != nil {
		if !last.State.Terminal() {
			stop := shellWords([]string{"myce", "cancel", id, "--project", submitted.Project})
			return recoveryError(exitDetached, "%s continues. %s\nTo stop it: %s", id, resumeRun(id, out), stop)
		}
		if err != nil {
			return interruptedResult(last, out, "log retrieval")
		}
	}
	if err != nil {
		var action *waitIntervention
		if errors.As(err, &action) {
			return recoveryError(exitDetached, "%s\n%s", action, resumeRun(id, out))
		}
		if summary {
			return recoveryError(exitInfra, "%s wait: %s\n%s", id, err, resumeRun(id, out))
		}
		if last.State == contract.StateFailed {
			return fail(exitInfra, "%s\n%s", waitLine(last), err)
		}
		if strict || last.ID != "" {
			return fail(exitInfra, "%s", err)
		}
		return err
	}
	streamedLog := ""
	if !summary && last.State == contract.StateFailed {
		if streamed.line.Len() > 0 {
			streamed.endLine()
		}
		streamedLog, _, _ = streamed.finish()
	}
	if author.JobReturns(id) {
		return returned(ctx, s, c, id, last, summary, out, logsOff, limit, streamedLog)
	}
	if out == "" && last.State == contract.StateSucceeded {
		showResultFiles(s.err, id, last.ResultFiles)
	}
	if summary && (out == "" || last.State != contract.StateSucceeded) {
		j, err := c.Job(ctx, last.ID, "")
		if err != nil {
			if accepted.State == last.State {
				j = accepted
			} else if last.State == contract.StateSucceeded {
				_, err := fmt.Fprintln(s.err, waitLine(last))
				return err
			} else {
				return fail(1, "%s", waitFailure(last))
			}
		}
		return printSummary(ctx, s, c, j, logsOff, limit)
	}
	if last.State != contract.StateSucceeded {
		j, err := c.Job(ctx, last.ID, "")
		if err != nil {
			return fail(exitInfra, "%s\n%s", waitLine(last), err)
		}
		return attachedFailure(ctx, c, j, 0, false, false, streamedLog)
	}
	if out == "" {
		_, err := fmt.Fprintln(s.err, waitLine(last))
		return err
	}
	n, err := fetchResult(ctx, s.err, c, id, out, 0, true)
	if err != nil && ctx.Err() != nil {
		return interruptedResult(last, out, "output retrieval")
	}
	if err != nil {
		return fail(exitInfra, "%s succeeded. %s", id, resultRecovery(id, err))
	}
	_, err = fmt.Fprintf(s.err, "%s. outputs verified: %d file(s) in %s\n", waitLine(last), n, out)
	return err
}

func printSummary(ctx context.Context, s stdio, c *client.Client, j contract.Job, logsOff bool, limit int) error {
	if logsOff {
		j.Spec.Logs = "none"
	}
	limit = summaryLogLimit(j.Spec, limit)
	if j.State == contract.StateSucceeded {
		head, detail, note := commandOutcome(ctx, c, j, limit)
		return printOutcome(s, head, detail, note)
	}
	return attachedFailure(ctx, c, j, limit, true, false, "")
}

func attachedFailure(ctx context.Context, c *client.Client, j contract.Job, limit int, summary, filesReturned bool, streamedLog string) error {
	if filesReturned {
		j = afterFileReturn(j)
	}
	if j.FanOut != nil {
		if !summary {
			limit = outcomeBytes
		}
		pieces, codes := pieceFailures(ctx, c, j, limit, summary, filesReturned)
		j.Reason = pieceReason(j, codes)
		head, detail := failedCommandOutcome(ctx, c, j, 0, true)
		return fail(commandExit(j), "%s", clauses("\n", pieces, detail, head))
	}
	head, detail := failedCommandOutcome(ctx, c, j, limit, true)
	detail = clauses("\n", detail, gpuFailureHint(j, streamedLog))
	return fail(commandExit(j), "%s", clauses("\n", detail, head))
}

// printOutcome keeps the command's own output on stdout, ready to pipe. The
// verdict is last, where a caller that keeps only the tail still sees it.
func printOutcome(s stdio, head, detail, note string) error {
	if detail != "" {
		if _, err := fmt.Fprintln(s.out, detail); err != nil {
			return err
		}
	}
	_, err := fmt.Fprintln(s.err, clauses("\n", note, head))
	return err
}

// returned ends an attached project command: its answer, and the files it
// wrote, whether it passed or not.
func returned(ctx context.Context, s stdio, c *client.Client, id string, last contract.WaitState, summary bool, out string, logsOff bool, limit int, streamedLog string) error {
	j, err := c.Job(ctx, last.ID, "")
	if err != nil {
		return fail(exitInfra, "%s\n%s", waitLine(last), err)
	}
	jobs, err := runs(ctx, c, j)
	if err != nil {
		return fail(exitInfra, "%s\n%s", waitLine(last), err)
	}
	if out != "" && last.State == contract.StateSucceeded {
		n, err := fetchResult(ctx, s.err, c, id, out, 0, true)
		if err != nil && ctx.Err() != nil {
			return interruptedResult(last, out, "output retrieval")
		}
		if err != nil {
			return fail(exitInfra, "%s succeeded. %s", id, resultRecovery(id, err))
		}
		_, err = fmt.Fprintf(s.err, "%s. outputs verified: %d file(s) in %s\n", waitLine(last), n, out)
		return err
	}
	note, err := bringBack(ctx, c, id, jobs, out, true)
	if err != nil && ctx.Err() != nil {
		return interruptedResult(last, out, "output retrieval")
	}
	if err != nil {
		if errors.Is(err, author.ErrReturnedPathCollision) {
			return recoveryError(exitInfra, "%s %s, but its files are not here: %s",
				id, displayState(j.State), err)
		}
		return recoveryError(exitInfra, "%s %s, but its files are not here: %s\n%s", id, displayState(j.State), err, resumeRun(id, out))
	}
	if note != "" {
		fmt.Fprintln(s.err, note)
	}
	if summary {
		if logsOff {
			j.Spec.Logs = "none"
		}
		if j.FanOut != nil {
			return trialOutcomes(ctx, s, c, j, jobs, limit)
		}
		return printSummary(ctx, s, c, afterFileReturn(j), logsOff, limit)
	}
	if last.State == contract.StateSucceeded {
		_, err := fmt.Fprintln(s.err, waitLine(last))
		return err
	}
	return attachedFailure(ctx, c, j, 0, false, true, streamedLog)
}

// trialOutcomes prints what each trial said under its name.
func trialOutcomes(ctx context.Context, s stdio, c *client.Client, j contract.Job, jobs []ran, limit int) error {
	code, failed := 0, []string{}
	limit = summaryLogLimit(j.Spec, limit)
	failureReads := 0
	for _, r := range jobs {
		if r.job.State != contract.StateSucceeded {
			failureReads++
		}
	}
	overflow := failureGroups{}
	if failureReads > readBack && limit > 0 {
		limit -= min(limit/3, overflowBytes)
	}
	failureReads = min(failureReads, readBack)
	successReads := min(len(jobs)-failureReads, readBack-failureReads)
	budgetPerRead := limit / max(failureReads+successReads, 1)
	var failures []string
	for _, r := range jobs {
		if j.Spec.Logs == "none" {
			r.job.Spec.Logs = "none"
		}
		budget := 0
		if r.job.State == contract.StateSucceeded {
			if successReads > 0 {
				budget = summaryLogLimit(r.job.Spec, budgetPerRead)
				successReads--
			}
			head, detail, note := commandOutcome(ctx, c, r.job, budget)
			if err := printOutcome(s, "== "+r.key+": "+head, detail, note); err != nil {
				return err
			}
			continue
		}
		if failureReads > 0 {
			budget = summaryLogLimit(r.job.Spec, budgetPerRead)
			failureReads--
			head, detail := failedCommandOutcome(ctx, c, afterFileReturn(r.job), budget, true)
			failures = append(failures, clauses("\n", "== "+r.key+": "+head, detail))
		} else {
			reason, _ := jobReason(r.job)
			overflow.add(contract.WaitState{ID: r.job.ID, State: r.job.State, Reason: reason, ExitCode: reportedExit(r.job), Logs: r.job.Spec.Logs}, r.key, false)
		}
		failed = append(failed, r.key)
		if code == 0 {
			code = commandExit(r.job)
		}
	}
	if len(failed) > 0 || j.State != contract.StateSucceeded {
		code = max(code, 1)
		head := fmt.Sprintf("%s %s (exit %d): %d of %d trials failed: %s", j.ID, displayState(j.State), code, len(failed), len(jobs), shortList(failed))
		return fail(code, "%s", clauses("\n", strings.Join(failures, "\n"), overflow.report(j.ID, overflowBytes), head))
	}
	_, err := fmt.Fprintf(s.err, "%s succeeded: %d trials\n", j.ID, len(jobs))
	return err
}

// commandExit is the command's own exit code when it failed, else 1.
func commandExit(j contract.Job) int {
	if j.ExitCode != nil && *j.ExitCode > 0 && *j.ExitCode <= 255 {
		return *j.ExitCode
	}
	if cause := j.ExecutionCause; cause != nil && cause.Class == "command_exit" &&
		cause.ExitCode != nil && *cause.ExitCode > 0 && *cause.ExitCode <= 255 {
		return *cause.ExitCode
	}
	return 1
}

type runRecovery struct{ error }

func (e runRecovery) Unwrap() error { return e.error }

func recoveryError(code int, format string, args ...any) error {
	return runRecovery{fail(code, format, args...)}
}

func interruptedResult(last contract.WaitState, out, phase string) error {
	if last.State != contract.StateSucceeded {
		out = ""
	}
	next := resumeRun(last.ID, out)
	if phase == "log retrieval" {
		next += "\nFor logs: myce logs " + last.ID
	}
	return recoveryError(exitDetached, "%s %s. %s interrupted.\n%s", last.ID, displayState(last.State), phase, next)
}

func resumeRun(id, out string) string {
	args := []string{"myce", "wait", id}
	if out != "" {
		args = append(args, "--out="+out)
	}
	if command := shellWords(args); command != "" {
		return "Resume with: " + command
	}
	return "Repeat the same run command to resume."
}

func waitForOriginal(f *flag.FlagSet, a *authority, id string) string {
	c, err := a.client()
	command := connectionCommand(f, c, "myce", "wait", id)
	if command == "" || err != nil && (a.config != "" || a.joining != "") {
		return "To get the original result, run myce wait " + id + " with the same queue and authentication options."
	}
	message := "To get the original result, run:\n" + command
	if isSet(f, "token") {
		message += "\nUse the same authentication."
	}
	return message
}

// detached recovers an interrupted submit whose reply may have been lost.
func detached(project, key string) error {
	return recoveryError(exitDetached, "submission reply interrupted; ID unknown. Rerun with the same --key %q (project %q), or cancel with myce cancel --project %q --key %q", key, project, project, key)
}

type policyProjectRule struct {
	Allowed []string `yaml:"allowed_machines"`
	Stored  []string `yaml:"stored_on"`
	Classes map[string]struct {
		Allowed []string             `yaml:"allowed_machines"`
		Extra   map[string]yaml.Node `yaml:",inline"`
	} `yaml:"classes"`
	Extra map[string]yaml.Node `yaml:",inline"`
}

func (r policyProjectRule) unknown() bool {
	for key := range r.Extra {
		switch key {
		case "default_call_priority", "max_concurrent", "weight", "max_concurrent_experiments", "max_memory_share":
			// Existing scheduling fields do not change data access.
		default:
			return true
		}
	}
	for _, rule := range r.Classes {
		if len(rule.Extra) != 0 {
			return true
		}
	}
	return false
}

// Keep nil (unrestricted) distinct from an empty allow-list. Ask the
// queue's policy methods about both explicit machines and the default for
// any unlisted machine. Production files can have a different default.
func permitsNoMore(p contract.Policy, selected, owner contract.Spec) bool {
	if !covers(p.AllowedMachines(selected), p.AllowedMachines(owner)) {
		return false
	}
	from, to := owner.FileOwners(), selected.FileOwners()
	for _, machine := range append(slices.Clone(p.StoredOn[selected.Project]), "") {
		if p.Stores(to, machine) && !p.Stores(from, machine) {
			return false
		}
	}
	return true
}

func covers(selected, owner []string) bool {
	if owner == nil {
		return true
	}
	if selected == nil {
		return false
	}
	for _, machine := range selected {
		if !slices.Contains(owner, machine) {
			return false
		}
	}
	return true
}

func checkProject(project string, owners []author.FileOwner, doc, class string, retry func(author.FileOwner, bool) string) error {
	var policy struct {
		Projects map[string]policyProjectRule `yaml:"projects"`
		Machines map[string]struct {
			Classes []string `yaml:"classes"`
		} `yaml:"machines"`
	}
	if strings.TrimSpace(doc) == "" || yaml.Unmarshal([]byte(doc), &policy) != nil {
		return fail(exitUsage, "cannot check project data rules. Run myce policy get")
	}
	p := contract.Policy{Allow: map[string][]string{}, ClassAllow: map[string]map[string][]string{}, StoredOn: map[string][]string{}, MachineClasses: map[string][]string{}}
	for machine, rule := range policy.Machines {
		p.MachineClasses[machine] = rule.Classes
	}
	for key, r := range policy.Projects {
		if len(r.Allowed) > 0 {
			p.Allow[key] = r.Allowed
		}
		if r.Stored != nil {
			p.StoredOn[key] = r.Stored
		}
		if rule, ok := r.Classes[class]; ok {
			p.ClassAllow[key] = map[string][]string{class: rule.Allowed}
		}
	}
	selected := contract.Spec{Project: project, Class: class}
	safe := func(key string) bool { return permitsNoMore(p, selected, contract.Spec{Project: key, Class: class}) }
	crossing := slices.ContainsFunc(owners, func(owner author.FileOwner) bool { return owner.Project != project })
	newer := func(key string) error {
		return fail(exitUsage, "nothing sent. This client is older than the queue's rules for %s. Run myce upgrade", key)
	}
	if crossing && policy.Projects[project].unknown() {
		return newer(project)
	}
	for i, owner := range owners {
		if crossing && policy.Projects[owner.Project].unknown() {
			return newer(owner.Project)
		}
		// An exact entry for the source wins over case variants. An exact
		// entry for an override says nothing about the source.
		if !safe(owner.Project) {
			return fail(exitUsage, "nothing sent. %s would miss %s data rules.%s", project, owner.Project, retry(owner, i > 0))
		}
		if _, exact := policy.Projects[owner.Project]; exact {
			continue
		}
		for key := range policy.Projects {
			if slices.ContainsFunc(owner.Hints, func(h string) bool { return strings.EqualFold(h, key) }) {
				if crossing && policy.Projects[key].unknown() {
					return newer(key)
				}
				if safe(key) {
					continue
				}
				return fail(exitUsage, "nothing sent. Check data rules for %s with myce policy get", owner.Project)
			}
		}
	}
	return nil
}

// Keep workload flags, including repeats and trials, and rebase local paths.
// Rebuild the connection from the effective options.
func projectRetry(c *client.Client, f *flag.FlagSet, args []string, root string, owner author.FileOwner, move bool) string {
	const guidance = " Set the owning project in your original command and reuse its queue and authentication settings."
	if isSet(f, "token") {
		return guidance
	}
	rebase := func(word string) string {
		if !move || word == "" {
			return word
		}
		abs, err := filepath.Abs(word)
		if err != nil {
			return word
		}
		// Either side may be written through a link, like /var on a Mac.
		real, home := abs, owner.Root
		if v, err := filepath.EvalSymlinks(abs); err == nil {
			real = v
		}
		if v, err := filepath.EvalSymlinks(owner.Root); err == nil {
			home = v
		}
		if rel, err := filepath.Rel(home, real); err == nil && filepath.IsLocal(rel) {
			return rel
		}
		return abs
	}
	out := appendConnectionFlags(f, []string{"myce", "run", "--project", owner.Project}, rebase)
	if out == nil {
		return guidance
	}
	flags := args[:len(args)-f.NArg()]
	for i := 0; i < len(flags); i++ {
		arg := flags[i]
		if arg == "--" {
			break
		}
		key, value, joined := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		opt := f.Lookup(key)
		if toggle, ok := opt.Value.(interface{ IsBoolFlag() bool }); ok && toggle.IsBoolFlag() {
			out = append(out, arg)
			continue
		}
		if !joined {
			i++
			value = flags[i]
		}
		switch key {
		case "project", "queue", "config", "joining-file", "token":
			continue
		case "input", "reference":
			_, statErr := os.Stat(value)
			if dest, local, ok := strings.Cut(value, "="); ok && (key == "reference" || statErr != nil) {
				value = dest + "=" + rebase(local)
			} else {
				value = rebase(value)
			}
		case "lock":
			if value != "none" && move {
				value = rebase(filepath.Join(root, value))
				// A lock cannot be supplied from outside the new checkout.
				// Keep the original checkout and change only its project.
				if filepath.IsAbs(value) {
					return projectRetry(c, f, args, root, owner, false)
				}
			}
		case "adapter", "out":
			value = rebase(value)
		}
		if joined {
			out = append(out, strings.SplitN(arg, "=", 2)[0]+"="+value)
		} else {
			out = append(out, arg, value)
		}
	}
	out = append(out, "--")
	command := f.Args()
	if move {
		command = author.RebaseCommand(root, command, rebase)
	}
	out = append(out, command...)
	line := retryLine(c, "", out)
	if line == "" {
		return guidance
	}
	if !move {
		return line
	}
	cd := retryLine(c, "", []string{"cd", owner.Root})
	if cd == "" {
		return guidance
	}
	return cd + " && " + strings.TrimPrefix(line, " Try ")
}
