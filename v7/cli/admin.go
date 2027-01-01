package cli

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"time"

	"mycelium/v7/author"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
)

const hostUsage = "usage: myce host off|on|status HOST [DEVICE] [flags] | myce host profile HOST (--agents=true|false | --shared=true|false [flags])"

// host turns a machine or one device off or on, or reads its state; --wait
// reads until fresh reports show no known work or unresolved process custody.
func host(ctx context.Context, s stdio, args []string) error {
	if showSubcommandHelp(s, args, hostUsage) {
		return nil
	}
	if len(args) == 0 {
		return errors.New(hostUsage)
	}
	action := args[0]
	if action == "list" {
		return fail(2, "unknown command %q. Use myce status --sections machines to list machines", "host list")
	}
	if action != "off" && action != "on" && action != "status" && action != "profile" {
		return fail(2, "unknown command %q\n%s", "host "+action, hostUsage)
	}
	f, a := newFlags(s, "host "+action)
	r := contract.HostOff{Off: action == "off"}
	var waitFlag, history bool
	var expected string
	var until string
	var h contract.HostHold
	timeout := 30 * time.Second
	if action == "off" || action == "status" {
		f.BoolVar(&waitFlag, "wait", false, "wait for a fresh worker report with no work or unresolved process custody")
		f.DurationVar(&timeout, "timeout", timeout, "bounded wait; timeout never releases custody")
	}
	var shared, agents bool
	if action == "on" {
		f.StringVar(&r.Lift, "hold", "", "lift only this hold ID")
	}
	if action == "profile" {
		f.BoolVar(&agents, "agents", false, "use this agent host last for ordinary jobs")
		f.BoolVar(&shared, "shared", false, "enable or remove the queue's shared host profile")
		f.Uint64Var(&r.InteractiveReserveGB, "interactive-reserve-gb", 0, "minimum available GiB to leave for the owner")
	} else if action == "status" {
		f.BoolVar(&history, "history", false, "include retained history")
	} else {
		f.StringVar(&r.Reason, "reason", "", "maintenance reason shown to affected jobs")
	}
	if action == "off" {
		f.StringVar(&until, "until", "", "hold until RFC3339 or today HH:MM local time (production exempt)")
		f.Func("only", "allow PROJECT, PROJECT/CLASS or */CLASS (repeat or comma separate)", func(value string) error { h.Only = append(h.Only, strings.Split(value, ",")...); return nil })
		f.BoolVar(&h.BlockProduction, "block-production", false, "also hold production, even on its only machine")
		f.BoolVar(&r.Yes, "yes", false, "confirm blocking production")
		f.StringVar(&expected, "expected-return", "", "recorded return time (RFC3339)")
		f.BoolVar(&r.Stop, "stop", false, "stop current work through the move path")
	}
	if err := parseMixed(f, args[1:]); err != nil {
		return err
	}
	if action == "off" && (isSet(f, "until") || isSet(f, "only") || isSet(f, "block-production") || isSet(f, "yes")) {
		if f.NArg() != 1 || waitFlag || isSet(f, "expected-return") {
			return errors.New("timed holds require one host without --wait or --expected-return")
		}
		t, err := holdUntil(until, time.Now())
		if err != nil {
			return err
		}
		h.Until, h.Reason = t.UTC(), r.Reason
		if !h.Valid() {
			return errors.New("a hold needs --reason and any --only must name PROJECT, PROJECT/CLASS or */CLASS")
		}
		r.Action, r.Hold, r.Off, r.Reason = "hold", &h, false, ""
	}
	if action == "on" && isSet(f, "hold") {
		if r.Lift == "" || f.NArg() != 1 {
			return errors.New("use host on HOST --hold ID")
		}
		r.Action = "lift"
	}
	if action == "profile" {
		if isSet(f, "agents") == isSet(f, "shared") || f.NArg() != 1 || isSet(f, "agents") && isSet(f, "interactive-reserve-gb") {
			return errors.New(hostUsage)
		}
		if isSet(f, "agents") {
			r.Action = "clear_agents"
			if agents {
				r.Action = "agents"
			}
		} else if shared {
			r.Action = "profile"
		} else {
			r.Action = "clear_profile"
		}
	}
	device := f.NArg() == 2 && action != "status"
	if !device && f.NArg() != 1 {
		return fmt.Errorf("usage: myce host %s HOST [flags]", action)
	}
	if device && (isSet(f, "wait") || isSet(f, "timeout") || isSet(f, "stop") || isSet(f, "expected-return")) {
		return errors.New("--wait, --timeout, --stop and --expected-return apply to whole hosts")
	}
	if timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	if expected != "" {
		t, err := time.Parse(time.RFC3339, expected)
		if err != nil {
			return errors.New("--expected-return requires an RFC3339 timestamp")
		}
		r.ExpectedReturn = &t
	}
	r.Machine, r.Device = f.Arg(0), f.Arg(1)
	if action == "on" || action == "off" && r.Hold == nil {
		r.Owner = maintenanceOwner()
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	path := "/api/hosts/" + url.PathEscape(r.Machine) + "/maintenance"
	read := path
	if history {
		read += "?detail=full"
	}
	var raw []byte
	var release string
	if action != "status" {
		var reply client.RawResponse
		err = c.Call(ctx, http.MethodPost, path, r, &reply)
		var api *contract.APIError
		if r.Owner != "" && errors.As(err, &api) && api.Code == contract.CodeRequestInvalid && api.Field == "owner" {
			// The old decoder rejected the request before changing maintenance.
			r.Owner = ""
			err = c.Call(ctx, http.MethodPost, path, r, &reply)
		}
		raw, release = reply.Body, reply.Header.Get(contract.HeaderMaintenanceReleased)
	}
	if err == nil {
		if waitFlag {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeoutCause(ctx, timeout, errHostWaitTimeout)
			defer cancel()
		}
		if action == "status" {
			err = c.Call(ctx, http.MethodGet, read, nil, &raw)
		}
		if err == nil && waitFlag {
			raw, err = waitQuiescent(ctx, c, read, raw, r)
		}
		if context.Cause(ctx) == errHostWaitTimeout {
			err = errHostWaitTimeout
		}
	}
	if raw != nil {
		err = errors.Join(printRaw(s.out, raw), err)
	}
	if err == nil && action == "on" {
		err = remainingMaintenance(s.err, r, raw, release == "false")
	}
	return err
}

func remainingMaintenance(out io.Writer, request contract.HostOff, raw []byte, noneReleased bool) error {
	var st contract.HostState
	if err := json.Unmarshal(raw, &st); err != nil {
		return err
	}
	printHold := func(id, device, owner, reason string, since time.Time) {
		scope := request.Machine
		if device != "" {
			scope += "/" + device
		}
		if owner == "" {
			owner = "shell or older client"
		}
		when := "creation time unknown"
		if !since.IsZero() {
			when = "since " + since.Local().Format(time.RFC3339)
		}
		fmt.Fprintln(out, redact(fmt.Sprintf("%q is still held by %q (%s): %q. If this is yours from an earlier session, run `myce host on %s --hold %s`. Otherwise leave it.",
			scope, owner, when, reason, maintenanceArg(request.Machine), maintenanceArg(id))))
	}
	blocked := false
	for _, h := range st.Maintenance {
		if request.Device == "" || h.Device == "" || h.Device == request.Device {
			blocked = true
			printHold(h.ID, h.Device, h.Owner, h.Reason, h.Since)
		}
	}
	for _, h := range st.Holds {
		blocked = true
		printHold(h.ID, "", "timed hold", h.Reason, time.Time{})
	}
	if blocked && request.Lift == "" && noneReleased {
		return errors.New("no maintenance hold was released")
	}
	return nil
}

func maintenanceArg(value string) string {
	if value != "" && strings.Trim(value, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._:-") == "" {
		return value
	}
	return "'" + strings.ReplaceAll(value, "'", `'\''`) + "'"
}

var errHostWaitTimeout = errors.New("host maintenance wait timed out; custody unchanged")

// waitQuiescent re-reads the host until fresh reports show no work or
// unresolved process custody. Waiting only observes: a timeout releases nothing.
func waitQuiescent(ctx context.Context, c *client.Client, path string, raw []byte, request contract.HostOff) ([]byte, error) {
	observedOff := false
	var holdID string
	for {
		var st contract.HostState
		if err := json.Unmarshal(raw, &st); err != nil {
			return raw, err
		}
		if request.Off && observedOff && st.Off == "" {
			return raw, fmt.Errorf("host %s was turned back on while waiting for maintenance; run myce host off %s --wait again to drain it", request.Machine, request.Machine)
		}
		if holdID != "" && !slices.ContainsFunc(st.Maintenance, func(h contract.MaintenanceHold) bool { return h.ID == holdID }) {
			return raw, fmt.Errorf("maintenance hold %s on %s was lifted while waiting; run myce host off %s --wait again to restore it", holdID, request.Machine, request.Machine)
		}
		if request.Off && holdID == "" {
			if i := slices.IndexFunc(st.Maintenance, func(h contract.MaintenanceHold) bool {
				return h.Owner == request.Owner && h.Device == request.Device
			}); i >= 0 {
				holdID = st.Maintenance[i].ID
			}
		}
		// Older replies may omit the off reason even after a successful drain.
		observedOff = st.Off != ""
		if st.Quiescent {
			return raw, nil
		}
		select {
		case <-ctx.Done():
			return raw, ctx.Err()
		case <-time.After(time.Second):
		}
		if err := c.Call(ctx, http.MethodGet, path, nil, &raw); err != nil {
			return raw, err
		}
	}
}

func policy(ctx context.Context, s stdio, args []string) error {
	if len(args) == 0 || args[0] != "get" && args[0] != "set" {
		return errors.New("usage: myce policy get [--yaml] | set policy.yaml --if-revision N")
	}
	f, a := newFlags(s, "policy "+args[0])
	asYAML := f.Bool("yaml", false, "export policy YAML (revision is printed to stderr)")
	revision := f.String("if-revision", "", "required current policy revision (set)")
	if err := parseMixed(f, args[1:]); err != nil {
		return err
	}
	var raw []byte
	if args[0] == "get" {
		if f.NArg() != 0 || *revision != "" {
			return errors.New("policy get accepts no file or revision")
		}
		c, err := a.client()
		if err != nil {
			return err
		}
		if err := c.Call(ctx, http.MethodGet, "/api/policy", nil, &raw); err != nil {
			return err
		}
	} else {
		expected, err := strconv.ParseUint(*revision, 10, 64)
		if err != nil || f.NArg() != 1 {
			return errors.New("policy set requires a file and --if-revision N")
		}
		doc, err := os.ReadFile(f.Arg(0))
		if err != nil {
			return err
		}
		c, err := a.client()
		if err != nil {
			return err
		}
		body := contract.PolicyUpdate{ExpectedRevision: &expected, YAML: string(doc)}
		if err := c.Call(ctx, http.MethodPut, "/api/policy", body, &raw); err != nil {
			return err
		}
	}
	var rec contract.PolicyDocument
	if err := json.Unmarshal(raw, &rec); err != nil {
		return err
	}
	if rec.Warning != "" {
		fmt.Fprintln(s.err, "warning: "+rec.Warning)
	}
	if !*asYAML {
		return printRaw(s.out, raw)
	}
	fmt.Fprintf(s.err, "policy revision %d\n", rec.Revision)
	_, err := fmt.Fprint(s.out, rec.YAML)
	return err
}

const parityUsage = "usage: myce parity list --project P | add --project P --work WORK [--kind KIND] --evidence JOB | remove --project P --work WORK --kind KIND\nKIND defaults to the evidence job's OS/architecture/platform. A broader kind can name an OS (linux, mac), architecture (x86, arm) or platform (cuda, xpu, metal, cpu)."

// parity edits a project's production approvals, which name kinds of
// machine.
func parity(ctx context.Context, s stdio, args []string) error {
	if len(args) == 0 || !slices.Contains([]string{"list", "add", "remove"}, args[0]) {
		return fail(2, parityUsage)
	}
	f, a := newFlags(s, "parity "+args[0])
	var p contract.ParityApproval
	f.StringVar(&p.Project, "project", "", "project that owns the production work")
	f.StringVar(&p.Work, "work", "", "exact work identity: extension:<name>")
	f.StringVar(&p.Kind, "kind", "", "kind of machine: OS, architecture and/or platform")
	f.StringVar(&p.Evidence, "evidence", "", "succeeded job that compared outputs on a machine of that kind")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	bad := f.NArg() != 0 || p.Project == ""
	switch args[0] {
	case "add":
		bad = bad || p.Work == "" || p.Evidence == ""
	case "remove":
		bad = bad || p.Work == "" || p.Kind == "" || p.Evidence != ""
	default:
		bad = bad || p.Kind != "" || p.Evidence != ""
	}
	if bad {
		return fail(2, parityUsage)
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	var raw []byte
	switch args[0] {
	case "list":
		err = c.Call(ctx, http.MethodGet, "/api/parity?project="+url.QueryEscape(p.Project), nil, &raw)
	case "add":
		err = c.Call(ctx, http.MethodPost, "/api/parity", p, &raw)
	default:
		err = c.Call(ctx, http.MethodPost, "/api/parity/remove", p, &raw)
	}
	if err != nil {
		return err
	}
	return printRaw(s.out, raw)
}

const specUsage = `usage: myce spec check [--resolve [--files-from DIR] [--inspect-nas] [--entry NAME] [--platform P] [--json]] FILE|ADAPTER
       myce spec check --resolve --entry NAME [--platform P] [--json]
       myce spec check --smoke [--entry NAME] [--package-cache DIR] ADAPTER -- COMMAND [ARG ...]`

func spec(ctx context.Context, s stdio, args []string) error {
	help := func() {
		fmt.Fprintln(s.err, specUsage)
		fmt.Fprintln(s.err, "Checks YAML or JSON locally. Add --resolve for read-only queue eligibility checks.")
		fmt.Fprintln(s.err, "Use --files-from DIR with inputs: {destination: relative/path} to check local files without uploading.")
		fmt.Fprintln(s.err, "Add --smoke to run an explicit command against a frozen adapter entry locally.")
		fmt.Fprintln(s.err, "Exit codes: 0 valid (or help; --resolve needs an eligible target for every stage); 1 failed check, failed smoke or no eligible target; 2 usage error.")
	}
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		help()
		return nil
	}
	if len(args) == 0 || args[0] != "check" {
		return fail(2, specUsage)
	}
	f, a := newFlags(s, "spec check")
	f.Usage = help
	resolve := f.Bool("resolve", false, "ask the queue which targets can run this job (read-only)")
	smoke := f.Bool("smoke", false, "stage a frozen adapter entry and run a local command")
	cache := f.String("package-cache", "", "local package cache root (requires --smoke)")
	inspectNAS := f.Bool("inspect-nas", false, "ask workers to check shared NAS inputs exist")
	filesFrom := f.String("files-from", "", "local folder the job's inputs are submitted from")
	entry := f.String("entry", "", "adapter entry (default: adapter default)")
	platform := f.String("platform", "", "check one supported entry platform (requires --resolve)")
	asJSON := f.Bool("json", false, "structured resolve report")
	if err := f.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return &exitError{2, err}
	}
	if *smoke {
		queueOpts := []string{"resolve", "files-from", "platform", "json", "inspect-nas", "config", "joining-file", "queue", "token"}
		if f.NArg() < 3 || f.Arg(1) != "--" || slices.ContainsFunc(queueOpts, func(n string) bool { return isSet(f, n) }) {
			return fail(2, specUsage)
		}
		if err := author.Smoke(ctx, f.Arg(0), *entry, *cache, f.Args()[2:]); err != nil {
			return fmt.Errorf("smoke: %w", err)
		}
		return nil
	}
	if f.NArg() > 1 || f.NArg() == 0 && *entry == "" || isSet(f, "package-cache") {
		return fail(2, specUsage)
	}
	if !*resolve && (*entry != "" || isSet(f, "platform") || *asJSON || *filesFrom != "" || *inspectNAS) {
		return fail(2, specUsage)
	}
	path := cmpOr(f.Arg(0), ".mycelium/adapter.yaml")
	if !*resolve {
		if err := author.Check(path, *entry); err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		_, err := fmt.Fprintf(s.out, "%s: valid (static checks only)\n", path)
		return err
	}
	sub, err := author.Advice(ctx, path, *entry, explicit(f, "platform", platform))
	if err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	if err := batchInputs(&sub, *filesFrom); err != nil {
		return err
	}
	return resolveSubmission(ctx, s, a, sub, *inspectNAS, path, nil, false)
}

func resolveSubmission(ctx context.Context, s stdio, a *authority, sub contract.Submission, inspectNAS bool, path string, discovery *author.Discovery, summary bool) error {
	sub.Spec.Inputs = nil // local paths belong only to the submitter
	var report env.ResolveReport
	body := adviceRequest{Spec: &sub.Spec, Recipe: sub.Extension, InspectNAS: inspectNAS, Discovery: discovery, summary: summary}
	if err := advise(ctx, s, a, "/api/resolve", body, &report); err != nil {
		return err
	}
	if sub.Spec.Pipeline != nil {
		if len(report.Findings) > 0 {
			return fmt.Errorf("%s: %s", path, report.Findings[0].Problem)
		}
		if len(report.Targets) > 0 && report.Targets[0].Stage == "" {
			return errors.New("this queue did not check individual pipeline stages, use a v8 queue")
		}
	}
	if !slices.ContainsFunc(report.Targets, func(t env.ResolveTarget) bool { return t.Eligible }) {
		if h := report.Hold; h != nil && h.Kind == contract.ReasonParityRequired {
			return fmt.Errorf("%s: %s. %s", path, h.Detail, h.Next)
		}
		return fmt.Errorf("%s: no eligible target; check targets[].reason and findings", path)
	}
	return nil
}

type adviceRequest struct {
	summary    bool
	Discovery  *author.Discovery   `json:"-"`
	Coverage   bool                `json:"coverage,omitempty"`
	Spec       *contract.Spec      `json:"spec,omitempty"`
	Recipe     *contract.Extension `json:"recipe,omitempty"`
	InspectNAS bool                `json:"inspect_nas,omitempty"`
	Extension  string              `json:"extension,omitempty"`
	Project    string              `json:"project,omitempty"`
}

// advise posts a read-only request. Discovery and formatting stay local.
func advise(ctx context.Context, s stdio, a *authority, path string, body adviceRequest, report *env.ResolveReport) error {
	c, err := a.client()
	if err != nil {
		return err
	}
	var raw json.RawMessage
	if err := c.Call(ctx, http.MethodPost, path, body, &raw); err != nil {
		return err
	}
	if body.Spec != nil && len(body.Spec.Reference) > 0 {
		var support struct {
			ReferenceChecked bool `json:"reference_checked"`
		}
		if json.Unmarshal(raw, &support) != nil || !support.ReferenceChecked {
			return errors.New("this queue did not check the reference, use a v8 queue")
		}
	}
	if report != nil {
		if err := json.Unmarshal(raw, &report); err != nil || report == nil {
			return errors.New("invalid resolve response")
		}
		if body.Spec != nil && body.Spec.Needs.Translate != "" && !report.TranslationChecked {
			return errors.New("update the queue before checking opt-in CUDA translation")
		}
		if body.summary {
			return printResolveSummary(s, report, body.Discovery)
		}
	}
	if body.Discovery != nil {
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(raw, &fields); err != nil || fields == nil {
			return errors.New("invalid resolve response")
		}
		fields["discovery"], err = json.Marshal(body.Discovery)
		if err != nil {
			return err
		}
		raw, err = json.Marshal(fields)
		if err != nil {
			return err
		}
	}
	out, err := json.MarshalIndent(raw, "", "  ")
	if err == nil {
		_, err = fmt.Fprintf(s.out, "%s\n", out)
	}
	return err
}

func portability(ctx context.Context, s stdio, args []string) error {
	f, a := newFlags(s, "portability")
	adapter := f.String("adapter", "", "project adapter YAML (with --entry, defaults to .mycelium/adapter.yaml)")
	entry := f.String("entry", "", "entry name (default: adapter default)")
	extension := f.String("extension", "", "registered extension name@version")
	project := f.String("project", "", "project policy for registered extension admission")
	asJSON := f.Bool("json", false, "structured portability report")
	all := f.Bool("all", false, "check every adapter entry")
	summary := f.Bool("summary", false, "group fleet targets and show next actions")
	if err := f.Parse(args); err != nil {
		return err
	}
	checkEntry := *adapter != "" || *entry != ""
	if f.NArg() != 0 || *extension != "" && (checkEntry || *all) || *all && *entry != "" || *summary && *asJSON {
		return errors.New("usage: myce portability [[--adapter FILE] [--entry NAME | --all] | --extension NAME@VERSION] [--json | --summary]")
	}
	body := adviceRequest{Extension: *extension, Project: *project}
	if *all || *summary {
		return projectPortability(ctx, s, a, body, cmpOr(*adapter, ".mycelium/adapter.yaml"), *entry, *all, *summary)
	}
	if checkEntry {
		sub, err := author.Advice(ctx, cmpOr(*adapter, ".mycelium/adapter.yaml"), *entry, nil)
		if err != nil {
			return err
		}
		if sub.Spec.AuthoringOrigin != "adapter" {
			return errors.New("--adapter requires an adapter file")
		}
		body.Spec, body.Recipe = &sub.Spec, sub.Extension
	}
	return advise(ctx, s, a, "/api/portability", body, nil)
}

// initCmd writes the smallest adapter entry; it never submits.
func initCmd(ctx context.Context, s stdio, args []string) error {
	f := flag.NewFlagSet("init", flag.ContinueOnError)
	f.SetOutput(s.err)
	o := author.InitOptions{Note: func(note string) { fmt.Fprintln(s.err, note) }}
	f.StringVar(&o.Entry, "entry", "test", "entry name")
	f.BoolVar(&o.Resumable, "resumable", false, "use the local checkpoint template for a command that saves and resumes")
	f.StringVar(&o.Lock, "lock", "", "lock file to use, such as requirements.txt or package-lock.json, or none (default: pixi.lock or uv.lock)")
	f.StringVar(&o.Python, "python", "", "Python version for locked dependencies (default: project settings, then 3.12)")
	f.Func("output", "file, folder/ or glob to return (repeatable; quote globs)", func(v string) error {
		if !cleanName(strings.ReplaceAll(v, "*", "x")) {
			return errors.New("init: --output must be a clean relative file, folder/ or glob")
		}
		o.Outputs = append(o.Outputs, v)
		return nil
	})
	if err := f.Parse(args); err != nil {
		return err
	}
	o.Command = f.Args()
	dir, err := os.Getwd()
	if err != nil {
		return err
	}
	if err := author.Init(dir, o); err != nil {
		return err
	}
	next, ignore := " --wait", ".mycelium/receipts/"
	if len(o.Outputs) > 0 {
		next, ignore = " --out accepted", ignore+" and accepted/"
	}
	fmt.Fprintf(s.out, "Created .mycelium/adapter.yaml: entry %s runs %s.\nIt runs on any machine type the lock and platform fit; production needs explicit targets.\nAdd %s to .gitignore, then commit the source (git init first in a new project).\nRun: myce run%s\n",
		o.Entry, strings.Join(o.Command, " "), ignore, next)
	if o.Resumable {
		fmt.Fprintln(s.out, "Checkpoint recipes: https://github.com/1kuna/mycelium/tree/main/docs/examples/run-anywhere#checkpoint-recipes")
	}
	return nil
}

// Commit is this binary's source commit, set by the build.
var Commit = ""

//go:embed THIRD-PARTY-NOTICES.txt
var thirdPartyNotices string

func version(ctx context.Context, s stdio, args []string) error {
	f := flag.NewFlagSet("version", flag.ContinueOnError)
	f.SetOutput(s.err)
	v := f.String("expect-version", "", "require this release version")
	goos := f.String("expect-os", "", "require this operating system")
	arch := f.String("expect-arch", "", "require this architecture")
	licenses := f.Bool("licenses", false, "print third-party license notices")
	f.Bool("json", false, "print version as JSON")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 {
		return errors.New("version accepts flags only")
	}
	if *v != "" && *v != Version || *goos != "" && *goos != runtime.GOOS || *arch != "" && *arch != runtime.GOARCH {
		return errors.New("release version or target mismatch")
	}
	if *licenses {
		_, err := io.WriteString(s.out, thirdPartyNotices)
		return err
	}
	return printJSON(s.out, map[string]string{"commit": Commit, "version": Version, "os": runtime.GOOS, "arch": runtime.GOARCH, "worker_protocol": contract.WorkerProtocol})
}

func holdUntil(until string, now time.Time) (time.Time, error) {
	if t, err := time.Parse(time.RFC3339Nano, until); err == nil {
		return t, nil
	}
	at, err := time.Parse("15:04", until)
	if err != nil {
		return time.Time{}, errors.New("--until requires RFC3339 or HH:MM today")
	}
	t := time.Date(now.Year(), now.Month(), now.Day(), at.Hour(), at.Minute(), 0, 0, now.Location())
	if t.Hour() != at.Hour() || t.Minute() != at.Minute() {
		return time.Time{}, errors.New("local time does not exist today, use RFC3339")
	}
	// Date may choose either side of a repeated hour. Try both neighboring
	// offsets, including changes of less than an hour.
	start, end := t.ZoneBounds()
	_, offset := t.Zone()
	for _, other := range []time.Time{start.Add(-time.Second), end} {
		_, adjacent := other.In(t.Location()).Zone()
		alt := t.Add(time.Duration(offset-adjacent) * time.Second)
		if adjacent != offset && alt.Format(time.DateTime) == t.Format(time.DateTime) {
			return time.Time{}, errors.New("local time occurs twice today, use RFC3339 with an explicit offset")
		}
	}
	return t, nil
}
