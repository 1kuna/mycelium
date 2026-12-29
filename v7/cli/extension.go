package cli

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/probe"
)

// extension is r6.77's `myce extension init|add|list|check`, with its flags,
// stdout and exit codes. Extensions live in the queue's registry: add
// registers a folder, and check runs the registered variant's check as a
// queue job pinned to one host and device.
func extension(ctx context.Context, s stdio, args []string) error {
	if len(args) == 0 {
		return errors.New("usage: myce extension init|add|list|check [flags] [folder|name@version]")
	}
	if args[0] == "init" {
		return extensionInit(s, args[1:])
	}
	f, a := newFlags(s, "extension "+args[0])
	envCache := f.String("environment-cache", "", "the worker's environment cache, for list --gpu (default: installed worker cache)")
	key := f.String("key", "", "check identity: reuse for retry, change for a fresh check")
	reserve := f.Bool("reserve", false, "hold the target device for the check alone (GPU checks)")
	static := f.Bool("static", false, "validate folder without executing or qualifying")
	hostID := f.String("host", "", "the host to check on (default: this machine's installed worker)")
	digest := f.String("digest", "", "require exact extension SHA-256")
	local := f.Bool("local", false, "validate locally without registering with the queue")
	platform := f.String("gpu", "", "qualification platform: cpu, cuda, xpu, metal or fake")
	device := f.String("device", "", "same selector as join --device")
	timeout := f.Duration("timeout", 0, "optional check execution deadline (excludes waiting to start)")
	if err := parseMixed(f, args[1:]); err != nil {
		return err
	}
	switch args[0] {
	case "add":
		return extensionAdd(ctx, s, a, f, *local)
	case "list":
		return extensionList(ctx, s, a, f, *platform, *device, *envCache)
	case "check":
		if *static {
			if f.NArg() != 1 {
				return errors.New("check --static requires a folder")
			}
			e, err := env.ReadFolder(f.Arg(0))
			if err == nil && *digest != "" && e.Digest != *digest {
				err = errors.New("digest mismatch")
			}
			if err != nil {
				return fmt.Errorf("FAIL static: %w", err)
			}
			fmt.Fprintf(s.out, "PASS static %s@%s %s (not qualified)\n", e.Name, e.Version, e.Digest)
			return nil
		}
		return extensionCheck(ctx, s, a, checkRequest{selector: f.Arg(0), args: f.NArg(), digest: *digest, host: *hostID,
			platform: *platform, device: *device, timeout: *timeout, reserve: *reserve, key: *key})
	default:
		return errors.New("unknown extension command")
	}
}

func extensionInit(s stdio, args []string) error {
	f := flag.NewFlagSet("extension init", flag.ContinueOnError)
	f.SetOutput(s.err)
	name := f.String("name", "example", "extension name")
	platform := f.String("gpu", "fake", "target backend (fake for laptop CPU smoke)")
	if err := positionals(f, args, 1, "extension init [flags] NEW_FOLDER; see docs/adapter.md"); err != nil {
		return err
	}
	folder := f.Arg(0)
	description := map[string]any{
		"name": *name, "version": "1",
		"purpose":       "Wrap an existing app; describe its prerequisites and result contract",
		"default_class": "batch", "outputs": []string{"result.json"},
		"variants": []any{map[string]any{
			"target":       contract.ExecutionTarget{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: *platform},
			"environments": map[string]any{"app": map[string]string{"backend": "uv", "python": "3.11", "lock_file": "requirements.txt"}},
			"needs":        map[string]float64{"memory_gb": 1, "host_memory_gb": 1},
			"execution": map[string]any{"main": map[string]any{"environment": "app",
				"command": []string{"{env.app.python}", "{extension}/app.py", "input.json", "result.json"}}},
		}},
	}
	b, err := yaml.Marshal(description)
	if err != nil {
		return err
	}
	files := map[string][]byte{"extension.yaml": b,
		"requirements.txt": []byte("# Add the existing app's pinned dependencies. Empty for standard-library apps.\n")}
	if _, err := env.Register(contract.Extension{Files: files}); err != nil {
		return fmt.Errorf("invalid skeleton: %w", err)
	}
	if err := os.Mkdir(folder, 0o700); err != nil {
		return err
	}
	for n, data := range files {
		if err := os.WriteFile(filepath.Join(folder, n), data, 0o600); err != nil {
			return err
		}
	}
	fmt.Fprintf(s.out, "created %s; add app/locks, then extension check --static %s; docs/adapter.md\n", folder, folder)
	return nil
}

func extensionAdd(ctx context.Context, s stdio, a *authority, f *flag.FlagSet, local bool) error {
	if f.NArg() != 1 {
		return errors.New("extension add requires a small folder")
	}
	e, err := env.ReadFolder(f.Arg(0))
	if err != nil {
		return err
	}
	if !local {
		c, err := a.client()
		if err != nil {
			return err
		}
		var reg contract.ExtensionRegistration
		if err := c.Call(ctx, http.MethodPost, "/api/extensions", contract.Extension{Files: e.Files}, &reg); err != nil {
			return err
		}
		for _, w := range reg.Warnings {
			fmt.Fprintln(s.err, "portability advisory: "+w)
		}
	}
	fmt.Fprintf(s.out, "added %s@%s %s\n", e.Name, e.Version, e.Digest)
	return nil
}

// extensionList prints the registry (no --gpu) or, with --gpu, each
// registered extension with a variant for this machine and platform and
// whether a check of it passed in this machine's environment cache.
func extensionList(ctx context.Context, s stdio, a *authority, f *flag.FlagSet, platform, device, cache string) error {
	if f.NArg() != 0 {
		return errors.New("extension list accepts no positional arguments")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	var list []contract.Extension
	if err := c.Call(ctx, http.MethodGet, "/api/extensions", nil, &list); err != nil {
		return err
	}
	if platform == "" {
		return printJSON(s.out, list)
	}
	var stateRoot string
	if cache == "" {
		cfg, err := client.ReadInstalled(a.config)
		if err != nil || cfg.CacheRoot == "" {
			return errors.New("list --gpu reads a worker's environment cache: run it on an installed worker or pass --environment-cache")
		}
		cache, stateRoot = filepath.Join(cfg.CacheRoot, "environments"), cfg.StateRoot
	}
	inv, err := probe.CurrentInventory(ctx, stateRoot)
	if err != nil {
		return err
	}
	qualified := env.QualifiedExtensions(cache, platform, deviceID(platform, device), inv)
	for _, e := range list {
		if !slices.ContainsFunc(e.Variants, func(v contract.ExtensionVariant) bool {
			t := v.Target
			return t.Platform == platform && (t.OS == "" || t.OS == runtime.GOOS) && (t.Arch == "" || t.Arch == runtime.GOARCH)
		}) {
			continue
		}
		r := checkReport{e: e, platform: platform, reason: "check required"}
		if qualified[e.Digest] {
			r.qualified, r.reason = true, ""
		}
		fmt.Fprintln(s.out, r)
	}
	return nil
}

type checkRequest struct {
	selector, digest, host, platform, device, key string
	args                                          int
	timeout                                       time.Duration
	reserve                                       bool
}

// checkReport is r6.77's extension report line.
type checkReport struct {
	e         contract.Extension
	platform  string
	qualified bool
	reason    string
}

func (r checkReport) String() string {
	state := "not qualified"
	if r.qualified {
		state = "qualified"
	}
	return fmt.Sprintf("%s@%s %s extension:%s: %s %s", r.e.Name, r.e.Version, r.platform, r.e.Name, state, r.reason)
}

// deviceID is a device's inventory ID (xpu:0) from join's --device selector.
func deviceID(platform, device string) string {
	if platform == "cpu" || device == "" || strings.Contains(device, ":") {
		return device
	}
	return platform + ":" + device
}

// extensionCheck runs the registered extension's check on exactly one host
// and device as a queue job (project extension-check, keyed by the check
// ID): the worker prepares the variant's environment and runs its check
// against the bundled baseline, and runs nothing else.
func extensionCheck(ctx context.Context, s stdio, a *authority, r checkRequest) error {
	if r.platform == "" || r.platform != "cpu" && r.device == "" {
		return errors.New("runtime check requires --gpu and (for GPUs) --device on an installed worker")
	}
	if r.args != 1 {
		return errors.New("check requires name@version")
	}
	if r.timeout < 0 {
		return errors.New("--timeout must be a positive duration when setting a deadline")
	}
	if r.reserve && r.platform == "cpu" {
		return errors.New("--reserve holds a device; a CPU check shares its host")
	}
	if r.host == "" {
		cfg, err := client.ReadInstalled(a.config)
		if err != nil || cfg.Host == "" || !slices.Contains(cfg.Roles, "worker") {
			return errors.New("runtime check needs --host, or run it on the installed worker that should qualify")
		}
		r.host = cfg.Host
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	var e contract.Extension
	if err := c.Call(ctx, http.MethodGet, "/api/extensions/"+url.PathEscape(r.selector), nil, &e); err != nil {
		return err
	}
	if e.Name+"@"+e.Version != r.selector {
		return errors.New("check requires name@version")
	}
	if r.digest != "" && e.Digest != r.digest {
		return errors.New("FAIL: digest mismatch")
	}
	id := deviceID(r.platform, r.device)
	spec := contract.Spec{Name: "extension-check", Project: contract.ExtensionCheckProject, RequireTarget: true,
		Extension: r.selector, ExtensionDigest: e.Digest, AllowedMachines: []string{r.host},
		Targets:         []contract.ExecutionTarget{{Platform: r.platform}},
		ExclusiveDevice: r.reserve}
	if r.platform != "cpu" {
		spec.Needs.GPU = &contract.GPUSelection{Devices: []string{id}}
		spec.RequirementReasons = map[string]string{"device": "architecture: extension check on this device"}
	}
	check := map[string]string{"work": "extension:" + e.Name}
	if r.timeout > 0 {
		spec.WallTime = r.timeout.String()
		check["timeout"] = spec.WallTime
	}
	spec.ExtensionCheck, _ = json.Marshal(check)
	// Hash the resolved check spec so equivalent CLI invocations replay
	// the same job. The extension digest also identifies its bundled baseline.
	identity, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	if r.key != "" {
		identity = append(append(identity, 0), r.key...)
	}
	spec.SubmissionKey = fmt.Sprintf("check-%x", sha256.Sum256(identity))
	target, err := checkTarget(ctx, c, spec, r.host, r.platform)
	if err != nil {
		return err
	}
	if r.reserve {
		if target.DeviceIdentity == "" {
			return errors.New("reserved check requires a physical device identity from the queue")
		}
		// Keep the original submission key so a remap conflicts on retry
		// instead of silently starting a second check in the same window.
		check["device_identity"] = target.DeviceIdentity
		spec.ExtensionCheck, _ = json.Marshal(check)
	}
	report := checkReport{e: e, platform: r.platform}
	job, err := c.Submit(ctx, spec, "")
	if err != nil {
		return err
	}
	if job.State.Terminal() {
		if r.reserve {
			return fmt.Errorf("reserved check %s already finished (%s); inspect it with myce status %s or use a new --key for a fresh qualification", job.ID, job.State, job.ID)
		}
		fmt.Fprintf(s.out, "Reused completed check %s. Use a new --key for a fresh qualification.\n", job.ID)
	}
	_, err = waitJobs(ctx, c, []string{job.ID}, false, func(w contract.WaitState, changed bool) error {
		return reportHold(s, w, changed)
	})
	if err != nil {
		// Only Ctrl-C ends the check; a failed wait never costs the job its
		// place in the queue.
		if !userInterrupted(ctx) {
			return fmt.Errorf("%w; check job %s continues; re-attach: myce wait %s", err, job.ID, job.ID)
		}
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if _, cerr := c.CancelKey(cleanup, contract.ExtensionCheckProject, spec.SubmissionKey); cerr != nil {
			return fmt.Errorf("interrupted; cancelling check job %s failed: %w. Cancel explicitly with myce cancel %s --project %s", job.ID, cerr, job.ID, contract.ExtensionCheckProject)
		}
		return fmt.Errorf("interrupted; cancelled check job %s", job.ID)
	}
	var cursor int64
	drainLogs(ctx, c, job.ID, &cursor, func(l contract.Log) error { _, err := fmt.Fprint(s.err, l.Text); return err })
	if job, err = c.Job(ctx, job.ID, ""); err != nil {
		return err
	}
	report.qualified = job.State == contract.StateSucceeded
	if !report.qualified {
		report.reason = "check failed: " + job.Reason
	}
	fmt.Fprintln(s.out, report)
	fmt.Fprintf(s.out, "check ID %s (queue submission key)\n", spec.SubmissionKey)
	if !report.qualified {
		return fmt.Errorf("FAIL check: runtime %s: %s", job.State, job.Reason)
	}
	fmt.Fprintf(s.out, "PASS check %s\n", r.selector)
	return nil
}

// checkTarget refuses a check no live machine could take: the host is not
// enrolled, or has no target of the extension's variants on the platform.
func checkTarget(ctx context.Context, c *client.Client, spec contract.Spec, host, platform string) (env.ResolveTarget, error) {
	var report env.ResolveReport
	if err := c.Call(ctx, http.MethodPost, "/api/resolve", map[string]any{"spec": spec}, &report); err != nil {
		return env.ResolveTarget{}, err
	}
	reasons := []string{}
	for _, t := range report.Targets {
		if t.Machine == host && t.Target.Platform == platform {
			if t.Eligible {
				return t, nil
			}
			reasons = append(reasons, t.Reason)
		}
	}
	for _, f := range report.Findings {
		reasons = append(reasons, f.Problem)
	}
	msg := fmt.Sprintf("no enrolled worker matches host %s, target and device %s", host, platform)
	if why := clauses("; ", reasons...); why != "" {
		msg += ": " + why
	}
	return env.ResolveTarget{}, errors.New(msg)
}
