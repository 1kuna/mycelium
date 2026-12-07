package command

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"mycelium/internal/myce"

	"gopkg.in/yaml.v3"
)

const hostUsage = "usage: myce host drain|disable|resume|off|on|status|device|rebase-memory|placement|profile|role|clear-isolation HOST [flags]"

// host sends one maintenance request for a machine or one of its devices.
// --wait then reads the host's report until its work and cleanup are done.
func host(ctx context.Context, std stdio, args []string) error {
	if len(args) == 0 {
		return errors.New(hostUsage)
	}
	action := args[0]
	if action == "device" {
		if len(args) < 2 || args[1] != "disable" && args[1] != "enable" {
			return unknownCommand("host device")
		}
		action, args = "device "+args[1], args[1:]
	}
	f, a := newFlags(std, "host "+action)
	request := myce.HostMaintenanceRequest{Action: action}
	var waitFlag, history, shared, lastResort bool
	var expectedReturn, role string
	var reserve float64
	timeout := 30 * time.Second
	switch action {
	case "off", "drain", "disable", "status":
		f.BoolVar(&waitFlag, "wait", false, "wait for fresh workers and zero known work/cleanup")
		f.DurationVar(&timeout, "timeout", timeout, "bounded wait; timeout never releases custody")
		if action == "status" {
			f.BoolVar(&history, "history", false, "include retained history and telemetry")
		} else {
			f.StringVar(&request.Reason, "reason", "", "maintenance reason shown to affected jobs")
			f.StringVar(&expectedReturn, "expected-return", "", "recorded return time (RFC3339)")
		}
		if action == "off" || action == "disable" {
			f.BoolVar(&request.Stop, "stop", false, "disable and stop exact current attempts")
		}
	case "device disable":
		f.StringVar(&request.Reason, "reason", "", "operator reason for withholding this device")
	case "placement":
		f.BoolVar(&lastResort, "last-resort", false, "prefer ordinary admissible hosts before this host")
	case "profile":
		f.BoolVar(&shared, "shared", false, "use shared interactive host profile")
		f.Float64Var(&reserve, "interactive-reserve-gb", 0, "interactive RAM reserve; required with --shared=true")
	case "role":
		f.StringVar(&role, "role", "", "host role: node, services or interactive")
	case "on", "resume", "device enable", "rebase-memory", "clear-isolation":
	default:
		return unknownCommand("host " + action)
	}
	if err := parseMixed(f, args[1:]); err != nil {
		return err
	}
	deviceAction, device := strings.CutPrefix(action, "device ")
	if f.NArg() == 2 && (action == "off" || action == "on") {
		deviceAction, device = map[string]string{"off": "disable", "on": "enable"}[action], true
	}
	if device && f.NArg() != 2 || !device && f.NArg() != 1 {
		return fmt.Errorf("usage: myce host %s HOST [flags]", action)
	}
	if device && (flagSet(f, "wait") || flagSet(f, "timeout") || flagSet(f, "stop") || flagSet(f, "expected-return")) {
		return errors.New("--wait, --timeout, --stop and --expected-return apply to whole hosts")
	}
	if timeout <= 0 {
		return errors.New("timeout must be positive")
	}
	if expectedReturn != "" {
		expected, err := time.Parse(time.RFC3339, expectedReturn)
		if err != nil {
			return errors.New("--expected-return requires an RFC3339 timestamp")
		}
		request.ExpectedReturn = &expected
	}
	switch action {
	case "off":
		request.Action = map[bool]string{false: "drain", true: "disable"}[request.Stop]
	case "on":
		request.Action = "resume"
	case "placement":
		if request.LastResort = explicitValue(f, "last-resort", &lastResort); request.LastResort == nil {
			return errors.New("placement requires --last-resort=true|false")
		}
	case "profile":
		if !flagSet(f, "shared") || shared && reserve <= 0 || !shared && flagSet(f, "interactive-reserve-gb") {
			return errors.New("profile requires --shared=true --interactive-reserve-gb GiB, or --shared=false")
		}
		request.SharedHost = &myce.SharedHostProfile{InteractiveReserveGB: reserve}
	case "role":
		if request.Role = explicitValue(f, "role", &role); request.Role == nil {
			return errors.New("role requires --role node|services|interactive")
		}
	}
	connect := a.owner
	if action == "status" {
		connect = a.client
	}
	c, err := connect()
	if err != nil {
		return err
	}
	defer closeClient(c)
	path := "/api/hosts/" + url.PathEscape(f.Arg(0))
	if device {
		return hostDevice(ctx, std, c, path, f.Arg(1), deviceAction, request.Reason)
	}
	path += "/maintenance"
	method, body := http.MethodPost, any(request)
	if action == "status" {
		method, body = http.MethodGet, nil
		if !history {
			path += "?view=compact"
		}
	}
	var report myce.HostMaintenanceStatus
	readCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	err = c.Call(readCtx, method, path, body, &report)
	stop()
	if err != nil {
		return err
	}
	if waitFlag {
		err = waitQuiescent(ctx, c, path, timeout, &report)
	} else if action == "status" && !report.Healthy {
		// 0 healthy; 3 degraded: fresh, consistent workers with explained
		// faults; 1 missing, stale or inconsistent worker evidence.
		err = errors.New("host health incomplete: missing, stale or inconsistent worker evidence")
		if report.State == "degraded" {
			err = failure(3, "host degraded: "+strings.Join(report.DegradedReasons(), "; "))
		}
	}
	return errors.Join(printJSON(std.Out, report), err)
}

// waitQuiescent reads the host's report until it has no work or cleanup.
// Waiting only observes: no timeout releases an attempt or preparation.
func waitQuiescent(ctx context.Context, c myce.Client, path string, timeout time.Duration, report *myce.HostMaintenanceStatus) error {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for !report.Quiescent {
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.New("host maintenance wait timed out; custody unchanged")
		case <-timer.C:
		}
		read, stop := context.WithTimeout(ctx, 5*time.Second)
		err := c.Call(read, http.MethodGet, path, nil, report)
		stop()
		if err != nil {
			return err
		}
	}
	return nil
}

// hostDevice withholds or returns one device, named as the host reports it.
func hostDevice(ctx context.Context, std stdio, c myce.Client, path, selector, action, reason string) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var report myce.HostMaintenanceStatus
	if err := c.Call(ctx, http.MethodGet, path+"/maintenance", nil, &report); err != nil {
		return err
	}
	d, err := report.ResolveDevice(selector)
	if err != nil {
		return err
	}
	var revision uint64
	for _, p := range report.DeviceMaintenance {
		if p.Platform == d.Platform && p.Identity == d.Identity {
			revision = p.Revision
		}
	}
	request := myce.DeviceMaintenanceRequest{Action: action, Platform: d.Platform, Identity: d.Identity, Reason: reason, IfRevision: &revision}
	return c.Call(ctx, http.MethodPost, path+"/devices/maintenance", request, std.Out)
}

func policy(ctx context.Context, std stdio, args []string) error {
	if len(args) == 0 || args[0] != "get" && args[0] != "set" {
		return errors.New("usage: myce policy get [--yaml] | set policy.yaml --if-revision N")
	}
	f, a := newFlags(std, "policy "+args[0])
	asYAML := f.Bool("yaml", false, "export policy YAML (revision is printed to stderr)")
	revision := f.String("if-revision", "", "required current policy revision (set)")
	if err := parseMixed(f, args[1:]); err != nil {
		return err
	}
	var record myce.PriorityPolicyRecord
	if args[0] == "get" {
		if f.NArg() != 0 || *revision != "" {
			return errors.New("policy get accepts no file or revision")
		}
		c, err := a.client()
		if err != nil {
			return err
		}
		defer closeClient(c)
		if err := c.Call(ctx, http.MethodGet, "/api/policy", nil, &record); err != nil {
			return err
		}
	} else {
		expected, err := strconv.ParseUint(*revision, 10, 64)
		if err != nil || f.NArg() != 1 {
			return errors.New("policy set requires a file and --if-revision N")
		}
		c, err := a.owner()
		if err != nil {
			return err
		}
		defer closeClient(c)
		ctx, stop := context.WithTimeout(ctx, 15*time.Second)
		defer stop()
		if record, err = c.ApplyPriorityPolicyFile(ctx, f.Arg(0), expected); err != nil {
			return err
		}
	}
	if *asYAML {
		fmt.Fprintf(std.Err, "policy revision %d\n", record.Revision)
		return yaml.NewEncoder(std.Out).Encode(record.Policy)
	}
	return printJSON(std.Out, record)
}

const parityUsage = "usage: myce parity list --project P | add --project P --work WORK [--kind KIND] --evidence JOB | remove --project P --work WORK --kind KIND\nKIND names a kind of machine, never a host: an OS (linux, mac), an architecture (x86, arm) and/or a platform (cuda, xpu, metal, cpu), for example cuda, mac or linux/amd64/cuda"

// parity edits the project's own production approvals, which name kinds of
// machine (MY-51), with the authority the project submits with.
func parity(ctx context.Context, std stdio, args []string) error {
	if len(args) == 0 || args[0] != "list" && args[0] != "add" && args[0] != "remove" {
		return &ExitError{2, errors.New(parityUsage)}
	}
	f, a := newFlags(std, "parity "+args[0])
	var request myce.ParityRequest
	f.StringVar(&request.Project, "project", "", "project that owns the production work")
	f.StringVar(&request.Work, "work", "", "exact work identity: kind:<name>, program:<type> or extension:<name>")
	f.StringVar(&request.Kind, "kind", "", "kind of machine: OS, architecture and/or platform, e.g. cuda, mac or linux/amd64/cuda; add defaults to the kind the evidence ran as")
	f.StringVar(&request.Evidence, "evidence", "", "succeeded check or experiment job that compared outputs on a machine of that kind")
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	bad := f.NArg() != 0 || request.Project == ""
	switch args[0] {
	case "add":
		bad = bad || request.Work == ""
	case "remove":
		bad = bad || request.Work == "" || request.Kind == "" || request.Evidence != ""
	default:
		bad = bad || request.Kind != "" || request.Evidence != ""
	}
	if bad {
		return &ExitError{2, errors.New(parityUsage)}
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	switch args[0] {
	case "list":
		return call(ctx, std, a, false, http.MethodGet, "/api/parity?project="+url.QueryEscape(request.Project), nil)
	case "add":
		return call(ctx, std, a, false, http.MethodPost, "/api/parity", request)
	}
	return call(ctx, std, a, false, http.MethodPost, "/api/parity/remove", request)
}

func environments(ctx context.Context, std stdio, args []string) error {
	const usage = "usage: myce env list | get NAME"
	if len(args) == 0 {
		return errors.New(usage)
	}
	if args[0] != "list" && args[0] != "get" {
		return unknownCommand("env " + args[0])
	}
	f, a := newFlags(std, "env "+args[0])
	count := map[string]int{"list": 0, "get": 1}[args[0]]
	if err := parseExactArgs(f, args[1:], count, usage); err != nil {
		return err
	}
	path := "/api/environments"
	if count == 1 {
		path += "/" + url.PathEscape(f.Arg(0))
	}
	return call(ctx, std, a, false, http.MethodGet, path, nil)
}

func file(ctx context.Context, std stdio, args []string) error {
	const usage = "usage: myce file put [--project NAME] FILE | get --size-bytes N SHA256 DEST"
	if len(args) == 0 {
		return errors.New(usage)
	}
	if args[0] != "put" && args[0] != "get" {
		return unknownCommand("file " + args[0])
	}
	f, a := newFlags(std, "file "+args[0])
	size := f.Int64("size-bytes", -1, "expected file byte count for get")
	project := f.String("project", "", "project the put belongs to")
	if err := parseExactArgs(f, args[1:], map[string]int{"put": 1, "get": 2}[args[0]], usage); err != nil {
		return err
	}
	if args[0] == "get" && *size < 0 {
		return errors.New("get requires --size-bytes, SHA256 and a new destination")
	}
	c, err := a.client()
	if err != nil {
		return err
	}
	defer closeClient(c)
	if args[0] == "get" {
		return downloadNew(ctx, c, myce.FileRef{SHA256: f.Arg(0), SizeBytes: *size}, f.Arg(1))
	}
	if *project != "" {
		ctx = myce.WithFileStoreSubmission(ctx, myce.Spec{Project: *project})
	}
	ref, err := myce.IdentifyFile(f.Arg(0))
	if err == nil {
		err = c.UploadFile(ctx, f.Arg(0), ref)
	}
	if err != nil {
		return err
	}
	return printJSON(std.Out, ref)
}

// downloadNew resumes a verified download and publishes it under an unused name.
func downloadNew(ctx context.Context, c myce.Client, ref myce.FileRef, dest string) error {
	if _, err := os.Lstat(dest); err == nil {
		return errors.New("destination exists")
	} else if !os.IsNotExist(err) {
		return err
	}
	partial := dest + ".myce-partial"
	if err := c.DownloadFile(ctx, ref, partial); err != nil {
		return err
	}
	if err := os.Link(partial, dest); err != nil {
		return err
	}
	if err := os.Remove(partial); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(dest))
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func leave(ctx context.Context, std stdio, args []string) error {
	f, a := newFlags(std, "leave")
	hostname, _ := os.Hostname()
	name := f.String("name", hostname, "worker to stop lending")
	now := f.Bool("now", false, "stop all running attempts")
	if err := parseExactArgs(f, args, 0, "leave accepts flags only"); err != nil {
		return err
	}
	token := a.token
	if token == "" {
		token = os.Getenv("MYCE_TOKEN")
	}
	var c myce.Client
	var err error
	worker := ""
	if a.config == "" && (token != "" || a.joining != "") {
		c, err = myce.ForegroundWorkerClient(a.address, token, a.joining, flagSet(f, "queue"))
	} else {
		auth := a.resolved()
		c, err = auth.Client(a.address, token)
		worker = auth.WorkerName
	}
	if err != nil {
		return err
	}
	defer closeClient(c)
	if !flagSet(f, "name") && worker != "" {
		*name = worker
	}
	send := func(now bool) (bool, error) {
		var reply struct {
			Waiting bool `json:"waiting_for_non_resumable"`
		}
		err := c.Call(ctx, http.MethodPost, "/api/workers/"+url.PathEscape(*name)+"/leave", map[string]bool{"now": now}, &reply)
		return reply.Waiting, err
	}
	waiting, err := send(*now)
	if err != nil || !waiting {
		return err
	}
	fmt.Fprint(std.Out, "A non-resumable job is running. Wait for it to finish, or stop and restart it? [wait/stop]: ")
	answer, err := bufio.NewReader(std.In).ReadString('\n')
	if err != nil {
		return fmt.Errorf("worker is leaving and waiting for its job. Use --now to stop it: %w", err)
	}
	switch strings.TrimSpace(answer) {
	case "wait", "":
		return nil
	case "stop":
		_, err := send(true)
		return err
	}
	return errors.New("expected wait or stop. Worker remains leaving and waiting")
}

const fleetUsage = "usage: myce fleet upgrade [--release VERSION] [--urgency normal|critical] [--host HOST]\n       myce fleet close --config WORKER_CONFIG --release-manifest FILE OPERATION"

func fleet(ctx context.Context, std stdio, args []string) error {
	if len(args) == 0 {
		return errors.New(fleetUsage)
	}
	if args[0] != "upgrade" && args[0] != "close" {
		return unknownCommand("fleet " + args[0])
	}
	if args[0] == "close" {
		return fleetClose(ctx, std, args[1:])
	}
	f, a := newFlags(std, "fleet upgrade")
	var request myce.FleetUpgradeRequest
	f.StringVar(&request.Release, "release", "", "approved signed release (default: current approval)")
	f.StringVar(&request.Urgency, "urgency", "normal", "normal: take over running work or defer; critical: may stop work")
	f.StringVar(&request.Host, "host", "", "update only this host's worker service")
	if err := parseExactArgs(f, args[1:], 0, fleetUsage); err != nil {
		return err
	}
	return call(ctx, std, a, false, http.MethodPost, "/api/fleet/upgrade", request)
}

// fleetClose records, on a recovered worker, how its fleet upgrade ended.
func fleetClose(ctx context.Context, std stdio, args []string) error {
	f := flag.NewFlagSet("fleet close", flag.ContinueOnError)
	f.SetOutput(std.Err)
	config := f.String("config", "", "the recovered worker's installed config")
	manifest := f.String("release-manifest", "", "signed manifest for the restored worker release")
	if err := parsePositionals(f, args, 1, fleetUsage); err != nil {
		return err
	}
	if *config == "" || *manifest == "" {
		return errors.New(fleetUsage)
	}
	signed, err := os.ReadFile(*manifest)
	if err != nil {
		return err
	}
	closed, err := myce.CloseFleetUpgradeOnWorker(ctx, *config, f.Arg(0), signed)
	if err != nil {
		return err
	}
	return printJSON(std.Out, closed)
}
