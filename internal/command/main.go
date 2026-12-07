// Package command is the myce binary's command line. Each queue command
// parses its own flags, calls one queue route and prints the reply; local
// commands call the package that owns their work.
package command

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"mycelium/internal/myce"
	"mycelium/internal/skillbundle"
)

const usage = `Usage: myce COMMAND [options]

  join     Lend this machine
  leave    Stop lending this machine
  run      Run a job
  status   See jobs and machines
  wait     Wait for a job
  result   Get job outputs
  cancel   Cancel a job

To add a machine, run myce invite and paste its output there.
Run myce COMMAND --help for command options.`

// stdio is a command's standard streams.
type stdio struct {
	In       io.Reader
	Out, Err io.Writer
}

// queueCommands talk to the queue and stop on SIGINT or SIGTERM.
var queueCommands = map[string]func(context.Context, stdio, []string) error{
	"status": status, "wait": wait, "result": result, "logs": logs,
	"pause": pause, "resume": resume, "cancel": cancel, "submit": submit, "run": run,
	"leave": leave, "notify": notify, "host": host, "policy": policy,
	"file": file, "parity": parity, "env": environments,
}

func Main() {
	args := os.Args[1:]
	err := dispatch(args, runtimeProbe(args), myce.MDNSDiscovery{}, true)
	if err == nil || errors.Is(err, flag.ErrHelp) {
		return
	}
	var resultErr *resultError
	if errors.As(err, &resultErr) || len(args) > 0 && (args[0] == "_native-exec" || args[0] == "_inspect-custodian-handles") {
		fmt.Fprintln(os.Stderr, err)
	} else {
		log.Print(err)
	}
	os.Exit(ExitStatus(err))
}

func Run(args []string) error {
	return RunWithJoiningDiscovery(args, runtimeProbe(args), myce.MDNSDiscovery{})
}

func runtimeProbe(args []string) myce.MachineProbe {
	probe := myce.LocalMachineProbe()
	if len(args) > 0 && args[0] == "queue" {
		probe.Command = myce.OnboardingMountCommand()
	}
	return probe
}

func RunWithJoiningDiscovery(args []string, probe myce.MachineProbe, joiningDiscovery myce.Discovery) error {
	return dispatch(args, probe, joiningDiscovery, false)
}

func dispatch(args []string, probe myce.MachineProbe, joiningDiscovery myce.Discovery, refreshSkill bool) error {
	if len(args) == 0 {
		return errors.New(usage)
	}
	name, options := args[0], args[1:]
	switch name {
	case "_inspect-custodian-handles":
		return inspectCustodianHandlesCommand(options)
	case "_native-exec":
		if err := myce.NativeExec(options); err != nil {
			return &ExitError{125, err}
		}
		return nil
	}
	if err := myce.GuardRootStartup(); err != nil {
		return err
	}
	if refreshSkill && !strings.HasPrefix(name, "_") && name != "release" && name != "version" && name != "--version" && name != "-v" && name != "skill" {
		skillbundle.New(myce.BuildVersion, os.Stderr).Refresh(skillbundle.LocalDirs())
	}
	ctx := context.Background()
	std := stdio{os.Stdin, os.Stdout, os.Stderr}
	if command, ok := queueCommands[name]; ok {
		ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
		return command(ctx, std, options)
	}
	switch name {
	case "_command-exec":
		return myce.CommandExec(options)
	case "help", "--help", "-h":
		fmt.Fprintln(os.Stdout, usage)
		return nil
	case "version", "--version", "-v":
		return version(options)
	case "release":
		return releaseCommand(ctx, std, options)
	case "telemetry":
		return hostTelemetryCommand(ctx, options, probe, os.Stdout)
	case "gpu-telemetry-client":
		return gpuTelemetryClientCommand(ctx, options, os.Stdout)
	case "fleet-apply":
		return runFleetApply(ctx, options)
	case "skill":
		return skillCommand(options, os.Stdout)
	case "invite":
		return inviteCommand(options)
	case "spec":
		ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
		return specCommand(ctx, options, os.Stdout, os.Stderr)
	case "portability":
		return portabilityCommand(ctx, options, os.Stdout)
	case "adapter":
		return adapterCommand(ctx, options, os.Stdout, os.Stderr)
	case "extension":
		return extensionCommand(options)
	case "resolve-custodian-startup":
		return resolveCustodianStartupCommand(options)
	case "resolve-native":
		return resolveNativeCommand(options)
	case "install", "uninstall":
		return setupCommand(args)
	case "detect":
		return detectCommand(ctx, options, probe)
	case "service":
		return serviceCommand(options)
	case "init":
		return initCommand(options, os.Stdout, os.Stderr)
	case "dev":
		if len(options) > 0 && options[0] == "--" {
			ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
			defer stop()
			return myce.DevCommandSession(ctx, options[1:], os.Stdin, os.Stdout, os.Stderr)
		}
		if len(options) > 0 && options[0] == "clock" {
			return devClockCommand(options[1:], os.Stdout)
		}
	case "queue":
		if len(options) > 0 && (options[0] == "cutover" || options[0] == "rollback") {
			ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
			defer stop()
			return sharedQueueMigrationCommand(ctx, options[0], options[1:], os.Stdout)
		}
	case "join":
	default:
		return unknownCommand(name)
	}
	return runtimeCommand(args, probe, joiningDiscovery)
}

func unknownCommand(name string) error {
	return &ExitError{2, fmt.Errorf("unknown command %q\n%s", name, usage)}
}

// runtimeCommand starts a long-running role: join (a worker), queue or dev.
func runtimeCommand(args []string, probe myce.MachineProbe, joiningDiscovery myce.Discovery) error {
	node := myce.NodeRuntime{
		Queue:  myce.QueueServiceConfig{Probe: probe},
		Worker: myce.WorkerStartup{Probe: probe, Discovery: joiningDiscovery},
		Dev:    myce.DevConfig{Devices: 1},
	}
	queue, worker, dev := &node.Queue, &node.Worker, &node.Dev
	w, m := &worker.Worker, &worker.Worker.Machine
	settings := myce.RuntimeServiceDefaults()
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	f.StringVar(&queue.ServiceConfigPath, "service-config", "", "saved installed service configuration")
	f.StringVar(&w.Custodian, "attempt-custodian", "", "internal detached attempt owner")
	f.BoolVar(&queue.Discovery, "discovery", true, "advertise a pinned TLS joining endpoint over DNS-SD")
	f.BoolVar(&queue.AllowReleaseDowngrade, "allow-downgrade", false, "explicitly re-approve an equal or older enrollment release")
	f.StringVar(&queue.ReleaseManifest, "release-manifest", "", "approved signed enrollment release manifest")
	f.StringVar(&queue.ReleaseKey, "release-key", "", "provisioned publisher Ed25519 public key PEM")
	f.StringVar(&queue.ReleaseURL, "release-url", "", "approved HTTPS release directory")
	f.StringVar(&queue.ReleaseCA, "release-ca", "", "provisioned publisher CA PEM (default ordinary HTTPS trust)")
	f.StringVar(&queue.IdentityDir, "identity-dir", "", "durable joining identity directory (default DB.joining)")
	f.StringVar(&queue.Token, "token", os.Getenv("MYCE_TOKEN"), "shared fleet token (prefer MYCE_TOKEN)")
	// DefValue is only help text; keep the actual environment default private.
	f.Lookup("token").DefValue = ""
	f.StringVar(&queue.DebugListen, "debug-listen", "", "optional loopback-only queue profiling address (disabled by default)")
	f.BoolVar(&node.SharedQueueProof, "shared-queue-proof", false, "opt in to the loopback PostgreSQL laptop proof (queue or join)")
	f.BoolVar(&queue.CommitUnderLock, "queue-commit-under-lock", false, "temporarily commit queue state under the lock")
	f.StringVar(&queue.HealthNotify, "health-notify", os.Getenv("MYCE_HEALTH_NOTIFY"), "queue health notifier executable (--check and JSON stdin)")
	f.StringVar(&queue.NotifyAllow, "notify-allow", os.Getenv("MYCE_NOTIFY_ALLOW"), "private hosts, addresses or CIDR ranges project completion receivers may use (comma-separated; default public addresses only)")
	f.DurationVar(&queue.HealthStorageDelay, "health-storage-delay", myce.DefaultHealthStorageDelay, "storage unavailability duration before health alert")
	f.DurationVar(&queue.CheckpointExpiryGrace, "checkpoint-expiry-grace", myce.DefaultCheckpointExpiryGrace, "legacy NAS checkpoint ownership reporting grace")
	f.DurationVar(&queue.FileRetention, "file-retention", myce.DefaultFileRetention, "terminal job input/result retention, default 72h (0 retains until explicit release)")
	f.StringVar(&w.FileCacheRoot, "file-cache", "", "local reproducible file cache folder")
	f.StringVar(&queue.Checkpoints, "checkpoints", "./checkpoints", "queue NAS checkpoint root")
	f.StringVar(&w.CheckpointRoot, "checkpoint-root", os.Getenv("MYCE_CHECKPOINT_ROOT"), "worker-local NAS root (may differ from queue mount path)")
	f.StringVar(&node.ExtensionRoot, "extension-root", "", "local extension library/cache (opt in)")
	f.StringVar(&node.JobFileRoot, "job-file-root", "", "local shared-storage root for extension job inputs/outputs")
	f.Var((*myce.NativeRootPaths)(&w.NativeReadRoots), "native-read-root", "operator-granted native read-only root (absolute; repeat; empty clears)")
	f.Var((*myce.NativeRootPaths)(&w.NativeExecuteRoots), "native-exec-root", "operator-granted native read/execute root (absolute; repeat; empty clears)")
	f.StringVar(&worker.DeviceSettings, "device-settings", "", "saved per-device selector/capacity settings (JSON)")
	environments := f.String("environments", "", "comma-separated ready environment names or lock-file paths")
	f.IntVar(&m.MaxJobs, "max-jobs", 0, "optional maximum simultaneous jobs/calls per physical host (0 means unlimited)")
	f.IntVar(&dev.Workers, "workers", 2, "fake workers in dev mode")
	f.Float64Var(&dev.MemoryGB, "fake-memory-gb", 0, "simulated memory per fake worker in GiB")
	if args[0] == "dev" {
		f.BoolVar(&dev.FakeUnifiedMemory, "fake-unified-memory", false, "simulate unified GPU memory with one fake worker")
	}
	if args[0] == "join" {
		f.Bool("enrollment", false, "") // Joined previous-release units still pass it.
		f.BoolFunc("onboarding-benchmark", "", func(value string) error {
			_, err := strconv.ParseBool(value)
			return err
		})
	}
	myce.BindServiceFlags(f, &settings)
	f = runtimeFlags(f)
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if args[0] == "join" {
		if f.NArg() != 0 {
			return errors.New("join accepts flags only")
		}
		config, err := loadJoinSettings(f, queue.ServiceConfigPath, settings.Name, os.Stderr)
		if err != nil {
			return err
		}
		w.ServiceConfig = config
	}
	explicit := map[string]bool{}
	f.Visit(func(option *flag.Flag) { explicit[option.Name] = true })
	node.Settings = settings
	node.Environments = split(*environments)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return node.Start(ctx, args[0], f.NArg(), explicit, os.Stdout, os.Stderr)
}

func detectCommand(ctx context.Context, args []string, probe myce.MachineProbe) error {
	f := flag.NewFlagSet("detect", flag.ContinueOnError)
	path := f.String("config", "", "installed worker config (no credentials read)")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *path == "" {
		return errors.New("detect requires --config")
	}
	c, err := myce.ReadServiceConfig(*path)
	if err != nil {
		return err
	}
	ctx, cancel := myce.SetupTimeout(ctx)
	defer cancel()
	d, err := myce.DetectServiceHardware(ctx, c, probe, myce.LocalGPUAccessProbe())
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(d)
}

func split(v string) []string {
	var out []string
	for v := range strings.SplitSeq(v, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

type ExitError struct {
	Code  int
	Cause error
}

func (e *ExitError) Error() string { return e.Cause.Error() }
func (e *ExitError) ExitCode() int { return e.Code }
func (e *ExitError) Unwrap() error { return e.Cause }

func failure(code int, message string) error { return &ExitError{code, errors.New(message)} }

func ExitStatus(err error) int {
	if err == nil {
		return 0
	}
	if errors.Is(err, myce.ErrMemoryCeilingsRequired) {
		return 78
	}
	var coded interface{ ExitCode() int }
	if errors.As(err, &coded) {
		return coded.ExitCode()
	}
	var devExit *myce.DevCommandExit
	if errors.As(err, &devExit) {
		return devExit.Code
	}
	return 1
}
