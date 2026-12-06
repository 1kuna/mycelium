package cli

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"mycelium/internal/myce"
	"mycelium/internal/skillbundle"
)

func Main() {
	if err := run(os.Args[1:], runtimeProbe(os.Args[1:]), myce.MDNSDiscovery{}, true); err != nil && !errors.Is(err, flag.ErrHelp) {
		message := err.Error()
		if len(os.Args) > 1 {
			switch os.Args[1] {
			case "status", "wait", "run", "result", "host", "spec", "portability":
				message = myce.StatusAdvice(message)
			}
		}
		var resultErr *myce.ResultError
		if errors.As(err, &resultErr) || len(os.Args) > 1 && (os.Args[1] == "_native-exec" || os.Args[1] == "_inspect-custodian-handles") {
			fmt.Fprintln(os.Stderr, message)
		} else {
			log.Print(message)
		}
		os.Exit(ExitStatus(err))
	}
}
func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func Run(args []string) error {
	return run(args, runtimeProbe(args), myce.MDNSDiscovery{}, false)
}

func runtimeProbe(args []string) myce.MachineProbe {
	probe := myce.LocalMachineProbe()
	if len(args) > 0 && args[0] == "queue" {
		probe.Command = myce.OnboardingMountCommand()
	}
	return probe
}

const topLevelUsage = `Usage: myce COMMAND [options]

  join     Lend this machine
  leave    Stop lending this machine
  run      Run a job
  status   See jobs and machines
  wait     Wait for a job
  result   Get job outputs
  cancel   Cancel a job

To add a machine, run myce invite and paste its output there.
Run myce COMMAND --help for command options.`

func RunWithJoiningDiscovery(args []string, probe myce.MachineProbe, joiningDiscovery myce.Discovery) error {
	return run(args, probe, joiningDiscovery, false)
}

func run(args []string, probe myce.MachineProbe, joiningDiscovery myce.Discovery, refreshSkill bool) error {
	if len(args) == 0 {
		return errors.New(topLevelUsage)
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
	switch name {
	case "release", "version", "--version", "-v", "skill":
	default:
		if refreshSkill && !strings.HasPrefix(name, "_") {
			skillbundle.New(myce.BuildVersion, os.Stderr).Refresh(skillbundle.LocalDirs())
		}
	}
	ctx := context.Background()
	interruptible := false
	switch name {
	case "status", "pause", "resume", "wait", "submit", "cancel", "leave", "logs", "policy", "host", "run", "result", "spec":
		interruptible = true
	case "dev":
		interruptible = len(options) > 0 && options[0] == "--"
	case "queue":
		interruptible = len(options) > 0 && (options[0] == "cutover" || options[0] == "rollback")
	}
	if interruptible {
		var stop context.CancelFunc
		ctx, stop = signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
		defer stop()
	}
	a := CLI{In: os.Stdin, Out: os.Stdout, Err: os.Stderr, parentPID: os.Getppid(), localStatus: name == "status"}
	switch name {
	case "_command-exec":
		return myce.CommandExec(options)
	case "help", "--help", "-h":
		fmt.Fprintln(os.Stdout, topLevelUsage)
		return nil
	case "version", "--version", "-v":
		return a.version(ctx, options)
	case "release":
		return a.release(ctx, options)
	case "status":
		return a.status(ctx, options)
	case "pause", "resume":
		return a.pause(ctx, name, options)
	case "submit":
		return a.submit(ctx, options)
	case "cancel":
		return a.cancel(ctx, options)
	case "leave":
		return a.leave(ctx, options)
	case "logs":
		return a.logs(ctx, options)
	case "policy":
		return a.policy(ctx, options)
	case "host":
		return a.host(ctx, options)
	case "run":
		return a.run(ctx, options)
	case "wait":
		return a.wait(ctx, options)
	case "result":
		return a.result(ctx, options)
	case "telemetry":
		return hostTelemetryCommand(ctx, options, probe, os.Stdout)
	case "gpu-telemetry-client":
		return gpuTelemetryClientCommand(ctx, options, os.Stdout)
	case "fleet":
		return a.fleet(ctx, options)
	case "fleet-apply":
		return runFleetApply(ctx, options)
	case "skill":
		return skillCommand(options, os.Stdout)
	case "invite":
		return inviteCommand(options)
	case "spec":
		return specCommand(ctx, options, os.Stdout, os.Stderr)
	case "file":
		return a.file(ctx, options)
	case "parity":
		return a.parity(ctx, options)
	case "env":
		return a.environment(ctx, options)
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
	case "notify":
		return a.notify(ctx, options)
	case "service":
		return serviceCommand(options)
	case "init":
		return initCommand(options, os.Stdout, os.Stderr)
	case "dev":
		if interruptible {
			return myce.DevCommandSession(ctx, options[1:], os.Stdin, os.Stdout, os.Stderr)
		}
		if len(options) > 0 && options[0] == "clock" {
			return devClockCommand(options[1:], os.Stdout)
		}
	case "queue":
		if interruptible {
			return sharedQueueMigrationCommand(ctx, options[0], options[1:], os.Stdout)
		}
	case "join":
	default:
		return unknownCommand(name)
	}
	return runtimeCommand(args, probe, joiningDiscovery)
}

func unknownCommand(name string) error {
	return &ExitError{2, fmt.Errorf("unknown command %q\n%s", name, topLevelUsage)}
}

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
		v = strings.TrimSpace(v)
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}
