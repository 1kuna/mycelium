package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	neturl "net/url"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mycelium/internal/myce"
	"mycelium/internal/skillbundle"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "_inspect-custodian-handles" {
		if err := inspectCustodianHandlesCommand(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	if len(os.Args) > 1 && os.Args[1] == "_native-exec" {
		if err := myce.NativeExec(os.Args[2:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(125)
		}
		return
	}
	if err := myce.GuardRootStartup(); err != nil {
		log.Print(err)
		os.Exit(exitCode(err))
	}
	// Version is a read-only probe, including for older fleet helpers that
	// decode combined stdout/stderr as JSON.
	versionProbe := len(os.Args) > 1 && (os.Args[1] == "version" || os.Args[1] == "--version" || os.Args[1] == "-v")
	// Release tooling may invoke an unreleased candidate during assembly.
	if len(os.Args) > 1 && os.Args[1] != "release" && !versionProbe && !strings.HasPrefix(os.Args[1], "_") && os.Args[1] != "skill" && os.Args[1] != "resident" {
		skillbundle.New(myce.BuildVersion, os.Stderr).Refresh(skillbundle.LocalDirs())
	}
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		var resultErr *ResultError
		if errors.As(err, &resultErr) {
			fmt.Fprintln(os.Stderr, err)
		} else {
			log.Print(err)
		}
		os.Exit(exitCode(err))
	}
}
func env(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}
func run(args []string) error {
	probe := myce.LocalMachineProbe()
	if len(args) > 0 && args[0] == "queue" {
		probe.Command = myce.OnboardingMountCommand()
	}
	return runWithProbe(args, probe)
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

func runWithProbe(args []string, probe myce.MachineProbe) error {
	return runWithJoiningDiscovery(args, probe, myce.MDNSDiscovery{})
}

func runWithJoiningDiscovery(args []string, probe myce.MachineProbe, joiningDiscovery myce.Discovery) error {
	if len(args) > 0 && args[0] == "_inspect-custodian-handles" {
		return inspectCustodianHandlesCommand(args[1:])
	}
	if len(args) > 0 && args[0] == "_native-exec" {
		return myce.NativeExec(args[1:])
	}
	if err := myce.GuardRootStartup(); err != nil {
		return err
	}
	if len(args) == 0 {
		return errors.New(topLevelUsage)
	}
	name, options := args[0], args[1:]
	if name == "host" && len(options) > 0 && options[0] == "install" {
		return setupCommand(args)
	}
	ctx := context.Background()
	interruptible := false
	switch name {
	case "status", "pause", "resume", "wait", "submit", "cancel", "leave", "usage", "efficiency", "ledger", "logs", "policy", "reserve", "exclude", "host", "run", "result", "job":
		interruptible = true
	case "worker":
		interruptible = len(options) > 0 && options[0] == "cache"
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
	switch name {
	case "_command-exec":
		return myce.CommandExec(options)
	case "help", "--help", "-h":
		fmt.Fprintln(os.Stdout, topLevelUsage)
		return nil
	case "--version", "-v":
		name = "version"
		fallthrough
	case "version", "release", "status", "pause", "resume", "submit", "cancel", "leave", "usage", "efficiency", "ledger", "logs", "policy", "reserve", "exclude", "host":
		_, err := queueCLI(os.Stdout, os.Stderr, name == "status").Dispatch(ctx, name, options)
		return err
	case "wait":
		return waitCommand(ctx, options, os.Stdout, os.Stderr)
	case "run":
		return runCommand(ctx, options, os.Stdout, os.Stderr)
	case "result":
		return resultCommand(ctx, options, os.Stderr)
	case "job":
		return jobCommand(ctx, options, os.Stdout)
	case "telemetry":
		return hostTelemetryCommand(ctx, options, probe, os.Stdout)
	case "gpu-telemetry-client":
		return gpuTelemetryClientCommand(ctx, options, os.Stdout)
	case "resident":
		return &myce.HTTPError{Code: "job_resident_retired", Message: "call a catalog model through /v1 or start a native sidecar (docs/services.md)"}
	case "fleet":
		return fleetCommand(ctx, options, os.Stdout)
	case "fleet-apply":
		return runFleetApply(ctx, options)
	case "skill":
		return skillCommand(options, os.Stdout)
	case "invite":
		return inviteCommand(options)
	case "spec":
		return specCommand(options, os.Stdout, os.Stderr)
	case "file":
		return fileCommand(options)
	case "parity":
		return parityCommand(ctx, options, os.Stdout)
	case "env":
		return environmentCommand(ctx, options, os.Stdout)
	case "portability":
		return portabilityCommand(ctx, options, os.Stdout)
	case "adapter":
		return adapterCommand(ctx, options, os.Stdout, os.Stderr)
	case "extension":
		return extensionCommand(options)
	case "worker":
		if interruptible {
			return workerCacheCommand(ctx, options[1:], os.Stdout)
		}
		return workerEnvCommand(ctx, options, os.Stdout)
	case "device":
		return deviceCommand(options, os.Stdout)
	case "resolve-custodian-startup":
		return resolveCustodianStartupCommand(options)
	case "resolve-native":
		return resolveNativeCommand(options)
	case "disable", "enable":
		return errors.New("retired host control; use myce host drain|disable|resume HOST")
	case "doctor", "install", "uninstall":
		if name == "doctor" && hasEnrollmentFlag(options, "--project") {
			return projectDoctor(ctx, options, os.Stdout, os.Stderr)
		}
		return setupCommand(args)
	case "detect":
		return detectCommand(ctx, options, probe)
	case "credential":
		return credentialCommand(ctx, options, os.Stdout)
	case "service":
		return serviceCommand(options)
	case "init":
		return initCommand(options, os.Stdout, os.Stderr)
	case "model":
		return modelCommand(options)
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
		return &exitError{2, fmt.Errorf("unknown command %q\n%s", name, topLevelUsage)}
	}
	return runtimeCommand(args, probe, joiningDiscovery)
}

func runtimeCommand(args []string, probe myce.MachineProbe, joiningDiscovery myce.Discovery) error {
	queue := myce.QueueServiceConfig{Probe: probe}
	worker := myce.WorkerStartup{Probe: probe, Discovery: joiningDiscovery}
	w, m := &worker.Worker, &worker.Worker.Machine
	var dev myce.DevConfig
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	f.StringVar(&queue.ServiceConfigPath, "service-config", "", "saved installed service configuration")
	f.StringVar(&w.Custodian, "attempt-custodian", "", "internal detached attempt owner")
	f.StringVar(&worker.JoiningFile, "joining-file", env("MYCE_JOINING_FILE", ""), "privately supplied invitation (discovery plus saved address)")
	f.BoolVar(&queue.Discovery, "discovery", true, "advertise a pinned TLS joining endpoint over DNS-SD")
	f.StringVar(&queue.DiscoveryListen, "discovery-listen", "", "TLS joining listen address (default saved port, or select and save an automatic port)")
	f.BoolVar(&queue.AllowReleaseDowngrade, "allow-downgrade", false, "explicitly re-approve an equal or older enrollment release")
	f.StringVar(&queue.ReleaseManifest, "release-manifest", "", "approved signed enrollment release manifest")
	f.StringVar(&queue.ReleaseKey, "release-key", "", "provisioned publisher Ed25519 public key PEM")
	f.StringVar(&queue.ReleaseURL, "release-url", "", "approved HTTPS release directory")
	f.StringVar(&queue.ReleaseCA, "release-ca", "", "provisioned publisher CA PEM (default ordinary HTTPS trust)")
	f.StringVar(&queue.IdentityDir, "identity-dir", "", "durable joining identity directory (default DB.joining)")
	f.StringVar(&queue.HostConfigPath, "host-config", "", "physical-host production hold policy YAML")
	f.StringVar(&queue.ProjectConfigPath, "project-config", "", "initial project policy YAML (later edits: myce policy set)")
	f.StringVar(&queue.Endpoint, "queue", env("MYCE_QUEUE", "http://127.0.0.1:7331"), "queue address")
	f.StringVar(&queue.Token, "token", env("MYCE_TOKEN", ""), "shared fleet token (prefer MYCE_TOKEN)")
	// DefValue is only help text; keep the actual environment default private.
	f.Lookup("token").DefValue = ""
	f.StringVar(&queue.DebugListen, "debug-listen", "", "optional loopback-only queue profiling address (disabled by default)")
	f.StringVar(&queue.Address, "listen", "127.0.0.1:7331", "queue listen address")
	f.StringVar(&queue.Database, "db", "myce-state/myce.db", "SQLite database file")
	sharedQueueProof := f.Bool("shared-queue-proof", false, "opt in to the loopback PostgreSQL laptop proof (queue or join)")
	f.StringVar(&queue.SharedAuthority, "shared-authority", "", "queue: run as a shared-queue member of this PostgreSQL authority (DSN without a password; docs/operations.md#shared-queue-cutover-and-rollback)")
	f.StringVar(&queue.SharedAuthorityPasswordFile, "shared-authority-password-file", "", "queue: private file (chmod 600) holding the shared authority password")
	f.BoolVar(&queue.CommitUnderLock, "queue-commit-under-lock", false, "temporarily commit queue state under the lock")
	f.StringVar(&queue.UploadSpoolDir, "upload-spool-dir", "", "queue model-upload directory (default private directory beside DB)")
	f.DurationVar(&queue.LogRetention, "log-retention", myce.DefaultLogRetention, "retention of completed batch and inactive model-server logs")
	f.Int64Var(&queue.UploadSpoolBytes, "upload-spool-bytes", myce.DefaultUploadSpoolBytes, "total model-upload bytes (-1: measured free disk capacity)")
	f.StringVar(&queue.OutputDeliveryRoot, "output-delivery-root", "", "queue NAS destination root for opt-in async_nas outputs")
	f.StringVar(&queue.FileStore, "file-store", "", "authoritative file storage folder (default beside database)")
	f.StringVar(&queue.HealthNotify, "health-notify", os.Getenv("MYCE_HEALTH_NOTIFY"), "queue health notifier executable (--check and JSON stdin)")
	f.DurationVar(&queue.HealthStorageDelay, "health-storage-delay", myce.DefaultHealthStorageDelay, "storage unavailability duration before health alert")
	f.DurationVar(&queue.CheckpointExpiryGrace, "checkpoint-expiry-grace", myce.DefaultCheckpointExpiryGrace, "legacy NAS checkpoint ownership reporting grace")
	f.DurationVar(&queue.FileRetention, "file-retention", myce.DefaultFileRetention, "terminal job input/result retention, default 72h (0 retains until explicit release)")
	f.Int64Var(&queue.FileStoreProductionReserve, "file-store-production-reserve", 0, "file-store bytes reserved for production-tier submissions")
	f.Int64Var(&queue.FileStoreBytes, "file-store-bytes", 100<<30, "authoritative files plus upload reservations limit")
	f.StringVar(&w.FileCacheRoot, "file-cache", "", "local reproducible file cache folder")
	f.Int64Var(&w.FileCacheLimit, "file-cache-bytes", 0, "local file/shared-input cache bytes each (0: automatic from disk headroom)")
	f.StringVar(&queue.Checkpoints, "checkpoints", "./checkpoints", "queue NAS checkpoint root")
	f.StringVar(&w.CheckpointRoot, "checkpoint-root", env("MYCE_CHECKPOINT_ROOT", ""), "worker-local NAS root (may differ from queue mount path)")
	extensionRoot := f.String("extension-root", "", "local extension library/cache (opt in)")
	jobFileRoot := f.String("job-file-root", "", "local shared-storage root for extension job inputs/outputs")
	f.StringVar(&w.CacheRoot, "model-cache", "", "worker local model cache directory")
	f.StringVar(&w.SecretRoot, "secret-root", "", "worker-local directory of mode-0600 named secrets")
	f.StringVar(&w.ModelRoot, "model-root", "", "worker model source/acquisition root on NAS or local disk")
	f.Var((*myce.NativeRootPaths)(&w.NativeReadRoots), "native-read-root", "operator-granted native read-only root (absolute; repeat; empty clears)")
	f.Var((*myce.NativeRootPaths)(&w.NativeExecuteRoots), "native-exec-root", "operator-granted native read/execute root (absolute; repeat; empty clears)")
	f.IntVar(&w.CopyParallel, "model-copy-parallel", 1, "maximum concurrent NAS copies per worker")
	f.Int64Var(&w.CacheLimit, "model-cache-bytes", 100*1024*1024*1024, "maximum active model cache bytes; also the model snapshot cache budget")
	heartbeat := f.Duration("heartbeat", time.Second, "worker check-in interval")
	f.StringVar(&worker.MemoryMode, "memory-mode", "auto", "memory source: auto, unified, dedicated, or fixed")
	f.IntVar(&m.CPUReserveCores, "reserve-cpu-cores", 0, "logical cores reserved for the owner")
	f.IntVar(&m.CPUBudgetCores, "cpu-budget-cores", 0, "initial host CPU allowance; zero uses logical cores minus reserve")
	f.Float64Var(&m.HostMemoryBudgetGB, "host-memory-budget-gb", 0, "explicit initial RAM cap in GiB; zero uses live RAM for dedicated hosts")
	f.BoolVar(&m.HostMemoryBudgetMeasured, "host-memory-budget-measured", false, "legacy shared-host measured allowance setting; queue policy is authoritative")
	f.Float64Var(&m.MemoryCeilingSlackGB, "memory-ceiling-slack-gb", 0, "extra GiB per declared RAM ceiling (counts against host budget)")
	f.BoolVar(&w.RequireMemoryCeilings, "require-memory-ceilings", false, "refuse startup unless per-attempt cgroup v2 memory ceilings are enforceable; require host_memory_gb")
	f.Int64Var(&w.MemorySwapMaxBytes, "memory-swap-max-bytes", 0, "swap allowance per memory ceiling in bytes")
	f.StringVar(&w.GPUTelemetryHelper, "gpu-telemetry-helper", "", "optional read-only GPU telemetry executable (absolute path; empty disables helper)")
	f.Float64Var(&w.HostMemoryReserveGB, "reserve-host-memory-gb", 0, "host RAM reserve in GiB")
	f.Float64Var(&m.ReservedMemoryGB, "reserve-memory-gb", 0, "discrete GPU memory to keep outside Mycelium")
	f.IntVar(&queue.ProductionRetries, "production-infrastructure-retries", myce.DefaultProductionInfrastructureRetries, "maximum infrastructure requeues per production job")
	f.DurationVar(&queue.ProductionLossTimeout, "production-loss-timeout", 0, "minimum production silence allowance; zero learns check-in timing")
	f.DurationVar(&queue.DeadlineLossTimeout, "deadline-loss-timeout", 0, "minimum deadline silence allowance; zero learns check-in timing")
	f.DurationVar(&queue.ExperimentLossTimeout, "experiment-loss-timeout", 0, "minimum experiment silence allowance; zero learns check-in timing")
	f.DurationVar(&queue.RestartGrace, "restart-grace", myce.RestartGrace, "worker recovery grace after queue restart")
	f.StringVar(&w.StateDir, "state-dir", "", "durable local worker spool directory")
	hostname, _ := os.Hostname()
	f.StringVar(&m.ID, "name", hostname, "unique machine name")
	hostID := f.String("host-id", hostname, "physical host identity shared by every per-card worker")
	f.StringVar(&worker.DeviceSettings, "device-settings", "", "saved per-device selector/capacity settings (JSON)")
	f.StringVar(&m.Device, "device", "", "comma-separated cards offered by this machine worker (omitted offers all)")
	gpu := f.String("gpu", "", "GPU override: cuda, xpu, metal, or fake (join auto-detects when omitted)")
	f.Float64Var(&m.FreeMemoryGB, "memory-gb", 0, "memory cap in GiB (required for fixed/XPU/fake budgets)")
	environments := f.String("environments", "", "comma-separated ready environment names or lock-file paths")
	models := f.String("models", "", "comma-separated already loaded model names")
	environmentFile := f.String("environment-config", "", "shared NAS environment catalog")
	f.StringVar(&w.EnvironmentSourceRoot, "environment-root", "", "worker-local NAS environment catalog directory")
	f.StringVar(&w.EnvironmentRoot, "environment-cache", "", "local environment cache directory")
	environmentLimit := f.Int64("environment-cache-bytes", 0, "active environment cache bytes (omitted: auto-size from cache disk)")
	modelFile := f.String("model-config", "", "model YAML config shared by queue and workers")
	modelIdle := f.Duration("model-idle", 0, "override model idle timeout")
	modelWait := f.Duration("model-wait", 0, "override maximum model wait")
	f.StringVar(&w.ModelListen, "model-listen", "127.0.0.1:0", "worker model proxy listen address")
	f.StringVar(&w.ModelAdvertise, "model-advertise", "", "worker model proxy URL reachable by queue")
	f.BoolVar(&w.Enrollment, "enrollment", false, "record small runner smoke and exact-session enrollment")
	f.BoolVar(&w.DailyUse, "daily-use", false, "take work only after 5 idle minutes, on external power, with known safe heat signals")
	f.BoolVar(&w.Laptop, "laptop", false, "require external power even in dedicated mode")
	f.BoolVar(&w.Desktop, "desktop", false, "declare a desktop; allow GPU-only thermal coverage on external power")
	f.IntVar(&m.MaxJobs, "max-jobs", 0, "optional maximum simultaneous jobs/calls per physical host (0 means unlimited)")
	f.IntVar(&dev.Workers, "workers", 2, "fake workers in dev mode")
	f.IntVar(&dev.Devices, "fake-gpus", 1, "GPU components per fake machine in dev mode (use --workers 1)")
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
	f = runtimeFlags(f)
	if err := f.Parse(args[1:]); err != nil {
		return err
	}
	if args[0] == "join" && f.NArg() != 0 {
		return fmt.Errorf("%s accepts flags only", args[0])
	}
	if args[0] == "join" {
		var err error
		w.ServiceConfig, err = loadJoinSettings(f, queue.ServiceConfigPath, m.ID, os.Stderr)
		if err != nil {
			return err
		}
		if w.ServiceConfig == nil {
			if dev.MemoryGB != 0 && *gpu != "fake" {
				return errors.New("--fake-memory-gb requires --gpu fake")
			}
			m.FreeMemoryGB = dev.MemoryGB
		} else if w.Desktop && w.Laptop {
			return errors.New("installed worker cannot be both a desktop and a laptop")
		}
	}
	if args[0] == "dev" && queue.Token == "" {
		queue.Token = "dev-token"
	}
	if args[0] == "join" {
		var e error
		w.Unit, e = myce.CurrentWorkerUnit(w.Custodian)
		if e != nil {
			return e
		}
		if w.Unit != "" && !myce.ValidWorkerUnit(w.Unit) {
			return errors.New("invalid worker unit")
		}
	}
	if queue.SharedAuthority != "" && args[0] != "queue" || queue.SharedAuthorityPasswordFile != "" && queue.SharedAuthority == "" {
		return errors.New("--shared-authority applies to myce queue; --shared-authority-password-file requires it")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *sharedQueueProof {
		if args[0] != "queue" && args[0] != "join" {
			return errors.New("--shared-queue-proof requires queue or join")
		}
		var explicitToken, explicitDB, explicitCheckpoints bool
		var unsupported string
		f.Visit(func(option *flag.Flag) {
			switch option.Name {
			case "token":
				explicitToken = true
			case "db":
				explicitDB = true
			case "checkpoints":
				explicitCheckpoints = true
			case "shared-queue-proof", "listen", "file-store":
			default:
				unsupported = option.Name
			}
		})
		if !explicitToken || queue.Token == "" || queue.ServiceConfigPath != "" || worker.JoiningFile != "" {
			return errors.New("shared queue proof requires an explicit disposable --token and no installed configuration")
		}
		if args[0] == "queue" {
			if unsupported != "" || f.NArg() != 0 || !explicitDB || !explicitCheckpoints || queue.FileStore == "" {
				return errors.New("shared queue proof uses only --listen, --db, --checkpoints, --file-store and --token, with explicit disposable paths")
			}
			listener, err := net.Listen("tcp", queue.Address)
			if err != nil {
				return err
			}
			defer listener.Close()
			return myce.ServeSharedQueueProof(ctx, listener, myce.SharedQueueMemberConfig{
				Postgres: os.Getenv("MYCE_SHARED_QUEUE_PG_DSN"),
				Database: queue.Database, Checkpoints: queue.Checkpoints, FileStore: queue.FileStore,
				Token: queue.Token, Clock: myce.RealClock{},
			})
		}
		endpoint, err := neturl.Parse(queue.Endpoint)
		if err != nil || endpoint.Scheme != "http" || !net.ParseIP(endpoint.Hostname()).IsLoopback() || w.StateDir == "" {
			return errors.New("shared queue proof worker requires a loopback queue URL and a disposable --state-dir")
		}
	}
	var client myce.Client
	var invitation *myce.Invitation
	if worker.JoiningFile != "" {
		i, e := myce.ReadInvitation(worker.JoiningFile)
		if e != nil {
			return e
		}
		invitation = &i
		queue.Token = i.Token
	}
	if queue.Token == "" {
		return errors.New("set MYCE_TOKEN to the shared fleet token (dev defaults to dev-token)")
	}
	client = myce.Client{URL: queue.Endpoint, Token: queue.Token, SharedQueueProof: *sharedQueueProof}
	if invitation != nil && args[0] != "join" {
		explicit := ""
		f.Visit(func(v *flag.Flag) {
			if v.Name == "queue" {
				explicit = queue.Endpoint
			}
		})
		if explicit == "" {
			explicit = invitation.Address
		}
		var e error
		client, e = invitation.Client(explicit)
		if e != nil {
			return e
		}
	}

	mc, err := myce.ReadModels(*modelFile)
	if err != nil {
		return err
	}
	if *modelIdle > 0 {
		mc.Idle = *modelIdle
	}
	if *modelWait > 0 {
		mc.Wait = *modelWait
	}
	hosts, err := myce.ReadHostPolicies(queue.HostConfigPath)
	if err != nil {
		return err
	}
	ec, err := myce.ReadEnvironments(*environmentFile)
	if err != nil {
		return err
	}
	explicit := map[string]bool{}
	f.Visit(func(option *flag.Flag) { explicit[option.Name] = true })
	switch args[0] {
	case "dev":
		if queue.FileRetention < 0 {
			return errors.New("file-retention must be nonnegative")
		}
		if f.NArg() != 0 {
			return errors.New("unexpected dev arguments; use myce dev clock advance <duration>")
		}
		if dev.MemoryGB == 0 {
			dev.MemoryGB = 64
		}
		dev.ProjectPolicies, err = myce.ReadProjectPolicies(queue.ProjectConfigPath)
		if err != nil {
			return err
		}
		dev.HostPolicies, dev.EnvironmentConfig, dev.ModelConfig = hosts, ec, mc
		dev.Address, dev.Database, dev.Checkpoints, dev.Token = queue.Address, queue.Database, queue.Checkpoints, queue.Token
		dev.GPU, dev.HostID, dev.Environments, dev.Models = *gpu, *hostID, split(*environments), split(*models)
		dev.FileStore, dev.FileStoreLimit, dev.FileStoreProductionReserve = queue.FileStore, queue.FileStoreBytes, queue.FileStoreProductionReserve
		dev.FileRetention, dev.NASCheckpoints, dev.OutputDeliveryRoot = queue.FileRetention, explicit["checkpoints"], queue.OutputDeliveryRoot
		dev.ExtensionRoot, dev.JobFileRoot, dev.EnvironmentCacheLimit = *extensionRoot, *jobFileRoot, *environmentLimit
		dev.ProductionInfrastructureRetries, dev.Interval = &queue.ProductionRetries, *heartbeat
		return dev.Serve(ctx, os.Stdout)
	case "queue":
		if f.NArg() != 0 {
			return errors.New("queue accepts flags only")
		}
		queue.NASConfigured = explicit["checkpoints"]
		queue.HostPolicies, queue.Environments, queue.Models = hosts, ec, mc
		return queue.Serve(ctx, os.Stdout, os.Stderr)
	case "join":
		worker.Invitation, worker.QueueAddressExplicit, worker.ExplicitGPUOptions = invitation, explicit["queue"], explicit
		w.ExtensionRoot, w.JobFileRoot, w.EnvironmentLimit = *extensionRoot, *jobFileRoot, *environmentLimit
		w.LogRetention, w.SuperviseProcess, w.Interval, w.ModelConfig, w.Client = queue.LogRetention, true, *heartbeat, mc, client
		m.HostID, m.GPU, m.Environments, m.Models = *hostID, *gpu, split(*environments), split(*models)
		return worker.Run(ctx, os.Stdout, os.Stderr)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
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
	out := []string{}
	for _, v := range strings.Split(v, ",") {
		v = strings.TrimSpace(v)
		if v != "" {
			out = append(out, v)
		}
	}
	return out
}
