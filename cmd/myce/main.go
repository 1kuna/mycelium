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
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	serviceConfigPath := f.String("service-config", "", "saved installed service configuration")
	custodian := f.String("attempt-custodian", "", "internal detached attempt owner")
	joiningFile := f.String("joining-file", env("MYCE_JOINING_FILE", ""), "privately supplied invitation (discovery plus saved address)")
	discovery := f.Bool("discovery", true, "advertise a pinned TLS joining endpoint over DNS-SD")
	discoveryListen := f.String("discovery-listen", "", "TLS joining listen address (default saved port, or select and save an automatic port)")
	allowReleaseDowngrade := f.Bool("allow-downgrade", false, "explicitly re-approve an equal or older enrollment release")
	releaseManifest := f.String("release-manifest", "", "approved signed enrollment release manifest")
	releaseKey := f.String("release-key", "", "provisioned publisher Ed25519 public key PEM")
	releaseURL := f.String("release-url", "", "approved HTTPS release directory")
	releaseCA := f.String("release-ca", "", "provisioned publisher CA PEM (default ordinary HTTPS trust)")
	identityDir := f.String("identity-dir", "", "durable joining identity directory (default DB.joining)")
	hostConfig := f.String("host-config", "", "physical-host production hold policy YAML")
	projectConfig := f.String("project-config", "", "initial project policy YAML (later edits: myce policy set)")
	url := f.String("queue", env("MYCE_QUEUE", "http://127.0.0.1:7331"), "queue address")
	token := f.String("token", env("MYCE_TOKEN", ""), "shared fleet token (prefer MYCE_TOKEN)")
	// DefValue is only help text; keep the actual environment default private.
	f.Lookup("token").DefValue = ""
	debugListen := f.String("debug-listen", "", "optional loopback-only queue profiling address (disabled by default)")
	address := f.String("listen", "127.0.0.1:7331", "queue listen address")
	db := f.String("db", "myce-state/myce.db", "SQLite database file")
	sharedQueueProof := f.Bool("shared-queue-proof", false, "opt in to the loopback PostgreSQL laptop proof (queue or join)")
	sharedAuthority := f.String("shared-authority", "", "queue: run as a shared-queue member of this PostgreSQL authority (DSN without a password; docs/operations.md#shared-queue-cutover-and-rollback)")
	sharedPasswordFile := f.String("shared-authority-password-file", "", "queue: private file (chmod 600) holding the shared authority password")
	queueCommitUnderLock := f.Bool("queue-commit-under-lock", false, "temporarily commit queue state under the lock")
	uploadSpoolDir := f.String("upload-spool-dir", "", "queue model-upload directory (default private directory beside DB)")
	logRetention := f.Duration("log-retention", myce.DefaultLogRetention, "retention of completed batch and inactive model-server logs")
	uploadSpoolBytes := f.Int64("upload-spool-bytes", myce.DefaultUploadSpoolBytes, "total model-upload bytes (-1: measured free disk capacity)")
	outputDeliveryRoot := f.String("output-delivery-root", "", "queue NAS destination root for opt-in async_nas outputs")
	fileStore := f.String("file-store", "", "authoritative file storage folder (default beside database)")
	healthNotify := f.String("health-notify", os.Getenv("MYCE_HEALTH_NOTIFY"), "queue health notifier executable (--check and JSON stdin)")
	healthStorageDelay := f.Duration("health-storage-delay", myce.DefaultHealthStorageDelay, "storage unavailability duration before health alert")
	checkpointExpiryGrace := f.Duration("checkpoint-expiry-grace", myce.DefaultCheckpointExpiryGrace, "legacy NAS checkpoint ownership reporting grace")
	fileRetention := f.Duration("file-retention", myce.DefaultFileRetention, "terminal job input/result retention, default 72h (0 retains until explicit release)")
	fileStoreProductionReserve := f.Int64("file-store-production-reserve", 0, "file-store bytes reserved for production-tier submissions")
	fileStoreLimit := f.Int64("file-store-bytes", 100<<30, "authoritative files plus upload reservations limit")
	fileCache := f.String("file-cache", "", "local reproducible file cache folder")
	fileCacheLimit := f.Int64("file-cache-bytes", 0, "local file/shared-input cache bytes each (0: automatic from disk headroom)")
	checkpoint := f.String("checkpoints", "./checkpoints", "queue NAS checkpoint root")
	workerCheckpoint := f.String("checkpoint-root", env("MYCE_CHECKPOINT_ROOT", ""), "worker-local NAS root (may differ from queue mount path)")
	extensionRoot := f.String("extension-root", "", "local extension library/cache (opt in)")
	jobFileRoot := f.String("job-file-root", "", "local shared-storage root for extension job inputs/outputs")
	cacheRoot := f.String("model-cache", "", "worker local model cache directory")
	secretRoot := f.String("secret-root", "", "worker-local directory of mode-0600 named secrets")
	modelRoot := f.String("model-root", "", "worker model source/acquisition root on NAS or local disk")
	var nativeReadRoots, nativeExecuteRoots myce.NativeRootPaths
	f.Var(&nativeReadRoots, "native-read-root", "operator-granted native read-only root (absolute; repeat; empty clears)")
	f.Var(&nativeExecuteRoots, "native-exec-root", "operator-granted native read/execute root (absolute; repeat; empty clears)")
	copyParallel := f.Int("model-copy-parallel", 1, "maximum concurrent NAS copies per worker")
	cacheLimit := f.Int64("model-cache-bytes", 100*1024*1024*1024, "maximum active model cache bytes; also the model snapshot cache budget")
	heartbeat := f.Duration("heartbeat", time.Second, "worker check-in interval")
	memoryMode := f.String("memory-mode", "auto", "memory source: auto, unified, dedicated, or fixed")
	cpuReserve := f.Int("reserve-cpu-cores", 0, "logical cores reserved for the owner")
	cpuBudget := f.Int("cpu-budget-cores", 0, "initial host CPU allowance; zero uses logical cores minus reserve")
	hostBudget := f.Float64("host-memory-budget-gb", 0, "explicit initial RAM cap in GiB; zero uses live RAM for dedicated hosts")
	hostBudgetMeasured := f.Bool("host-memory-budget-measured", false, "legacy shared-host measured allowance setting; queue policy is authoritative")
	memorySlack := f.Float64("memory-ceiling-slack-gb", 0, "extra GiB per declared RAM ceiling (counts against host budget)")
	requireCeilings := f.Bool("require-memory-ceilings", false, "refuse startup unless per-attempt cgroup v2 memory ceilings are enforceable; require host_memory_gb")
	memorySwap := f.Int64("memory-swap-max-bytes", 0, "swap allowance per memory ceiling in bytes")
	gpuTelemetryHelper := f.String("gpu-telemetry-helper", "", "optional read-only GPU telemetry executable (absolute path; empty disables helper)")
	hostReserve := f.Float64("reserve-host-memory-gb", 0, "host RAM reserve in GiB")
	reserve := f.Float64("reserve-memory-gb", 0, "discrete GPU memory to keep outside Mycelium")
	productionRetries := f.Int("production-infrastructure-retries", myce.DefaultProductionInfrastructureRetries, "maximum infrastructure requeues per production job")
	productionLoss := f.Duration("production-loss-timeout", 0, "minimum production silence allowance; zero learns check-in timing")
	deadlineLoss := f.Duration("deadline-loss-timeout", 0, "minimum deadline silence allowance; zero learns check-in timing")
	experimentLoss := f.Duration("experiment-loss-timeout", 0, "minimum experiment silence allowance; zero learns check-in timing")
	restartGrace := f.Duration("restart-grace", myce.RestartGrace, "worker recovery grace after queue restart")
	stateDir := f.String("state-dir", "", "durable local worker spool directory")
	hostname, _ := os.Hostname()
	name := f.String("name", hostname, "unique machine name")
	hostID := f.String("host-id", hostname, "physical host identity shared by every per-card worker")
	deviceSettings := f.String("device-settings", "", "saved per-device selector/capacity settings (JSON)")
	device := f.String("device", "", "comma-separated cards offered by this machine worker (omitted offers all)")
	gpu := f.String("gpu", "", "GPU override: cuda, xpu, metal, or fake (join auto-detects when omitted)")
	memory := f.Float64("memory-gb", 0, "memory cap in GiB (required for fixed/XPU/fake budgets)")
	environments := f.String("environments", "", "comma-separated ready environment names or lock-file paths")
	models := f.String("models", "", "comma-separated already loaded model names")
	environmentFile := f.String("environment-config", "", "shared NAS environment catalog")
	environmentSourceRoot := f.String("environment-root", "", "worker-local NAS environment catalog directory")
	environmentRoot := f.String("environment-cache", "", "local environment cache directory")
	environmentLimit := f.Int64("environment-cache-bytes", 0, "active environment cache bytes (omitted: auto-size from cache disk)")
	modelFile := f.String("model-config", "", "model YAML config shared by queue and workers")
	modelIdle := f.Duration("model-idle", 0, "override model idle timeout")
	modelWait := f.Duration("model-wait", 0, "override maximum model wait")
	modelListen := f.String("model-listen", "127.0.0.1:0", "worker model proxy listen address")
	modelAdvertise := f.String("model-advertise", "", "worker model proxy URL reachable by queue")
	enrollment := f.Bool("enrollment", false, "record small runner smoke and exact-session enrollment")
	dailyUse := f.Bool("daily-use", false, "take work only after 5 idle minutes, on external power, with known safe heat signals")
	laptop := f.Bool("laptop", false, "require external power even in dedicated mode")
	desktop := f.Bool("desktop", false, "declare a desktop; allow GPU-only thermal coverage on external power")
	maxJobs := f.Int("max-jobs", 0, "optional maximum simultaneous jobs/calls per physical host (0 means unlimited)")
	workers := f.Int("workers", 2, "fake workers in dev mode")
	fakeGPUs := f.Int("fake-gpus", 1, "GPU components per fake machine in dev mode (use --workers 1)")
	fakeMemory := f.Float64("fake-memory-gb", 0, "simulated memory per fake worker in GiB")
	fakeUnifiedMemory := new(bool)
	if args[0] == "dev" {
		f.BoolVar(fakeUnifiedMemory, "fake-unified-memory", false, "simulate unified GPU memory with one fake worker")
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
	var workerConfig *myce.ServiceConfig
	if args[0] == "join" {
		var err error
		workerConfig, err = loadJoinSettings(f, *serviceConfigPath, *name, os.Stderr)
		if err != nil {
			return err
		}
		if workerConfig == nil {
			if *fakeMemory != 0 && *gpu != "fake" {
				return errors.New("--fake-memory-gb requires --gpu fake")
			}
			*memory = *fakeMemory
		} else if *desktop && *laptop {
			return errors.New("installed worker cannot be both a desktop and a laptop")
		}
	}
	if args[0] == "dev" && *token == "" {
		*token = "dev-token"
	}
	workerUnit := ""
	if args[0] == "join" {
		var e error
		workerUnit, e = myce.CurrentWorkerUnit(*custodian)
		if e != nil {
			return e
		}
		if workerUnit != "" {
			if !myce.ValidWorkerUnit(workerUnit) {
				return errors.New("invalid worker unit")
			}
		}

	}
	if *sharedAuthority != "" && args[0] != "queue" || *sharedPasswordFile != "" && *sharedAuthority == "" {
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
		if !explicitToken || *token == "" || *serviceConfigPath != "" || *joiningFile != "" {
			return errors.New("shared queue proof requires an explicit disposable --token and no installed configuration")
		}
		if args[0] == "queue" {
			if unsupported != "" || f.NArg() != 0 || !explicitDB || !explicitCheckpoints || *fileStore == "" {
				return errors.New("shared queue proof uses only --listen, --db, --checkpoints, --file-store and --token, with explicit disposable paths")
			}
			listener, err := net.Listen("tcp", *address)
			if err != nil {
				return err
			}
			defer listener.Close()
			return myce.ServeSharedQueueProof(ctx, listener, myce.SharedQueueMemberConfig{
				Postgres: os.Getenv("MYCE_SHARED_QUEUE_PG_DSN"),
				Database: *db, Checkpoints: *checkpoint, FileStore: *fileStore,
				Token: *token, Clock: myce.RealClock{},
			})
		}
		endpoint, err := neturl.Parse(*url)
		if err != nil || endpoint.Scheme != "http" || !net.ParseIP(endpoint.Hostname()).IsLoopback() || *stateDir == "" {
			return errors.New("shared queue proof worker requires a loopback queue URL and a disposable --state-dir")
		}
	}
	var client myce.Client
	var invitation *myce.Invitation
	if *joiningFile != "" {
		i, e := myce.ReadInvitation(*joiningFile)
		if e != nil {
			return e
		}
		invitation = &i
		*token = i.Token
	}
	if *token == "" {
		return errors.New("set MYCE_TOKEN to the shared fleet token (dev defaults to dev-token)")
	}
	client = myce.Client{URL: *url, Token: *token, SharedQueueProof: *sharedQueueProof}
	if invitation != nil && args[0] != "join" {
		explicit := ""
		f.Visit(func(v *flag.Flag) {
			if v.Name == "queue" {
				explicit = *url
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
	hosts, err := myce.ReadHostPolicies(*hostConfig)
	if err != nil {
		return err
	}
	ec, err := myce.ReadEnvironments(*environmentFile)
	if err != nil {
		return err
	}
	nasConfigured := false
	f.Visit(func(value *flag.Flag) {
		if value.Name == "checkpoints" {
			nasConfigured = true
		}
	})
	switch args[0] {
	case "dev":
		if *fileRetention < 0 {
			return errors.New("file-retention must be nonnegative")
		}
		if f.NArg() != 0 {
			return errors.New("unexpected dev arguments; use myce dev clock advance <duration>")
		}
		if *fakeMemory == 0 {
			*fakeMemory = 64
		}
		policies, e := myce.ReadProjectPolicies(*projectConfig)
		if e != nil {
			return e
		}
		d, err := myce.StartDev(myce.DevConfig{EnvironmentCacheLimit: *environmentLimit, OutputDeliveryRoot: *outputDeliveryRoot, Devices: *fakeGPUs, FakeUnifiedMemory: *fakeUnifiedMemory, ProductionInfrastructureRetries: productionRetries, FileStore: *fileStore, FileStoreLimit: *fileStoreLimit, FileStoreProductionReserve: *fileStoreProductionReserve, FileRetention: *fileRetention, NASCheckpoints: nasConfigured, ExtensionRoot: *extensionRoot, JobFileRoot: *jobFileRoot, HostPolicies: hosts, HostID: *hostID, ProjectPolicies: policies, EnvironmentConfig: ec, ModelConfig: mc, Address: *address, Database: *db, Checkpoints: *checkpoint, Token: *token, GPU: *gpu, Environments: split(*environments), Models: split(*models), Workers: *workers, MemoryGB: *fakeMemory, Interval: *heartbeat})
		if err != nil {
			return err
		}
		fmt.Printf("Mycelium dev: %s · %d fake workers · token dev-token unless overridden\n", d.URL, *workers)
		select {
		case <-ctx.Done():
			return d.Close()
		case err := <-d.Errors():
			return errors.Join(err, d.Close())
		}
	case "queue":
		if f.NArg() != 0 {
			return errors.New("queue accepts flags only")
		}
		return (myce.QueueServiceConfig{
			Address: *address, Database: *db, Checkpoints: *checkpoint, Endpoint: *url, Token: *token,
			FileStore: *fileStore, FileStoreBytes: *fileStoreLimit, FileRetention: *fileRetention,
			FileStoreProductionReserve: *fileStoreProductionReserve, OutputDeliveryRoot: *outputDeliveryRoot,
			UploadSpoolDir: *uploadSpoolDir, UploadSpoolBytes: *uploadSpoolBytes,
			IdentityDir: *identityDir, DiscoveryListen: *discoveryListen, Discovery: *discovery,
			DebugListen: *debugListen, HealthNotify: *healthNotify, HealthStorageDelay: *healthStorageDelay,
			CheckpointExpiryGrace: *checkpointExpiryGrace, ServiceConfigPath: *serviceConfigPath,
			HostConfigPath: *hostConfig, ProjectConfigPath: *projectConfig, ReleaseManifest: *releaseManifest,
			ReleaseKey: *releaseKey, ReleaseURL: *releaseURL, ReleaseCA: *releaseCA,
			AllowReleaseDowngrade: *allowReleaseDowngrade, NASConfigured: nasConfigured,
			SharedAuthority: *sharedAuthority, SharedAuthorityPasswordFile: *sharedPasswordFile,
			LogRetention: *logRetention, ProductionRetries: *productionRetries, CommitUnderLock: *queueCommitUnderLock,
			ProductionLossTimeout: *productionLoss, DeadlineLossTimeout: *deadlineLoss,
			ExperimentLossTimeout: *experimentLoss, RestartGrace: *restartGrace,
			Probe: probe, HostPolicies: hosts, Environments: ec, Models: mc,
		}).Serve(ctx, os.Stdout, os.Stderr)
	case "join":
		explicit := map[string]bool{}
		f.Visit(func(v *flag.Flag) { explicit[v.Name] = true })
		return (myce.WorkerStartup{
			Probe: probe, Discovery: joiningDiscovery, Invitation: invitation, JoiningFile: *joiningFile,
			QueueAddressExplicit: explicit["queue"], MemoryMode: *memoryMode,
			ExplicitGPUOptions: explicit, DeviceSettings: *deviceSettings,
			Worker: myce.Worker{
				ServiceConfig: workerConfig, Custodian: *custodian, Unit: workerUnit,
				NativeReadRoots: []string(nativeReadRoots), NativeExecuteRoots: []string(nativeExecuteRoots),
				Enrollment: *enrollment, FileCacheRoot: *fileCache, FileCacheLimit: *fileCacheLimit,
				DailyUse: *dailyUse, Laptop: *laptop, Desktop: *desktop, ExtensionRoot: *extensionRoot,
				HostMemoryReserveGB: *hostReserve,
				JobFileRoot:         *jobFileRoot, RequireMemoryCeilings: *requireCeilings, MemorySwapMaxBytes: *memorySwap,
				GPUTelemetryHelper: *gpuTelemetryHelper, LogRetention: *logRetention, SuperviseProcess: true,
				EnvironmentSourceRoot: *environmentSourceRoot, EnvironmentRoot: *environmentRoot, EnvironmentLimit: *environmentLimit,
				SecretRoot: *secretRoot, CopyParallel: *copyParallel, CacheRoot: *cacheRoot, ModelRoot: *modelRoot, CacheLimit: *cacheLimit,
				CheckpointRoot: *workerCheckpoint, Interval: *heartbeat, ModelConfig: mc, ModelListen: *modelListen,
				ModelAdvertise: *modelAdvertise, StateDir: *stateDir, Client: client,
				Machine: myce.Machine{
					CPUReserveCores: *cpuReserve, CPUBudgetCores: *cpuBudget, MaxJobs: *maxJobs,
					HostMemoryBudgetGB: *hostBudget, HostMemoryBudgetMeasured: *hostBudgetMeasured, MemoryCeilingSlackGB: *memorySlack,
					HostID: *hostID, ID: *name, GPU: *gpu, Device: *device, FreeMemoryGB: *memory, ReservedMemoryGB: *reserve,
					Environments: split(*environments), Models: split(*models),
				},
			},
		}).Run(ctx, os.Stdout, os.Stderr)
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
