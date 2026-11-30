package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"maps"
	"net"
	"net/http"
	neturl "net/url"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mycelium/internal/myce"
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
		localSkillInstaller(os.Stderr).refresh(localSkillDirs())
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
	if len(args) > 0 && args[0] == "_command-exec" {
		return myce.CommandExec(args[1:])
	}

	const usage = topLevelUsage
	if len(args) == 0 {
		return errors.New(usage)
	}
	if args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		fmt.Fprintln(os.Stdout, usage)
		return nil
	}
	if args[0] == "dev" && len(args) > 1 && args[1] == "clock" {
		return devClockCommand(args[2:], os.Stdout)
	}
	if args[0] == "dev" && len(args) > 1 && args[1] == "--" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return devCommandSession(ctx, args[2:], os.Stdin, os.Stdout, os.Stderr)
	}
	if args[0] == "version" || args[0] == "--version" || args[0] == "-v" {
		return versionCommand(args[1:])
	}
	if args[0] == "telemetry" {
		return hostTelemetryCommand(context.Background(), args[1:], probe, os.Stdout)
	}
	if args[0] == "gpu-telemetry-client" {
		return gpuTelemetryClientCommand(context.Background(), args[1:], os.Stdout)
	}
	if args[0] == "resident" {
		return &myce.HTTPError{Code: "job_resident_retired", Message: "call a catalog model through /v1 or start a native sidecar (docs/services.md)"}
	}
	if args[0] == "fleet" {
		return fleetCommand(context.Background(), args[1:], os.Stdout)
	}
	if args[0] == "fleet-apply" {
		return runFleetApply(context.Background(), args[1:])
	}
	if args[0] == "skill" {
		return skillCommand(args[1:], os.Stdout)
	}
	if args[0] == "release" {
		return releaseCommand(args[1:])
	}
	if args[0] == "invite" {
		return inviteCommand(args[1:])
	}
	if args[0] == "spec" {
		return specCommand(args[1:], os.Stdout, os.Stderr)
	}
	if args[0] == "file" {
		return fileCommand(args[1:])
	}
	if args[0] == "policy" {
		return policyCommand(args[1:], os.Stdout)
	}
	if args[0] == "parity" {
		return parityCommand(context.Background(), args[1:], os.Stdout)
	}
	if args[0] == "env" {
		return environmentCommand(context.Background(), args[1:], os.Stdout)
	}
	if args[0] == "portability" {
		return portabilityCommand(context.Background(), args[1:], os.Stdout)
	}
	if args[0] == "adapter" {
		return adapterCommand(context.Background(), args[1:], os.Stdout, os.Stderr)
	}
	if args[0] == "extension" {
		return extensionCommand(args[1:])
	}
	if args[0] == "worker" {
		if len(args) > 1 && args[1] == "cache" {
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return workerCacheCommand(ctx, args[2:], os.Stdout)
		}
		return workerEnvCommand(context.Background(), args[1:], os.Stdout)
	}
	if args[0] == "device" {
		return deviceCommand(args[1:], os.Stdout)
	}
	if args[0] == "reserve" {
		return reserveCommand(context.Background(), args[1:], os.Stdout)
	}
	if args[0] == "exclude" {
		return excludeCommand(context.Background(), args[1:], os.Stdout)
	}
	if args[0] == "host" {
		return hostMaintenanceCommand(context.Background(), args[1:], os.Stdout)
	}
	if args[0] == "resolve-custodian-startup" {
		return resolveCustodianStartupCommand(args[1:])
	}
	if args[0] == "resolve-native" {
		return resolveNativeCommand(args[1:])
	}
	if args[0] == "disable" || args[0] == "enable" {
		return errors.New("retired host control; use myce host drain|disable|resume HOST")
	}
	if args[0] == "doctor" && hasEnrollmentFlag(args[1:], "--project") {
		return projectDoctor(context.Background(), args[1:], os.Stdout, os.Stderr)
	}
	if args[0] == "install" || args[0] == "uninstall" || args[0] == "doctor" {
		return setupCommand(args)
	}
	if args[0] == "detect" {
		f := flag.NewFlagSet("detect", flag.ContinueOnError)
		path := f.String("config", "", "installed worker config (no credentials read)")
		if err := f.Parse(args[1:]); err != nil {
			return err
		}
		if f.NArg() != 0 || *path == "" {
			return errors.New("detect requires --config")
		}
		c, err := myce.ReadServiceConfig(*path)
		if err != nil {
			return err
		}
		ctx, cancel := myce.SetupTimeout(context.Background())
		defer cancel()
		d, err := myce.DetectServiceHardware(ctx, c, probe, myce.LocalGPUAccessProbe())
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(d)
	}
	if args[0] == "credential" {
		return credentialCommand(context.Background(), args[1:], os.Stdout)
	}
	if args[0] == "service" {
		return serviceCommand(args[1:])
	}
	if args[0] == "run" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return runCommand(ctx, args[1:], os.Stdout, os.Stderr)
	}
	if args[0] == "init" {
		return initCommand(args[1:], os.Stdout, os.Stderr)
	}
	if args[0] == "profile" {
		return profileCommand(args[1:], os.Stdout, os.Stderr)
	}
	if args[0] == "result" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return resultCommand(ctx, args[1:], os.Stderr)
	}
	if args[0] == "pause" || args[0] == "resume" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return pauseCommand(ctx, args[0], args[1:], os.Stdout)
	}
	if args[0] == "job" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return jobCommand(ctx, args[1:], os.Stdout)
	}
	if args[0] == "wait" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		return waitCommand(ctx, args[1:], os.Stdout, os.Stderr)
	}
	if args[0] == "model" {
		return modelCommand(args[1:])
	}
	if args[0] == "queue" && len(args) > 1 && (args[1] == "cutover" || args[1] == "rollback") {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return sharedQueueMigrationCommand(ctx, args[1], args[2:], os.Stdout)
	}
	switch args[0] {
	case "dev", "queue", "join", "submit", "usage", "status", "efficiency", "cancel", "leave", "ledger", "logs":
	default:
		return &exitError{2, fmt.Errorf("unknown command %q\n%s", args[0], usage)}
	}
	f := flag.NewFlagSet(args[0], flag.ContinueOnError)
	serviceConfigPath := f.String("service-config", "", "saved installed service configuration")
	custodian := f.String("attempt-custodian", "", "internal detached attempt owner")
	since := f.String("since", "7d", "usage lookback, up to 90d")
	by := f.String("by", "project", "usage grouping: project or machine")
	var clientConfig string
	var projectFlag, cancelKey string
	var cancelWait bool
	var cancelTimeout time.Duration
	if args[0] == "cancel" {
		f.StringVar(&projectFlag, "project", "", "project owning the submission key")
		f.StringVar(&cancelKey, "key", "", "submission key to cancel (requires --project, no job ID)")
		f.DurationVar(&cancelTimeout, "timeout", 0, "maximum time for cancel --wait (e.g. 30s)")
		f.BoolVar(&cancelWait, "wait", false, "wait until release is confirmed (exit 0); otherwise exit 75 while unconfirmed")
	}
	if args[0] == "efficiency" {
		f.StringVar(&projectFlag, "project", "", "show only this project's waits, steering cost and advice")
	}
	// Consumer commands resolve the installed authority; the consumer skill forbids
	// exporting MYCE_TOKEN, so no read may require it.
	installedClient := slices.Contains([]string{"status", "logs", "ledger", "cancel", "submit", "efficiency", "usage", "leave"}, args[0])
	if installedClient {
		f.StringVar(&clientConfig, "config", "", "installed config (default: installed worker, then queue)")
	}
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
	checkpointExpiryGrace := f.Duration("checkpoint-expiry-grace", myce.DefaultCheckpointExpiryGrace, "keep a settled job's NAS checkpoint folder this long after the job ends")
	fileRetention := f.Duration("file-retention", myce.DefaultFileRetention, "terminal job input/result retention, default 72h (0 retains until explicit release)")
	fileStoreProductionReserve := f.Int64("file-store-production-reserve", 0, "file-store bytes reserved for production-tier submissions")
	fileStoreLimit := f.Int64("file-store-bytes", 100<<30, "authoritative files plus upload reservations limit")
	fileCache := f.String("file-cache", "", "local reproducible file cache folder")
	fileCacheLimit := f.Int64("file-cache-bytes", 0, "local file/shared-input cache bytes each (0: automatic from disk headroom)")
	filesFrom := f.String("files-from", "", "upload explicitly mapped inputs from this local folder")
	checkpoint := f.String("checkpoints", "./checkpoints", "queue NAS checkpoint root")
	workerCheckpoint := f.String("checkpoint-root", env("MYCE_CHECKPOINT_ROOT", ""), "worker-local NAS root (may differ from queue mount path)")
	extensionRoot := f.String("extension-root", "", "local extension library/cache (opt in)")
	jobFileRoot := f.String("job-file-root", "", "local shared-storage root for extension job inputs/outputs")
	cacheRoot := f.String("model-cache", "", "worker local model cache directory")
	secretRoot := f.String("secret-root", "", "worker-local directory of mode-0600 named secrets")
	f.String("model-approval-root", "", "retired")
	modelRoot := f.String("model-root", "", "worker model source/acquisition root on NAS or local disk")
	var nativeReadRoots, nativeExecuteRoots myce.NativeRootPaths
	f.Var(&nativeReadRoots, "native-read-root", "operator-granted native read-only root (absolute; repeat; empty clears)")
	f.Var(&nativeExecuteRoots, "native-exec-root", "operator-granted native read/execute root (absolute; repeat; empty clears)")
	copyParallel := f.Int("model-copy-parallel", 1, "maximum concurrent NAS copies per worker")
	cacheLimit := f.Int64("model-cache-bytes", 100*1024*1024*1024, "maximum active model cache bytes; also the model snapshot cache budget")
	productionGrace := f.Duration("preemption-stop-grace", 10*time.Second, "checkpoint grace and repeated-preemption minimum runtime; worker accelerator stop grace (capped at 15s)")
	f.DurationVar(productionGrace, "production-stop-grace", 10*time.Second, "legacy alias for preemption-stop-grace")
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
	hostReserve := f.Float64("reserve-host-memory-gb", 0, "host RAM reserve in GiB (unified uses the larger GPU/host reserve once)")
	reserve := f.Float64("reserve-memory-gb", 0, "GPU memory to keep outside Mycelium")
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
	// The installed argv still renders onboarding-benchmark for older configs.
	f.String("curve-max-concurrency", "", "retired")
	f.Bool("onboarding-benchmark", false, "retired; ignored")
	dailyUse := f.Bool("daily-use", false, "take work only after 5 idle minutes, on external power, with known safe heat signals")
	laptop := f.Bool("laptop", false, "require external power even in dedicated mode")
	desktop := f.Bool("desktop", false, "declare a desktop; allow GPU-only thermal coverage on external power")
	maxJobs := f.Int("max-jobs", 0, "optional maximum simultaneous jobs/calls per physical host (0 means unlimited)")
	workers := f.Int("workers", 2, "fake workers in dev mode")
	fakeGPUs := f.Int("fake-gpus", 1, "GPU components per fake machine in dev mode (use --workers 1)")
	fakeUnifiedMemory := new(bool)
	if args[0] == "dev" {
		f.BoolVar(fakeUnifiedMemory, "fake-unified-memory", false, "simulate unified GPU memory with one fake worker")
	}
	now := f.Bool("now", false, "stop every job on leave")
	full := f.Bool("full", false, "show full job IDs in status")
	statusJSON := f.Bool("json", false, "show status as JSON")
	statusHistory := f.Bool("history", false, "include all retained status detail (jobs, diagnostics and evidence)")
	statusSectionDetail := f.Bool("section-detail", false, "include all retained evidence for the selected sections")
	statusSections := f.String("sections", "", "status detail sections: jobs,machines,storage,work,alerts,health,efficiency,usage,diagnostics,idle")
	idleSince := f.String("idle-since", "", "start of idle history window (RFC3339, defaults to seven days ago)")
	idleIntervals := f.Bool("idle-intervals", false, "include per-slot and host idle interval evidence")
	statusJobs := f.String("jobs", "", "status jobs: active,recent,all")
	statusLimit := new(int)
	if args[0] == "status" {
		f.IntVar(statusLimit, "limit", 0, "status history page size (bounded by negotiated capacity)")
	}
	statusBefore := f.String("before", "", "status history cursor")
	ledgerAfter := new(int)
	if args[0] != "logs" {
		f.IntVar(ledgerAfter, "after", 0, "ledger sequence cursor")
	}
	ledgerHigh := f.Int("high-water", -1, "ledger snapshot high water (-1 starts a snapshot)")
	ledgerLimit := new(int)
	*ledgerLimit = 100
	if args[0] != "status" {
		f.IntVar(ledgerLimit, "limit", 100, "ledger page size (1..256)")
	}
	logAfter := new(int64)
	if args[0] == "logs" {
		f.Int64Var(logAfter, "after", 0, "resume logs after this sequence cursor")
	}
	follow := f.Bool("follow", false, "follow logs until the job is terminal")
	if args[0] == "status" || args[0] == "logs" {
		f.Usage = func() {
			help := flag.NewFlagSet("myce "+args[0], flag.ContinueOnError)
			help.SetOutput(f.Output())
			option := "full"
			if args[0] == "logs" {
				option = "follow"
			}
			names := []string{"queue", "token", "config", "joining-file", option}
			if args[0] == "logs" {
				names = append(names, "after")
			}
			if args[0] == "status" {
				names = append(names, "history", "json", "sections", "section-detail", "idle-since", "idle-intervals")
			}
			for _, name := range names {
				v := f.Lookup(name)
				help.Var(v.Value, v.Name, v.Usage)
				help.Lookup(name).DefValue = v.DefValue
			}
			fmt.Fprintf(f.Output(), "Usage of myce %s", args[0])
			if args[0] == "logs" {
				fmt.Fprint(f.Output(), " <id>")
			}
			fmt.Fprintln(f.Output(), " [flags]:")
			help.PrintDefaults()
		}
	}
	f = membershipFlags(f)
	parse := f.Parse
	switch args[0] {
	case "status", "logs", "ledger", "submit", "cancel":
		parse = func(args []string) error { return parseJobFlags(f, args) }
	}
	if err := parse(args[1:]); err != nil {
		return err
	}
	if (args[0] == "join" || args[0] == "leave") && f.NArg() != 0 {
		return fmt.Errorf("%s accepts flags only", args[0])
	}
	if args[0] == "leave" && clientConfig == "" && (*token != "" || *joiningFile != "") {
		// Keep explicit foreground authority independent of the installed worker.
		installedClient = false
	}
	var retiredFlag error
	f.Visit(func(option *flag.Flag) {
		if option.Name == "curve-max-concurrency" {
			retiredFlag = errors.New("--curve-max-concurrency is retired: placement learns from accepted job runs automatically")
		}
		if option.Name == "model-approval-root" {
			retiredFlag = &myce.HTTPError{Code: "model_local_source_retired", Message: "stage verified weights under the configured model root (docs/services.md)"}
		}
	})
	if retiredFlag != nil {
		return retiredFlag
	}
	if args[0] == "join" && *serviceConfigPath == "" {
		if err := checkDetectedMachineFlags(f, *gpu == "fake"); err != nil {
			return err
		}
	}
	if *serviceConfigPath != "" && *desktop && *laptop {
		return errors.New("--desktop and --laptop are mutually exclusive")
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
	var authority runAuthority
	var invitation *myce.Invitation
	if installedClient {
		// An omitted endpoint must not mask the installed queue address.
		endpoint := os.Getenv("MYCE_QUEUE")
		f.Visit(func(v *flag.Flag) {
			if v.Name == "queue" {
				endpoint = *url
			}
		})
		var err error
		authority = runAuthority{Config: clientConfig, Joining: *joiningFile}
		client, err = authority.client(endpoint, *token)
		if args[0] == "status" && runtime.GOOS == "darwin" && myce.JoiningLocalNetworkBlocked(authority.Joining) {
			fmt.Fprintln(os.Stderr, myce.JoiningLocalNetworkHint)
		}
		if err != nil {
			return err
		}
		if client.HTTP != nil {
			defer client.HTTP.CloseIdleConnections()
		}
		if args[0] == "leave" && authority.workerName != "" {
			explicitName := false
			f.Visit(func(v *flag.Flag) { explicitName = explicitName || v.Name == "name" })
			if !explicitName {
				*name = authority.workerName
			}
		}
	} else {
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
		if *memory == 0 {
			*memory = 64
		}
		policies, e := myce.ReadProjectPolicies(*projectConfig)
		if e != nil {
			return e
		}
		d, err := myce.StartDev(myce.DevConfig{EnvironmentCacheLimit: *environmentLimit, OutputDeliveryRoot: *outputDeliveryRoot, Devices: *fakeGPUs, FakeUnifiedMemory: *fakeUnifiedMemory, ProductionInfrastructureRetries: productionRetries, FileStore: *fileStore, FileStoreLimit: *fileStoreLimit, FileStoreProductionReserve: *fileStoreProductionReserve, FileRetention: *fileRetention, NASCheckpoints: nasConfigured, ExtensionRoot: *extensionRoot, JobFileRoot: *jobFileRoot, HostPolicies: hosts, HostID: *hostID, ProjectPolicies: policies, EnvironmentConfig: ec, ModelConfig: mc, Address: *address, Database: *db, Checkpoints: *checkpoint, Token: *token, GPU: *gpu, Environments: split(*environments), Models: split(*models), Workers: *workers, CPUReserveCores: *cpuReserve, CPUBudgetCores: *cpuBudget, MemoryGB: *memory, Interval: *heartbeat})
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
		notifySocket := os.Getenv("NOTIFY_SOCKET")
		if err := os.Unsetenv("NOTIFY_SOCKET"); err != nil {
			return err
		}
		startupPhase := queueStartupTrace(myce.RealClock{}, log.Printf)
		// Reject invalid admission limits before opening storage and starting
		// background checkpoint preparation.
		if *uploadSpoolBytes == 0 || *uploadSpoolBytes < -1 {
			return errors.New("upload-spool-bytes must be positive or -1 for automatic capacity")
		}
		debugListener, debugServer, err := queueDebugListener(*debugListen)
		if err != nil {
			return err
		}
		if debugListener != nil {
			defer debugListener.Close()
			defer debugServer.Close()
		}
		if f.NArg() != 0 {
			return errors.New("queue accepts flags only")
		}
		if err := myce.CheckQueueGPUDescriptors(); err != nil {
			return err
		}

		if err := myce.PrepareStateRoots(myce.QueueStateRoots(*db, *uploadSpoolDir, *fileStore, *identityDir, *discovery)...); err != nil {
			return err
		}

		if *healthStorageDelay <= 0 {
			return errors.New("health-storage-delay must be positive")
		}
		if *checkpointExpiryGrace <= 0 {
			return errors.New("checkpoint-expiry-grace must be positive")
		}
		queueOptions := []myce.QueueOption{myce.WithQueueCommitUnderLock(*queueCommitUnderLock), myce.WithCheckpointShards(), myce.WithFileStoreProductionReserve(*fileStoreProductionReserve), myce.WithFileStore(*fileStore, *fileStoreLimit, !nasConfigured), myce.WithOutputDeliveryRoot(*outputDeliveryRoot), myce.WithHealthStorageDelay(*healthStorageDelay), myce.WithCheckpointExpiryGrace(*checkpointExpiryGrace)}
		// The single queue applies these settings once. A shared member
		// applies them to the queue that each of its coordinator turns opens.
		configureQueue := func(ctx context.Context, q *myce.Queue, shared bool) (err error) {
			if err = q.ConfigureHealthNotifier(ctx, *healthNotify); err != nil {
				return err
			}
			if *serviceConfigPath != "" {
				c, e := myce.ReadServiceConfig(*serviceConfigPath)
				if e != nil {
					return e
				}
				if e = q.ConfigureFleetService(c); e != nil {
					return e
				}
			}

			if err = q.ConfigureFileRetention(*fileRetention); err != nil {
				return err
			}
			startupPhase("service_and_retention")
			if *releaseManifest != "" || *releaseKey != "" || *releaseURL != "" || *releaseCA != "" {
				data, e := os.ReadFile(*releaseManifest)
				if e != nil {
					return e
				}
				key, e := myce.ReadReleasePublicKey(*releaseKey)
				if e != nil {
					return e
				}
				var ca []byte
				if *releaseCA != "" {
					ca, e = os.ReadFile(*releaseCA)
					if e != nil {
						return e
					}
				}
				if e = q.ConfigureStartupEnrollmentRelease(data, key, *releaseURL, string(ca), *allowReleaseDowngrade); e != nil {
					return e
				}
			}

			if nasConfigured && *discovery {
				if err = q.ConfigureOnboardingNAS(ctx, probe.OS, probe.Command); err != nil {
					return err
				}
			}
			if !nasConfigured {
				if err = os.MkdirAll(*checkpoint, 0700); err != nil {
					return err
				}
			}
			if *hostConfig != "" {
				if err = q.ConfigureHosts(hosts); err != nil {
					return err
				}
			}
			startupPhase("catalogs_and_host_policy")
			if err = q.ConfigureLogRetention(*logRetention); err != nil {
				return err
			}
			startupPhase("log_retention")
			if !shared {
				// A shared member owns one spool across all of its turns.
				if err = q.ConfigureUploadSpool(*uploadSpoolDir, *uploadSpoolBytes); err != nil {
					return err
				}
			}
			startupPhase("upload_spool")
			if err = q.ConfigureEnvironments(ec); err != nil {
				return err
			}
			startupPhase("environments")
			if err = q.ConfigureModels(mc); err != nil {
				return err
			}
			startupPhase("models")
			if *projectConfig != "" {
				policies, e := myce.ReadProjectPolicies(*projectConfig)
				if e != nil {
					return e
				}
				if e = q.SeedProjects(policies); e != nil {
					return e
				}
			}
			if err = q.SetProductionInfrastructureRetries(*productionRetries); err != nil {
				return err
			}
			q.SetRestartGrace(*restartGrace)
			if err = q.SetProductionGrace(*productionGrace); err != nil {
				return err
			}
			if err = q.SetLossTimeouts(*productionLoss, *deadlineLoss, *experimentLoss); err != nil {
				return err
			}
			startupPhase("policy")
			return nil
		}
		if *sharedAuthority != "" {
			if endpoint, err := neturl.Parse(*url); err != nil || net.ParseIP(endpoint.Hostname()).IsLoopback() || endpoint.Hostname() == "localhost" {
				return errors.New("a shared queue member needs --queue set to its own address on the local network, which the other members use")
			}
			if debugListener != nil {
				go func() { _ = debugServer.Serve(debugListener) }()
			}
			return serveSharedQueueMember(ctx, myce.SharedQueueMemberConfig{
				Postgres: *sharedAuthority, PostgresPasswordFile: *sharedPasswordFile,
				Database: *db, Checkpoints: *checkpoint, FileStore: *fileStore, Token: *token, Clock: myce.RealClock{},
				Endpoint: *url, FileStoreBytes: *fileStoreLimit, UploadSpoolDir: *uploadSpoolDir, UploadSpoolBytes: *uploadSpoolBytes,
				Options:   append([]myce.QueueOption{myce.WithStartupTrace(queueStartupTrace(myce.RealClock{}, log.Printf))}, queueOptions...),
				Configure: func(ctx context.Context, q *myce.Queue) error { return configureQueue(ctx, q, true) },
				// Members never seed an empty authority: cutover imports first.
				AwaitImport: true,
			}, sharedMemberListeners{address: *address, discovery: *discovery, discoveryListen: *discoveryListen, identityDir: *identityDir, serviceConfig: *serviceConfigPath, db: *db, notifySocket: notifySocket})
		}
		q, err := myce.Open(*db, *checkpoint, myce.RealClock{}, append([]myce.QueueOption{myce.WithStartupTrace(queueStartupTrace(myce.RealClock{}, log.Printf))}, queueOptions...)...)
		if err != nil {
			return err
		}
		defer q.Close()
		startupPhase("load_state")
		if err = configureQueue(ctx, q, false); err != nil {
			return err
		}
		listener, err := listenWithRetry(ctx, *address, net.Listen, myce.RealClock{}, waitForBind, log.Printf)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}

		if err = q.Tick(); err != nil {
			listener.Close()
			return err
		}
		startupPhase("initial_maintenance")
		defer listener.Close()
		var queueServers []*http.Server
		if *discovery {
			dir := *identityDir
			if dir == "" {
				dir = *db + ".joining"
			}
			identity, e := myce.LoadJoiningIdentity(dir)
			if e != nil {
				return e
			}
			tlsListener, e := myce.ListenJoining(listener.Addr(), *discoveryListen, *serviceConfigPath, dir, func(bind string) (net.Listener, error) {
				return listenWithRetry(ctx, bind, net.Listen, myce.RealClock{}, waitForBind, log.Printf)
			}, log.Printf)
			if e != nil {
				if errors.Is(e, context.Canceled) {
					return nil
				}
				return e
			}
			defer tlsListener.Close()
			joiningServer, _, e := myce.ServeJoining(tlsListener, myce.API{Queue: q, Token: *token}.HandlerWithJoiningIdentity(identity.Fingerprint()), identity)
			if e != nil {
				return e
			}
			defer joiningServer.Close()
			queueServers = append(queueServers, joiningServer)
			defer q.BeginShutdown()
			withdraw, e := myce.AdvertiseJoining(tlsListener.Addr(), identity.Fingerprint())
			if e != nil {
				fmt.Fprintln(os.Stderr, "Discovery unavailable; use a saved HTTPS joining address")
			} else {
				defer withdraw()
			}
			fmt.Printf("Mycelium joining: https://%s\n", tlsListener.Addr())
		}
		server := &http.Server{Handler: myce.API{Queue: q, Token: *token}.Handler(), ReadHeaderTimeout: 5 * time.Second, ConnContext: myce.QueueConnectionContext}
		queueServers = append(queueServers, server)
		errs := make(chan error, 3)
		if debugListener != nil {
			go func() { errs <- debugServer.Serve(debugListener) }()
			fmt.Printf("Mycelium queue debug: http://%s\n", debugListener.Addr())
		}
		go func() { errs <- server.Serve(listener) }()
		go func() { errs <- q.Run(ctx) }()
		fmt.Printf("Mycelium queue: http://%s\n", listener.Addr())
		startupPhase("listener_ready")
		if err = notifyQueueReady(notifySocket); err == nil {
			select {
			case <-ctx.Done():
			case err = <-errs:
			}
		}
		q.BeginShutdown()
		stop()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return errors.Join(err, q.ShutdownServers(shutdown, queueServers...))
	case "join":
		if *cpuReserve < 0 || *cpuBudget < 0 {
			return errors.New("CPU reserve and allowance must be nonnegative")
		}
		if *maxJobs < 0 {
			return errors.New("max-jobs must be nonnegative")
		}
		options := joinGPUOptions{*gpu, *device, *memoryMode, *memory, *reserve}
		explicit := map[string]bool{}
		f.Visit(func(v *flag.Flag) { explicit[v.Name] = true })
		options, err = detectJoinGPU(ctx, probe, options, explicit)
		if err != nil {
			return err
		}
		*gpu, *device, *memoryMode, *memory, *reserve = options.platform, options.device, options.mode, options.memory, options.reserve
		binding := strings.TrimSpace(strings.Split(*device, ",")[0])
		source, err := myce.NewDeviceMemorySource(*gpu, binding, *memory, *reserve, *memoryMode)
		if err != nil {
			return err
		}
		// Keep the host ledger unified even when auto was explicitly selected.
		// Inventory reports probe failures; they must not prevent CPU startup.
		unified, _ := probe.DetectUnifiedMemory(ctx, *gpu, binding, *memoryMode)
		if _, err := myce.MemoryCeilingConfig(*hostBudget, *memorySlack, *memorySwap); err != nil {
			return err
		}
		if *heartbeat <= 0 {
			return errors.New("heartbeat must be positive")
		}
		if *copyParallel < 1 {
			return errors.New("model-copy-parallel must be positive")
		}
		ramReserve := *hostReserve
		if unified {
			ramReserve = max(ramReserve, *reserve)
		}
		var joiningNetwork *myce.JoiningNetworkStatus
		if invitation != nil {
			path := *joiningFile
			explicit := ""
			f.Visit(func(v *flag.Flag) {
				if v.Name == "queue" {
					explicit = *url
				}
			})
			resolve := func(ctx context.Context) (myce.Client, error) {
				resolveCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
				defer cancel()
				client, err := myce.ResolveJoiningWorker(resolveCtx, *invitation, path, explicit, joiningDiscovery)
				joiningNetwork.Observe(err)
				return client, err
			}
			if runtime.GOOS == "darwin" {
				if *custodian == "" {
					joiningNetwork = myce.NewJoiningNetworkStatus(path)
					defer joiningNetwork.Observe(nil)
				}
				client, err = resolveWorkerJoining(ctx, resolve, waitPause)
			} else {
				client, err = resolve(ctx)
			}
			if err != nil {
				return err
			}
		}
		var deviceConfig []myce.DeviceInstall
		if *deviceSettings != "" {
			if err := json.Unmarshal([]byte(*deviceSettings), &deviceConfig); err != nil {
				return err
			}
		}
		if *serviceConfigPath == "" {
			kindCtx, cancel := myce.SetupTimeout(ctx)
			*laptop = probe.IsLaptop(kindCtx)
			cancel()
			*dailyUse, *desktop = *laptop, !*laptop
		}
		w := myce.Worker{JoiningNetwork: joiningNetwork, NativeReadRoots: []string(nativeReadRoots), NativeExecuteRoots: []string(nativeExecuteRoots), AcceleratorStopGrace: *productionGrace, Enrollment: *enrollment, DeviceSettings: deviceConfig, FileCacheRoot: *fileCache, FileCacheLimit: *fileCacheLimit, DailyUse: *dailyUse, Laptop: *laptop, Desktop: *desktop, ExtensionRoot: *extensionRoot, JobFileRoot: *jobFileRoot, RequireMemoryCeilings: *requireCeilings, MemorySwapMaxBytes: *memorySwap, GPUTelemetryHelper: *gpuTelemetryHelper, LogRetention: *logRetention, Unit: workerUnit, SuperviseProcess: true, HostMemoryReserveGB: ramReserve, DeviceBinding: binding, EnvironmentSourceRoot: *environmentSourceRoot, EnvironmentRoot: *environmentRoot, EnvironmentLimit: *environmentLimit, SecretRoot: *secretRoot, CopyParallel: *copyParallel, CacheRoot: *cacheRoot, ModelRoot: *modelRoot, CacheLimit: *cacheLimit, MemorySource: source, FixedAcceleratorMemory: *memoryMode == "fixed", MemoryMeasured: myce.AcceleratorMemoryMeasured(*gpu, *memoryMode), CheckpointRoot: *workerCheckpoint, Interval: *heartbeat, ModelConfig: mc, ModelListen: *modelListen, ModelAdvertise: *modelAdvertise, StateDir: *stateDir, Client: client, Machine: myce.Machine{CPUReserveCores: *cpuReserve, CPUBudgetCores: *cpuBudget, MaxJobs: *maxJobs, HostMemoryBudgetGB: *hostBudget, HostMemoryBudgetMeasured: *hostBudgetMeasured, MemoryCeilingSlackGB: *memorySlack, HostID: *hostID, UnifiedMemory: unified, HostMemoryMeasured: true, ID: *name, GPU: *gpu, Device: *device, FreeMemoryGB: *memory, ReservedMemoryGB: *reserve, Environments: split(*environments), Models: split(*models)}}
		nasFree := w.JobFileRoot == "" && w.CheckpointRoot == ""
		if *serviceConfigPath != "" {
			c, e := myce.ReadServiceConfig(*serviceConfigPath)
			if e != nil {
				return e
			}
			if c.Role != "worker" || c.Name != w.Machine.ID {
				return errors.New("installed worker identity mismatch")
			}
			w.ServiceConfig = &c
			nasFree = c.NAS == "" && w.CheckpointRoot == ""
		}
		if nasFree {
			w.ReportNASFree()
		}
		fmt.Printf("Joining as %s\n", w)
		w.Custodian = *custodian
		if w.ServiceConfig == nil && w.Custodian == "" {
			// Ctrl-C requests planned leave. SIGTERM or a leave that loses queue
			// contact stops locally and keeps unpublished custody for restart.
			leave, stopLeave := signal.NotifyContext(context.Background(), os.Interrupt)
			defer stopLeave()
			restart, stopRestart := signal.NotifyContext(context.Background(), syscall.SIGTERM)
			defer stopRestart()
			if ctx.Err() != nil {
				return nil // Signaled before these contexts could see it; nothing has joined.
			}
			w.Restart = restart
			return w.Run(leave)
		}
		return w.Run(ctx)
	case "submit":
		if f.NArg() != 1 {
			return errors.New("usage: myce submit job.yaml")
		}
		s, err := readJobSpec(f.Arg(0))
		if err != nil {
			return err
		}
		if *filesFrom != "" {
			if err := uploadJobInputs(ctx, client, &s, *filesFrom); err != nil {
				return err
			}
		}
		for _, advice := range myce.PlacementAdvisories(s, s.RequirementReasons) {
			fmt.Fprintln(os.Stderr, "placement advisory: "+advice)
		}
		j, err := client.Submit(ctx, s)
		if err != nil {
			return err
		}
		fmt.Fprintln(os.Stderr, myce.DeadlineGuidanceText(j))
		for _, warning := range myce.CheckpointInputAdvisories(j) {
			fmt.Fprintln(os.Stderr, "checkpoint input advisory: "+warning)
		}
		fmt.Println(j.ID)
		return nil
	case "usage":
		duration, e := usageDuration(*since)
		if e != nil {
			return e
		}
		if *by != "project" && *by != "machine" {
			return errors.New("by must be project or machine")
		}
		var report myce.UsageReport
		if e = client.Call(ctx, "GET", "/api/usage?since="+duration.String(), nil, &report); e != nil {
			return e
		}
		return printUsage(os.Stdout, report, *by)
	case "efficiency":
		if f.NArg() != 0 {
			return errors.New("usage: myce efficiency [--project P] [--json]")
		}
		var report *myce.EfficiencyReport
		if err := client.Call(ctx, "GET", "/api/efficiency", nil, &report); err != nil {
			return err
		}
		if *statusJSON {
			return json.NewEncoder(os.Stdout).Encode(report)
		}
		if report == nil {
			fmt.Println("efficiency: unknown (awaiting maintenance observation)")
			return nil
		}
		lines := report.Lines()
		if projectFlag != "" {
			lines = report.ProjectLines(projectFlag)
		}
		for _, line := range lines {
			fmt.Println(line)
		}
		return nil
	case "status":
		if f.NArg() > 1 {
			return errors.New("usage: myce status [job]")
		}
		if *statusSectionDetail && (*statusSections == "" || f.NArg() != 0 || *statusHistory) {
			return errors.New("--section-detail requires --sections without a job ID or --history")
		}
		var s myce.Snapshot
		if f.NArg() == 1 {
			get := client.GetJob
			if !*statusHistory {
				get = client.GetJobForStatus
			}
			j, err := get(ctx, f.Arg(0))
			if err != nil {
				return err
			}
			s = myce.Snapshot{Now: time.Now(), Jobs: []*myce.Job{j}}
			if *statusJSON {
				return json.NewEncoder(os.Stdout).Encode(j)
			}
			// One reason and its next action; --history adds evidence and variants.
			printStatusDetail(myce.Snapshot{Jobs: []*myce.Job{j}, Now: s.Now}, *full, *statusHistory)
			if advice := myce.DeadlineGuidanceText(j); advice != "" {
				fmt.Fprintln(os.Stdout, advice)
			}
			printCancellationScope(os.Stdout, j)
			if l := j.EnvironmentLock; l != nil {
				fmt.Print("  environment lock")
				if l.Backend != "" {
					fmt.Print(" (", l.Backend, ")")
				}
				for _, name := range slices.Sorted(maps.Keys(l.SHA256)) {
					fmt.Print(" ", name, "=sha256:", l.SHA256[name])
				}
				fmt.Println()
			}
			if j.StagingTimings != nil {
				fmt.Println("  " + j.StagingTimings.String())
			}
			if *statusHistory && j.LaunchTimings != nil {
				fmt.Println("  " + j.LaunchTimings.String())
			}
			for _, a := range j.AttemptHistory {
				fmt.Printf("  attempt %d hypha=%s session=%s ended=%s state=%s interrupted=%t oom=%t availability=%t operator=%t: %s", a.Attempt, a.Machine, a.Session, a.EndedAt.UTC().Format(time.RFC3339), a.State, a.Interrupted, a.OutOfMemory, a.PoliteStop, a.OperatorStop, a.Reason)
				if a.PriorityStop != nil {
					fmt.Print("; priority_preemption")
				}
				if a.ExecutionCause != nil {
					fmt.Print("; ", a.ExecutionCause.String())
				}
				for _, facts := range j.MemoryAttempts {
					if facts.Attempt != a.Attempt || facts.Machine != a.Machine || facts.Session != a.Session || !a.OutOfMemory && (a.ExecutionCause == nil || a.ExecutionCause.Class != "resource_limit") {
						continue
					}
					if facts.MemoryEnvelope != nil && (a.ExecutionCause == nil || a.ExecutionCause.RSSLimit == nil) {
						label := "memory limit"
						if facts.MemoryEnvelope.Enforcement == "adaptive native CPU memory guard" {
							label = "memory envelope"
						}
						fmt.Printf("; %s=%g GiB", label, facts.MemoryEnvelope.HostGB)
					}
					if p := facts.MemoryPeak; p != nil {
						if p.CgroupGB != nil {
							fmt.Printf("; cgroup peak=%g GiB", *p.CgroupGB)
						}
						if p.NonreclaimableGB != nil {
							fmt.Printf("; non-reclaimable=%g GiB", *p.NonreclaimableGB)
						}
						if e := p.Events; e != nil {
							fmt.Printf("; kernel events high=%d max=%d oom=%d oom_kill=%d oom_group_kill=%d", e.High, e.Max, e.OOM, e.OOMKill, e.OOMGroupKill)
						}
					}
				}
				if a.CleanupCause != nil {
					fmt.Print("; cleanup: ", a.CleanupCause.String())
				}
				fmt.Println()
				if a.StagingTimings != nil {
					fmt.Println("    " + a.StagingTimings.String())
				}
				if a.LaunchTimings != nil {
					fmt.Println("    " + a.LaunchTimings.String())
				}
			}
			return nil
		}
		var err error
		query := neturl.Values{}
		compactEvidence := *statusJSON && *statusSections != "" && !*statusHistory && !*statusSectionDetail
		if compactEvidence {
			query.Set("compact_evidence", "true")
		}
		if *statusHistory {
			query.Set("detail", "full")
		}
		if *statusSections != "" {
			query.Set("sections", *statusSections)
		}
		if *idleSince != "" {
			query.Set("idle_since", *idleSince)
		}
		if *idleIntervals {
			query.Set("idle_intervals", "true")
		}
		if *statusJobs != "" {
			query.Set("jobs", *statusJobs)
		}
		f.Visit(func(option *flag.Flag) {
			if option.Name == "limit" {
				query.Set("limit", strconv.Itoa(*statusLimit))
			}
		})
		if *statusBefore != "" {
			query.Set("before", *statusBefore)
		}
		path := "/api/status"
		if len(query) > 0 {
			path += "?" + query.Encode()
		}
		if *statusJSON && (*statusHistory || myce.IsScopedQueueCredential(client.Token)) {
			return client.Call(ctx, "GET", path, nil, os.Stdout)
		}
		var raw json.RawMessage
		if err = client.Call(ctx, "GET", path, nil, &raw); err != nil {
			return err
		}
		// Current queues serve the default as CompactStatus; the previous
		// release served the summary snapshot, projected here instead.
		var shape struct {
			Hyphas json.RawMessage `json:"hyphas"`
		}
		if len(query) == 0 && json.Unmarshal(raw, &shape) == nil && shape.Hyphas != nil {
			var view myce.CompactStatus
			if err = json.Unmarshal(raw, &view); err != nil {
				return err
			}
			if *statusJSON {
				view.Local = localStatus(authority, client)
				return json.NewEncoder(os.Stdout).Encode(view)
			}
			for _, line := range view.Lines(*full) {
				fmt.Println(line)
			}
			return nil
		}
		if err = json.Unmarshal(raw, &s); err != nil {
			return err
		}
		if *statusJSON {
			if s.Summary != nil {
				// The default is the compact fleet projection.
				view := myce.NewCompactStatus(s)
				view.Local = localStatus(authority, client)
				return json.NewEncoder(os.Stdout).Encode(view)
			}
			if compactEvidence {
				// Older queues ignore compact_evidence. Keep stdout bounded
				// while the client and queue are on different releases.
				myce.SummarizeStatusEvidence(&s)
			}
			return json.NewEncoder(os.Stdout).Encode(s)
		}
		if s.Idle != nil && *statusSections == "idle" {
			for _, line := range s.Idle.Lines() {
				fmt.Println(line)
			}
			return nil
		}
		printStatus(s, *full)
		return nil
	case "cancel":
		const usage = "usage: myce cancel (<id> | --project PROJECT --key KEY) [--wait [--timeout DURATION]]"
		explicitTimeout := false
		f.Visit(func(option *flag.Flag) {
			explicitTimeout = explicitTimeout || option.Name == "timeout"
		})
		if explicitTimeout && (!cancelWait || cancelTimeout <= 0) {
			return &exitError{2, errors.New("--timeout requires --wait and a positive duration")}
		}
		var send func(context.Context) (myce.Cancellation, error)
		if projectFlag != "" || cancelKey != "" {
			if projectFlag == "" || cancelKey == "" || f.NArg() != 0 {
				return &exitError{2, errors.New(usage)}
			}
			send = func(ctx context.Context) (myce.Cancellation, error) {
				return client.CancelSubmission(ctx, projectFlag, cancelKey)
			}
		} else {
			if f.NArg() != 1 {
				return &exitError{2, errors.New(usage)}
			}
			send = func(ctx context.Context) (myce.Cancellation, error) { return client.Cancel(ctx, f.Arg(0)) }
		}
		if cancelTimeout > 0 {
			waitCtx, stop := context.WithTimeout(ctx, cancelTimeout)
			defer stop()
			ctx = waitCtx
		}
		ack, err := cancelAndConfirm(ctx, client, send, cancelWait, waitPause)
		return printCancelAck(os.Stdout, ack, err)
	case "leave":
		s, err := status(ctx, client)
		if err != nil {
			return err
		}
		nonresumable := false
		for _, j := range s.Jobs {
			if j.Machine == *name && j.State == "running" && !j.Spec.Resumable {
				nonresumable = true
			}
		}
		if !*now && nonresumable { // Mark leaving before asking, so no new work is assigned.
			if err := client.Call(ctx, "POST", "/api/workers/"+*name+"/leave", map[string]bool{"now": false}, nil); err != nil {
				return err
			}
			fmt.Print("A non-resumable job is running. Wait for it to finish, or stop and restart it? [wait/stop]: ")
			answer, err := bufio.NewReader(os.Stdin).ReadString('\n')
			if err != nil {
				return fmt.Errorf("machine is leaving and waiting for its job; use --now to stop it: %w", err)
			}
			answer = strings.TrimSpace(answer)
			switch answer {
			case "stop":
				*now = true
			case "wait", "":
			default:
				return errors.New("expected wait or stop; machine remains leaving and waiting")
			}
		}
		return client.Call(ctx, "POST", "/api/workers/"+*name+"/leave", map[string]bool{"now": *now}, nil)
	case "ledger":
		if f.NArg() != 1 {
			return errors.New("usage: myce ledger ID [--after N] [--high-water N] [--limit N]")
		}
		page, err := client.JobLedger(ctx, f.Arg(0), *ledgerAfter, *ledgerHigh, *ledgerLimit)
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(page)
	case "logs":
		if f.NArg() != 1 {
			return errors.New("usage: myce logs <id> [--follow] [--after SEQ]")
		}
		return logsAfter(ctx, client, f.Arg(0), *follow, *logAfter, os.Stdout)
	default:
		return fmt.Errorf("unknown command %q", args[0])
	}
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

// localStatus tells a local reader, such as the macOS menu-bar app, which queue
// serves the status page at its root and which host this machine's installed
// worker reports as. The CLI fills it; the queue never does. No credential.
func localStatus(authority runAuthority, client myce.Client) *myce.CompactLocal {
	local := &myce.CompactLocal{}
	if !strings.Contains(client.URL, ",") {
		local.Queue = strings.TrimRight(client.URL, "/")
	}
	if authority.Config != "" {
		if c, err := myce.ReadServiceConfig(authority.Config); err == nil && c.Role == "worker" {
			local.Host = c.HostID
		}
	}
	return local
}

func status(ctx context.Context, c myce.Client) (myce.Snapshot, error) {
	var s myce.Snapshot
	err := c.Call(ctx, "GET", "/api/status?view=snapshot", nil, &s)
	return s, err
}
func printStatus(s myce.Snapshot, full bool) {
	printStatusDetail(s, full, true)
}

// detail adds each job's hold evidence, isolation note and variant rows.
func printStatusDetail(s myce.Snapshot, full, detail bool) {
	if s.Summary != nil {
		printCompactStatus(os.Stdout, s, full)
		return
	}
	if page := s.JobsPage; page != nil && page.NextBefore != "" {
		if page.Total == 0 {
			fmt.Printf("more jobs available. Pass --before %s with the same history options\n", page.NextBefore)
		} else {
			fmt.Printf("jobs: %d of %d retained jobs shown; use status JOB_ID for a known job or status --history for all history\n", page.Returned, page.Total)
		}
	}
	if s.HealthAlertDelivery != nil {
		fmt.Println(s.HealthAlertDelivery.Summary())
	}
	for _, alert := range s.HealthAlerts {
		fmt.Printf("alert %s: %s host=%s job=%s reason=%s count=%d since=%s\n", alert.Kind, alert.State, alert.Host, alert.JobID, alert.Reason, alert.Count, alert.At.UTC().Format(time.RFC3339))
	}
	for _, line := range s.Efficiency.Lines() {
		fmt.Println(line)
	}
	if s.QueueRelease.Version != "" {
		fmt.Printf("queue release: %s (%s)\n", s.QueueRelease.Version, s.QueueRelease.Commit)
	}
	if u := s.FleetUpgrade; u != nil {
		fmt.Printf("fleet upgrade %s: release=%s urgency=%s state=%s\n", u.Operation, u.Release, u.Urgency, u.State)
		for _, h := range u.Hosts {
			fmt.Printf("  host %s: phase=%s wait=%s failure=%s outcome=%s deferred_reason=%s verified_progress=%s\n", h.Host, h.Phase, h.Wait, h.Failure, h.Outcome, h.DeferredReason, h.ProgressAt.UTC().Format(time.RFC3339))
			if h.AuthorizationCause != "" {
				fmt.Printf("    authorization_cause=%q\n", h.AuthorizationCause)
			}
			if h.TakeoverWait != "" {
				fmt.Printf("    takeover_wait=%s\n", h.TakeoverWait)
			}
		}
	}

	if fs := s.FileStore; fs != nil {
		if fs.Error != "" {
			fmt.Printf("%s: %s\n", fs.Store, fs.Error)
		} else {
			fmt.Printf("%s: used=%d bytes free=%d bytes reclaimable=%d bytes\n", fs.Store, fs.UsedBytes, fs.FreeBytes, fs.ReclaimableBytes)
			if fs.PendingCollectionBytes != 0 {
				fmt.Printf("  pending collection=%d bytes (includes publication grace)\n", fs.PendingCollectionBytes)
			}
			fmt.Printf("  production reserve=%d bytes; unidentified writes may use reserve=%t; unidentified reserve admitted=%d bytes (since queue start)\n", fs.ProductionReserveBytes, fs.UnidentifiedWritesMayUseReserve, fs.UnidentifiedReserveAdmittedBytes)
		}
	}
	for _, host := range slices.Sorted(maps.Keys(s.HostStates)) {
		fmt.Printf("host %s: %s\n", host, s.HostStates[host])
	}
	for _, r := range s.Reservations {
		fmt.Printf("reservation %s %s: %s; state=%s job=%s revision=%d expires=%s %s cleanup_pending=%t\n", r.ID, r.Selector, r.Text, r.State, r.Job, r.Revision, r.ExpiresAt.UTC().Format(time.RFC3339), r.ReleaseReason, r.CleanupPending)
	}
	for _, p := range s.ComponentExclusions {
		if p.Active {
			fmt.Printf("exclusion %s: set by %s since %s; reason=%q\n", p.Selector, p.SetBy, p.UpdatedAt.UTC().Format(time.RFC3339Nano), p.Reason)
		}
	}
	for _, d := range s.DeviceMaintenance {
		if d.Disabled {
			fmt.Printf("host %s device %s (%s): disabled by operator since %s; reason=%q\n", d.Host, d.Identity, d.Platform, d.UpdatedAt.UTC().Format(time.RFC3339Nano), d.Reason)
		}
	}
	for _, hold := range s.Holds {
		fmt.Println(hold.Line())
	}
	if s.Warning != "" {
		fmt.Println(s.Warning)
	}
	for _, evidence := range s.StorageObservations {
		fmt.Printf("storage: %s\n", evidence.Summary())
	}
	for _, curve := range s.WorkCurves {
		fmt.Printf("curve: %s\n", curve.SummaryAt(s.Now))
	}
	for _, m := range s.Machines {
		if m.Release != nil {
			fmt.Printf("worker %s release: %s (%s)\n", m.ID, m.Release.Version, m.Release.Commit)
		} else {
			fmt.Printf("worker %s release: unknown\n", m.ID)
		}
		if m.FleetProofIssue != "" {
			fmt.Printf("worker %s fleet runtime proof unavailable: %s\n", m.ID, m.FleetProofIssue)
		}
		if p := m.Fleet; p != nil && (p.SlotMismatch || p.SlotError != "") {
			slot := "unavailable"
			if p.InstalledSlot != nil {
				slot = p.InstalledSlot.SHA256
			}
			fmt.Printf("worker %s installed slot differs: running=%s/sha256:%s slot=sha256:%s error=%s\n", m.ID, p.Version, p.SHA256, slot, p.SlotError)
		}
		state := myce.HyphaAvailability(m)
		state += "; " + myce.NativeIsolationStatus(*m)
		if m.LastResort {
			state += "; last-resort placement"
		}
		if m.MaxJobs > 0 {
			state += fmt.Sprintf("; maximum simultaneous jobs %d", m.MaxJobs)
		}
		if m.HostMemoryError != "" {
			state += "; host RAM unavailable: " + m.HostMemoryError
		}
		if m.MemoryContainment != nil {
			state += "; " + m.MemoryContainment.String()
		}
		if m.MemoryEnforcement != "" {
			state += "; " + m.MemoryEnforcement
		}
		if m.SharedHost != nil {
			state += fmt.Sprintf("; shared interactive host (reserve %g GiB; native nice>=10; %s)", m.SharedHost.InteractiveReserveGB, m.SharedCPUEnforcement)
		}
		if m.SharedHostReason != "" {
			state += "; " + m.SharedHostReason
		}
		if m.HostMemoryBudgetGB > 0 && m.EffectiveHostMemoryBudgetGB == 0 {
			state += fmt.Sprintf("; host ceiling budget (last reported) %.3g GiB", m.HostMemoryBudgetGB)
		}
		if h := m.ExternalMemory; h != nil {
			if day, week := h.Day.Summary(), h.Week.Summary(); day == week {
				state += "; non-Mycelium RAM 24h=7d p50/p95/max " + day
			} else {
				state += fmt.Sprintf("; non-Mycelium RAM 24h p50/p95/max %s; 7d %s", day, week)
			}
		}
		if over := m.HostMemoryBudgetStatus(); over != "" {
			state += "; " + over
		}
		if m.CapabilityProfile != nil {
			state += fmt.Sprintf("; CPU %d/%d cores unreserved (owner reserve %d; utilization unknown)", m.FreeCPUCores, m.EffectiveCPUCores, m.CPUReserveCores)
		}
		if m.ControlPlaneCPUCores > 0 {
			state += fmt.Sprintf("; control plane uses %.2f CPU cores", m.ControlPlaneCPUCores)
		}
		if m.CPUCapacityReason != "" {
			state += "; " + m.CPUCapacityReason
		}
		if t := m.HostMemory; t != nil {
			state += fmt.Sprintf("; host %s RAM capacity %.1f, charged %.1f, room %.1f GiB", m.HostID, t.CapacityGB, t.ChargedGB, t.RoomGB)
		} else if m.HostMemoryMeasured {
			// A previous-release queue has no host_memory (MY-42); remove with free_host_memory_gb.
			state += fmt.Sprintf("; host %s RAM %.1f GiB available for admission", m.HostID, m.FreeHostMemoryGB)
		}
		if m.InventoryReason != "" {
			state += "; device inventory: " + m.InventoryReason
		}
		if m.MemoryError != "" {
			state += "; memory unavailable: " + m.MemoryError
		}
		profileLabel := "capability profile"
		if m.CapabilityProfile != nil {
			profileLabel = fmt.Sprintf("capability profile v%d", m.CapabilityProfile.Version)
		}
		for _, line := range myce.CapabilityProfileLines(m) {
			fmt.Printf("hypha %s %s: %s\n", m.ID, profileLabel, line)
		}
		for _, r := range m.ExtensionReports {
			fmt.Printf("extension %s: %s\n", m.ID, myce.ExtensionStatus(r))
		}
		fmt.Printf("hypha %s: %s, %.1f GiB free, %s\n", m.ID, m.GPU, m.FreeMemoryGB, state)
		for _, d := range m.Devices {
			fmt.Printf("  device %s: %s, %.1f/%.1f GiB free, %d batch attempts, %d engines, %d outstanding releases %s\n", d.ID, d.Platform, d.FreeMemoryGB, d.BudgetGB, len(d.Attempts), len(d.Models), len(d.Releases), d.Reason)
			for _, r := range d.ExtensionReports {
				fmt.Printf("  extension %s/%s: %s\n", m.ID, d.ID, myce.ExtensionStatus(r))
			}
		}
		if m.Replacement != nil {
			fmt.Printf("  historical: replaced by %s device %s\n", m.Replacement.Machine, m.Replacement.Device)
		}
		if len(m.Environments) > 0 {
			fmt.Printf("environments %s: ready=%s\n", m.ID, strings.Join(m.Environments, ", "))
		}
		for _, name := range sortedKeys(m.EnvironmentBuildSeconds) {
			fmt.Printf("environment %s/%s: build_seconds=%.3f\n", m.ID, name, m.EnvironmentBuildSeconds[name])
		}
		for _, r := range m.EnvironmentReports {
			label := "environment"
			if r.Kind == "extension-setup" {
				label = "extension preparation"
			}
			fmt.Printf("%s %s/%s: %s %s", label, m.ID, r.Key, r.State, r.Error)
			if r.Target != nil {
				fmt.Printf(" target=%s/%s/%s", r.Target.OS, r.Target.Arch, r.Target.Platform)
			}
			if r.LogReference != "" {
				fmt.Printf(" logs=%s", r.LogReference)
			}
			fmt.Println()
		}
		for _, r := range m.CopyReports {
			fmt.Printf("copy %s/%s: %s %d/%d bytes %s\n", m.ID, r.Model, r.State, r.Bytes, r.Total, r.Error)
		}
		if m.CopyBytesPerSecond > 0 {
			fmt.Printf("copy speed %s: bytes_per_second=%.0f\n", m.ID, m.CopyBytesPerSecond)
		}
		for _, name := range sortedKeys(m.ModelCopySeconds) {
			if m.ModelCopySeconds[name] > 0 {
				fmt.Printf("copy estimate %s/%s: seconds=%.3f\n", m.ID, name, m.ModelCopySeconds[name])
			}
		}
		if m.FileTransferError != "" {
			fmt.Printf("files %s: %s\n", m.ID, m.FileTransferError)
		}
		for _, p := range m.ResultPublications {
			fmt.Println(p.String())
		}
		if m.FaultMonitorError != "" {
			fmt.Printf("fault monitor %s: %s; device quarantine is off\n", m.ID, m.FaultMonitorError)
		}
		fmt.Printf("cache %s: %v, %d bytes free %s\n", m.ID, m.CachedModels, m.CacheFreeBytes, m.CacheError)
	}
	for _, m := range s.LoadedModels {
		if m.CrashCount > 0 {
			fmt.Printf("engine recovery %s on %s: attempt=%s crashes=%d retry_at=%v\n", m.Model, m.Machine, m.Attempt, m.CrashCount, m.RetryAt)
		}
		fmt.Printf("model %s on %s: %s, idle %.1fs, calls in flight %d %s\n", m.Model, m.Machine, m.State, m.IdleSeconds, m.InFlight, m.Error)
	}
	reason := myce.JobReason
	if detail {
		reason = myce.JobReasonDetail
	}
	for _, j := range s.Jobs {
		id := myce.ShortID(j.ID)
		if full {
			id = j.ID
		}
		for _, r := range j.RecoveredResults {
			fmt.Printf("recovered result %s job=%s attempt=%d by=%s requester=%q at=%s expires=%s files=%d; original state=%s\n", r.ResultID, id, r.Attempt, r.RecoveredBy, r.RequestedBy, r.RecoveredAt.UTC().Format(time.RFC3339), r.ExpiresAt.UTC().Format(time.RFC3339), len(r.Files), j.State)
		}
		if d := j.Delivery; d != nil {
			fmt.Printf("delivery %s attempt=%d: %s bytes=%d age=%.1fs attempts=%d %s\n", id, d.Attempt, d.State, d.Bytes, max(0, s.Now.Sub(d.PendingAt).Seconds()), d.Attempts, d.Cause)
		}
		if j.StartedAt != nil && j.Spec.Priority == "production" {
			fmt.Printf("production start latency %s: %.3fs\n", id, j.StartLatencySeconds)
		}
		policy := j.Spec.Logs
		if policy == "" {
			policy = "keep"
		}
		fmt.Printf("tier=%s selector=%s policy_revision=%d ", j.PriorityPolicy.Tier, j.PriorityPolicy.Selector, j.PriorityPolicy.Revision)
		fmt.Printf("%s %s [%s/%s] %s hypha=%s logs=%s %s %s; %s", id, j.Spec.Name, j.Spec.Project, j.Spec.Class, myce.JobState(j), j.Machine, policy, reason(j), myce.JobAge(j, s.Now), myce.JobWork(j)+"; "+myce.JobTiming(j))
		if j.Spec.SubmissionKey != "" {
			fmt.Printf("; submission_key=%q", j.Spec.SubmissionKey)
		}
		fmt.Println()
		fmt.Printf("  authoring origin: %s\n", j.Spec.Origin())
		if !detail {
			continue
		}
		for _, variant := range j.VariantEligibility {
			fmt.Printf("  variant: %s\n", variant.Summary())
		}
		for _, advice := range j.VariantAdvice {
			fmt.Printf("  advice: %s\n", advice)
		}
		for _, reason := range j.RequirementReasons {
			fmt.Printf("  requirement: %s\n", reason.Summary())
		}
	}
	if len(s.Jobs) == 0 {
		fmt.Println("No jobs yet.")
	}
}
func logsAfter(ctx context.Context, c myce.Client, id string, follow bool, after int64, out io.Writer) (err error) {
	if after < 0 {
		return errors.New("logs --after must be nonnegative")
	}
	defer func() {
		if err != nil {
			err = fmt.Errorf("%w; resume with: myce logs %s --after %d", err, id, after)
		}
	}()
	resolved, err := c.GetJob(ctx, id)
	if err != nil {
		return err
	}
	id = resolved.ID
	if resolved.Spec.Logs == "none" {
		fmt.Fprintln(out, "logs are disabled for this job (logs: none)")
		return nil
	}
	for {
		if err := drainJobLogsOutput(ctx, c, id, &after, out, true); err != nil {
			return err
		}
		if !follow {
			return nil
		}
		j, err := c.GetJobForWait(ctx, id)
		if err != nil {
			return err
		}
		if j.State == "succeeded" || j.State == "failed" || j.State == "cancelled" {
			// Drain once more after observing completion, including the last
			// worker log page published before its terminal result.
			return drainJobLogsOutput(ctx, c, id, &after, out, true)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
}

func sortedKeys(m map[string]float64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
