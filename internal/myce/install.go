package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"

	"mycelium/internal/installation"
	"mycelium/internal/probeguard"
)

var ErrNoGPU = errors.New("no supported GPU visible")

type Detection struct {
	OS         string  `json:"os"`
	Arch       string  `json:"arch"`
	Platform   string  `json:"platform"`
	MemoryMode string  `json:"memory_mode"`
	MemoryGB   float64 `json:"memory_gb"`
	ReserveGB  float64 `json:"reserve_memory_gb,omitempty"`
	GPU        string  `json:"gpu"`
}
type MachineProbe struct {
	infoState *probeInfoState // Shared by local probes; diagnostics change, capacity is always reprobed.
	Files     fs.FS           // Entire filesystem view for injected probes.
	OS, Arch  string
	Info      func(string) // Optional informational diagnostics; never inventory output.
	Command   func(context.Context, string, ...string) ([]byte, error)
	// ChassisCommand is the macOS battery and model inventory reader.
	ChassisCommand func(context.Context, string, ...string) ([]byte, error)

	// CommandEnv runs a probe with per-process overrides; nil keeps injected Command fixtures.
	CommandEnv func(context.Context, map[string]string, string, ...string) ([]byte, error)
	Glob       func(string) ([]string, error)
	ReadFile   func(string) ([]byte, error)
	// XeActivity reads every enumerated hardware engine without changing GPU settings.
	XeActivity func(context.Context, string) (float64, error)
	// XPUFreeMemory is a read-only, PCI-keyed kernel/broker source. It must
	// never initialize a vendor runtime; nil means unsupported, not fallback.
	XPUFreeMemory func(context.Context) (map[string]float64, error)
	// XeFreeMemory reads one card's free VRAM with the broker's read-only Xe
	// kernel query, for cards the broker reports none for; nil is unsupported.
	XeFreeMemory func(context.Context, string) (float64, error)
}

func LocalMachineProbe() MachineProbe {
	run := func(ctx context.Context, env map[string]string, n string, args ...string) ([]byte, error) {
		noteInventoryOperation(ctx, n, args)
		defer noteInventoryOperation(ctx, "", nil)
		// This runner also serves installer service managers and lazy tool
		// version checks. Those are not hardware probes; test CLI processes
		// supply their ordinary fake managers through PATH.
		switch filepath.Base(n) {
		case "systemctl", "systemd-run", "launchctl", "loginctl", "codesign", "sudo", "uv", "uvx", "pixi":
		default:
			probeguard.Check()
		}
		if n == cachedMountInventoryCommand {
			return cachedMountInventory(ctx)
		}
		cmd := exec.CommandContext(ctx, n, args...)
		// A probe owns its process group. Killing only the tool can leave
		// descendants holding stdout/stderr and defeat the caller's deadline.
		cmd.SysProcAttr = commandProcessAttributes()
		killGroup := func() error {
			err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			if errors.Is(err, syscall.ESRCH) {
				return os.ErrProcessDone
			}
			return err
		}
		cmd.Cancel = killGroup
		// Match the existing OS inventory drain allowance: shorter drains
		// falsely failed under contention. This also bounds inherited pipes.
		cmd.WaitDelay = time.Second
		cmd.Env = withoutMyceToken(os.Environ())
		for key, value := range env {
			if key == "MYCE_TOKEN" {
				continue
			}
			cmd.Env = append(cmd.Env, key+"="+value)
		}
		var stdout, stderr boundedProbeOutput
		stdout.limit, stderr.limit = 1<<20, 4096
		cmd.Stdout, cmd.Stderr = &stdout, &stderr
		err := cmd.Run()
		if errors.Is(err, exec.ErrWaitDelay) {
			if cleanupErr := killGroup(); !errors.Is(cleanupErr, os.ErrProcessDone) {
				err = errors.Join(err, cleanupErr)
			}
		}
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			exit.Stderr = stderr.Bytes()
		}
		if filepath.Base(n) == "codesign" {
			// codesign writes inspection metadata to stderr, even on success.
			return append(stdout.Bytes(), stderr.Bytes()...), err
		}
		return stdout.Bytes(), err
	}
	return MachineProbe{infoState: &localProbeInfo, XeActivity: nativeXeActivity, XeFreeMemory: nativeXeFreeMemory, Info: func(line string) { fmt.Fprintln(os.Stderr, line) }, OS: runtime.GOOS, Arch: runtime.GOARCH, Files: guardedProbeFS{os.DirFS("/")}, CommandEnv: run, ChassisCommand: func(ctx context.Context, name string, args ...string) ([]byte, error) {
		return run(ctx, nil, name, args...)
	}, Command: func(ctx context.Context, n string, args ...string) ([]byte, error) {
		return run(ctx, nil, n, args...)
	}}
}
func (p MachineProbe) Detect(ctx context.Context) (Detection, error) {
	return p.DetectDevice(ctx, "")
}

type ServiceConfig struct {
	storageWarning           *StoragePreflightFailure // Current invocation only; never configuration authority.
	SaveSettingsOnly         bool                     `json:"-"` // Prepare queue override retirement without activation.
	InstalledReleaseManifest string                   `json:"-"` // Signed incumbent artifact evidence for local recovery.

	DailyUse       bool            `json:"daily_use"`
	Laptop         bool            `json:"laptop"`
	Desktop        bool            `json:"desktop"`
	Enrollment     bool            `json:"enrollment,omitempty"`
	MachineDevices []DeviceInstall `json:"machine_devices,omitempty"`

	ProductionInfrastructureRetries int `json:"production_infrastructure_retries"`

	FileStoreBytes             int64 `json:"file_store_bytes"`
	FileStoreProductionReserve int64 `json:"file_store_production_reserve"`
	// Saved beside the config so the previous release's strict decoder can still start.
	OutputDeliveryRoot string `json:"-"`

	Version int `json:"version"`

	WorkerUser            string        `json:"worker_user"`
	WorkerHome            string        `json:"worker_home"`
	LocalDisableReceipts  bool          `json:"local_disable_receipts"`
	LegacyWorkerOptions   bool          `json:"-"` // Detected only while reading an older config.
	JoiningFile           string        `json:"joining_file"`
	EnvironmentFile       string        `json:"environment_file"`
	HostID                string        `json:"host_id"`
	DB                    string        `json:"db"`
	ProjectConfig         string        `json:"project_config"`
	HostConfig            string        `json:"host_config"`
	UploadSpoolDir        string        `json:"upload_spool_dir"`
	UploadSpoolBytes      int64         `json:"upload_spool_bytes"`
	FileRetention         time.Duration `json:"file_retention"`
	LogRetention          time.Duration `json:"log_retention"`
	Heartbeat             time.Duration `json:"heartbeat"`
	RestartGrace          time.Duration `json:"restart_grace"`
	ProductionLossTimeout time.Duration `json:"production_loss_timeout"`
	DeadlineLossTimeout   time.Duration `json:"deadline_loss_timeout"`
	ExperimentLossTimeout time.Duration `json:"experiment_loss_timeout"`
	ReserveHostMemoryGB   float64       `json:"reserve_host_memory_gb"`
	PrivateDevices        bool          `json:"private_devices"`
	NoNewPrivileges       bool          `json:"no_new_privileges"`
	Nice                  int           `json:"nice"`
	CPUQuota              string        `json:"cpu_quota"`
	IOWeight              int           `json:"io_weight,omitempty"`
	MemoryMax             string        `json:"memory_max"`
	Slice                 string        `json:"slice,omitempty"`
	TasksMax              string        `json:"tasks_max"`

	RequireMemoryCeilings    bool    `json:"require_memory_ceilings"`
	RequireMountedNAS        bool    `json:"require_mounted_nas"`
	Force                    bool    `json:"-"`
	CPUReserveCores          int     `json:"cpu_reserve_cores"`
	CPUBudgetCores           int     `json:"cpu_budget_cores"`
	HostMemoryBudgetGB       float64 `json:"host_memory_budget_gb"`
	HostMemoryBudgetMeasured bool    `json:"host_memory_budget_measured,omitempty"`
	MemoryCeilingSlackGB     float64 `json:"memory_ceiling_slack_gb"`
	MemorySwapMaxBytes       int64   `json:"memory_swap_max_bytes"`
	GPUTelemetryHelper       string  `json:"gpu_telemetry_helper,omitempty"`
	AllowDeviceless          bool    `json:"allow_deviceless"`
	Device                   string  `json:"device"`

	NativeReadRoots    []string `json:"native_read_roots"`
	NativeExecuteRoots []string `json:"native_execute_roots"`

	Path                   string    `json:"path"`
	EnvironmentRoot        string    `json:"environment_root"`
	Role                   string    `json:"role"`
	Detection              Detection `json:"detection"`
	Name                   string    `json:"name"`
	Queue                  string    `json:"queue"`
	Listen                 string    `json:"listen"`
	DiscoveryListen        string    `json:"discovery_listen,omitempty"`
	NAS                    string    `json:"nas"`
	Checkpoints            string    `json:"checkpoint_root"`
	ModelRoot              string    `json:"model_root"`
	SecretRoot             string    `json:"secret_root,omitempty"`
	ModelCatalog           string    `json:"model_catalog"`
	ModelListen            string    `json:"model_listen,omitempty"`
	ModelAdvertise         string    `json:"model_advertise,omitempty"`
	EnvironmentCatalog     string    `json:"environment_catalog"`
	State                  string    `json:"state_dir"`
	ModelCache             string    `json:"model_cache"`
	EnvironmentCache       string    `json:"environment_cache"`
	FileCacheBytes         int64     `json:"file_cache_bytes,omitempty"`
	FileCacheBytesExplicit bool      `json:"file_cache_bytes_explicit,omitempty"`
	ModelCacheBytes        int64     `json:"model_cache_bytes"`
	EnvironmentCacheBytes  int64     `json:"environment_cache_bytes"`
	Binary                 string    `json:"binary"`
	Credentials            string    `json:"credentials"`
	Service                string    `json:"service"`
	Config                 string    `json:"config"`

	// A queue with a shared authority runs as a shared-queue member. The
	// password stays in its own private file, never in this config or argv.
	SharedAuthority             string `json:"shared_authority,omitempty"`
	SharedAuthorityPasswordFile string `json:"shared_authority_password_file,omitempty"`
	// Every shared-queue member must serve the same file store; empty keeps
	// the default beside the database.
	FileStore string `json:"file_store,omitempty"`
}

// PlanInstall is pure. The command boundary supplies the OS account; omitted
// accounts support synthetic plans without consulting the host account database.
func PlanInstall(role, home, root, nas, queue, name string, d Detection, account ...WorkerAccount) (ServiceConfig, error) {
	c := ServiceConfig{Role: role, Detection: d, Name: name, Queue: queue, Listen: "127.0.0.1:7331", NAS: nas}
	c.Version = 1
	if role == "worker" {
		c.WorkerHome = home
		if len(account) == 1 && account[0].Home == home {
			c.WorkerUser = account[0].Name
		}
	}
	if role != "worker" && role != "queue" {
		return c, errors.New("install requires worker or queue")
	}
	if d.OS != "linux" && d.OS != "darwin" {
		return c, errors.New("only Linux systemd user and macOS launchd supported")
	}
	if role == "worker" && !validGPU(d.Platform) {
		return c, errors.New("worker GPU detection required")
	}
	u, e := url.Parse(queue)
	if e != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return c, errors.New("queue must be an HTTP URL")
	}
	if !filepath.IsAbs(home) || !filepath.IsAbs(nas) {
		return c, errors.New("home and NAS root must be absolute paths")
	}
	if root == "" {
		root = filepath.Join(home, ".local", "share", "mycelium")
	}
	if !filepath.IsAbs(root) {
		return c, errors.New("install root must be absolute")
	}
	paths, err := installation.PlanLayout(d.OS, role, filepath.Clean(home), filepath.Clean(root), nas)
	if err != nil {
		return c, err
	}
	c.Config, c.Binary, c.Credentials, c.State, c.Service = paths.Config, paths.Binary, paths.Credentials, paths.State, paths.Unit
	c.ModelCache, c.EnvironmentCache = paths.ModelCache, paths.EnvironmentCache
	c.ModelCacheBytes = 100 * 1024 * 1024 * 1024
	c.EnvironmentCacheBytes = 20 * 1024 * 1024 * 1024
	c.Checkpoints, c.ModelRoot, c.EnvironmentRoot = paths.Checkpoints, paths.Models, paths.Environments
	c.DB, c.UploadSpoolDir = paths.Database, paths.Uploads

	c.HostID, _ = os.Hostname()
	// Live free memory already excludes the OS/driver working set. New
	// installations do not subtract a second, guessed reserve; explicit
	// operator reserves and ceiling slack remain supported and preserved.
	c.ReserveHostMemoryGB = 0
	c.MemoryCeilingSlackGB = 0
	c.Heartbeat = time.Second
	c.LogRetention = DefaultLogRetention
	c.FileRetention = DefaultFileRetention
	c.FileStoreBytes = 100 << 30
	c.RestartGrace = RestartGrace
	c.ProductionInfrastructureRetries = DefaultProductionInfrastructureRetries
	// Worker configs retain these unused schema values so older installers can
	// validate a saved worker config on rollback. Only queues decide worker loss.
	c.ProductionLossTimeout, c.DeadlineLossTimeout, c.ExperimentLossTimeout = ProductionLossAfter, DeadlineLossAfter, LossAfter
	c.UploadSpoolBytes = DefaultUploadSpoolBytes
	c.PrivateDevices, c.NoNewPrivileges = false, true
	// The OS preempts CPU work; an idle logical CPU is not a memory reserve.
	c.CPUReserveCores = 0
	c.Nice, c.CPUQuota, c.MemoryMax, c.TasksMax = 10, "25%", "512M", "64"
	if role == "queue" {
		c.ProductionLossTimeout, c.DeadlineLossTimeout, c.ExperimentLossTimeout = 0, 0, 0
		// Control transactions and heartbeats must not share job politeness limits.
		c.Nice, c.CPUQuota, c.MemoryMax = 0, "", "infinity"
	}
	c.Path = filepath.Join(home, ".local", "bin") + ":" + filepath.Join(home, ".cargo", "bin") + ":/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin"
	return c, nil
}
func (c *ServiceConfig) WorkerInstance(instance string) error {
	unit := "myce-worker@" + instance + ".service"
	if c.Role != "worker" || c.Detection.OS != "linux" || !ValidWorkerUnit(unit) {
		return errors.New("instance requires Linux worker and letters, digits, dash or underscore")
	}
	old := filepath.Dir(c.Config)
	root := filepath.Join(filepath.Dir(old), "worker-"+instance)
	for _, p := range []*string{&c.Config, &c.Binary, &c.Credentials, &c.State, &c.ModelCache, &c.EnvironmentCache, &c.DB, &c.UploadSpoolDir} {
		rel, err := filepath.Rel(old, *p)
		if err != nil {
			return err
		}
		*p = filepath.Join(root, rel)
	}
	c.Service = filepath.Join(filepath.Dir(c.Service), unit)
	return nil
}
func (c ServiceConfig) ServiceText() string {
	return c.installService().Definition()
}

func (c ServiceConfig) installService() installation.Service {
	return installation.Service{
		OS: c.Detection.OS, Role: c.Role, Binary: c.Binary, Config: c.Config, Unit: c.Service,
		Args: c.Args(), EnvironmentFile: c.EnvironmentFile, GPUFile: c.GPUEnvironmentFile(), Slice: c.workerSlice(),
		MemoryCeilings: c.RequireMemoryCeilings, OutputDeliveryRoot: c.OutputDeliveryRoot,
		IOWeight: c.IOWeight, Nice: c.Nice, PrivateDevices: c.PrivateDevices, NoNewPrivileges: c.NoNewPrivileges,
		CPUQuota: c.CPUQuota, MemoryMax: c.MemoryMax, TasksMax: c.TasksMax,
	}
}

// Install is only called by an explicit install invocation. Tests use plans or
// inject a no-op service runner and temp home; no test installs a boot service.
func Install(ctx context.Context, c ServiceConfig, executable, token string, command func(context.Context, string, ...string) ([]byte, error)) error {
	activation, err := beginHostInstall(ctx, c, executable, token, command)
	if err != nil {
		return err
	}
	defer activation.unlock()
	if err := activation.Commit(); err != nil {
		return err
	}
	if c.SaveSettingsOnly {
		log.Print("queue settings and generated unit saved only; service NOT reloaded or activated; the existing ExecStart override remains effective until retired")
	}
	return nil
}

// previewInstall checks the installer’s shared read-only prerequisites. The
// transaction repeats them at install time and keeps its own rollback snapshot.
func previewInstall(ctx context.Context, c ServiceConfig, executable, token string, command func(context.Context, string, ...string) ([]byte, error)) (*StoragePreflightFailure, error) {
	plan, err := prepareInstall(ctx, c, executable, token, command, installFiles{})
	if err != nil || c.SaveSettingsOnly {
		return nil, err
	}
	mode := plan.config.installStorageMode(installStoragePreview, plan.slotConfig)
	return prepareInstallStorage(ctx, plan.config, command, mode, nil)
}

type installPreparation struct {
	config         ServiceConfig
	slotConfig     ServiceConfig
	retired        []string
	roots          []string
	existing       bool
	invitation     *Invitation
	reconciliation *slotReconciliation
	executable     []byte
}

var installEnvironmentCatalogIO = checkpointIO[bool]{timeout: onboardingFilesystemStallBudget}

func prepareInstall(ctx context.Context, c ServiceConfig, executable, token string, command func(context.Context, string, ...string) ([]byte, error), files installFiles) (installPreparation, error) {
	if os.Geteuid() == 0 {
		return installPreparation{}, ErrHostIdentity
	}
	if c.Detection.OS == "linux" && (c.Role == "worker" && !ValidWorkerUnit(filepath.Base(c.Service)) || c.Role != "worker" && (c.Role != "queue" || filepath.Base(c.Service) != "myce-queue.service")) {
		return installPreparation{}, errors.New("refusing non-Mycelium service unit")
	}

	if err := CheckMachineInstallGate(c); err != nil {
		return installPreparation{}, err
	}
	if err := c.ValidateInstallPolicies(); err != nil {
		return installPreparation{}, err
	}

	roots, err := c.StateRoots()
	if err != nil {
		return installPreparation{}, err
	}
	if err := CheckStateRoots(roots...); err != nil {
		return installPreparation{}, err
	}
	if command == nil {
		return installPreparation{}, errors.New("service runner unavailable")
	}
	if err := c.ValidateInstall(); err != nil {
		return installPreparation{}, err
	}
	c = c.MigrateUnifiedMemoryReserve()
	if _, err := InstallUnitPlan(ctx, c, command); err != nil {
		return installPreparation{}, err
	}
	c.Version = 1
	existing := false
	var installed ServiceConfig
	if _, err := os.Lstat(c.Config); err == nil {
		if _, err := os.Lstat(filepath.Join(filepath.Dir(c.Config), uninstallRetiredFile)); err == nil {
			return installPreparation{}, errors.New("finish the previous uninstall before reinstalling")
		} else if !errors.Is(err, os.ErrNotExist) {
			return installPreparation{}, err
		}
		old, err := ReadServiceConfig(c.Config)
		if err != nil {
			return installPreparation{}, err
		}
		if err := ValidateInstallIdentity(old, c); err != nil {
			return installPreparation{}, err
		}
		existing = true
		installed = old
	} else if !errors.Is(err, os.ErrNotExist) {
		return installPreparation{}, err
	}
	if c.SaveSettingsOnly {
		if !existing {
			return installPreparation{}, errors.New("--save-settings-only requires an existing queue installation")
		}
		return installPreparation{config: c}, nil
	}
	if c.Role == "queue" && c.SharedAuthority != "" && c.EnvironmentCatalog != "" {
		_, err := installEnvironmentCatalogIO.runContext(ctx, c.EnvironmentCatalog, func() (bool, error) {
			_, err := ReadEnvironments(c.EnvironmentCatalog)
			return false, err
		})
		if err != nil {
			return installPreparation{}, fmt.Errorf("--environment-config: shared member cannot load catalog: %w", err)
		}
	}
	if existing && c.Detection.OS == "darwin" {
		if err := validateDarwinUpgradeIdentity(ctx, c.Binary, executable, command); err != nil {
			return installPreparation{}, err
		}
	}
	var invitation *Invitation
	if existing && installed.JoiningFile != "" {
		if c.JoiningFile != installed.JoiningFile {
			return installPreparation{}, errors.New("address repair must preserve the installed joining authority and certificate pin")
		}
		i, err := ReadInvitation(installed.JoiningFile)
		if err != nil {
			return installPreparation{}, err
		}
		// Also repair a previous reinstall that changed config.Queue alone.
		if c.Queue != installed.Queue || strings.HasPrefix(c.Queue, "https://") && c.Queue != i.Address {
			client, err := ResolveJoining(ctx, i, c.Queue, nil)
			if err != nil {
				return installPreparation{}, fmt.Errorf("cannot update joining address using the saved certificate pin: %w", err)
			}
			client.HTTP.CloseIdleConnections()
			i.Address = c.Queue
			invitation = &i
		}
	}
	if c.JoiningFile != "" && !existing {
		if c.Role != "worker" || c.EnvironmentFile != "" {
			return installPreparation{}, errors.New("joining invitation requires a worker without EnvironmentFile")
		}
		i, err := ReadInvitation(c.JoiningFile)
		if err != nil {
			return installPreparation{}, err
		}
		i.Address = c.Queue // Save the verified origin only with the installed authority.
		invitation = &i
		c.JoiningFile = filepath.Join(filepath.Dir(c.Config), "joining.json")
	}
	for _, path := range []string{c.Config, c.Binary, c.Credentials, c.Service} {
		st, err := os.Lstat(path)
		if err == nil {
			if !existing || !st.Mode().IsRegular() {
				return installPreparation{}, fmt.Errorf("refusing unexpected installed path %s", path)
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return installPreparation{}, err
		}
	}
	var reconciliation *slotReconciliation
	if existing {
		installed.Queue = c.Queue // Address repair already verified the saved certificate pin.
		installed.InstalledReleaseManifest = c.InstalledReleaseManifest
		reconciliation, err = preflightInstallSlot(ctx, installed, command, files.imageProbe)
		if err != nil {
			return installPreparation{}, err
		}
	}
	if c.EnvironmentFile == "" && !existing && invitation == nil && token == "" {
		return installPreparation{}, errors.New("set MYCE_TOKEN before installing")
	}
	data, err := os.ReadFile(executable)
	if err != nil {
		return installPreparation{}, err
	}
	retired, err := obsoleteStartDropIns(ctx, c, command)
	if err != nil {
		return installPreparation{}, err
	}
	if c.Detection.OS == "linux" {
		if err := validateInstallDropIns(ctx, c, command, retired...); err != nil {
			return installPreparation{}, err
		}
	}
	if reconciliation != nil {
		slot, err := readReleaseSlot(c.Binary)
		if err != nil || slot.SHA256 != reconciliation.Slot.SHA256 || slot.Size != reconciliation.Slot.Size {
			return installPreparation{}, errors.New("fleet_install_changed")
		}
	}
	return installPreparation{
		config: c, slotConfig: installed, retired: retired, roots: roots, existing: existing,
		invitation: invitation, reconciliation: reconciliation, executable: data,
	}, nil
}

func ReadServiceConfig(path string) (ServiceConfig, error) {
	c := ServiceConfig{ProductionInfrastructureRetries: DefaultProductionInfrastructureRetries, FileRetention: DefaultFileRetention, FileStoreBytes: 100 << 30, FileCacheBytes: 0}
	b, e := os.ReadFile(path)
	if e != nil {
		return c, e
	}
	if !json.Valid(b) {
		return c, errors.New("invalid installed config JSON")
	}
	decoder := json.NewDecoder(bytes.NewReader(b))
	decoder.DisallowUnknownFields()
	// Old saved configs can outlive a binary upgrade. Decode retired keys only
	// at this boundary; they are neither settings nor part of the saved config.
	saved := struct {
		*ServiceConfig
		DockerEndpoint      json.RawMessage `json:"docker_endpoint"`
		ContainerRetention  json.RawMessage `json:"container_retention"`
		OnboardingBenchmark json.RawMessage `json:"onboarding_benchmark"`
	}{ServiceConfig: &c}
	e = decoder.Decode(&saved)
	c.LegacyWorkerOptions = c.Role == "worker" && saved.OnboardingBenchmark != nil
	if e == nil {
		_, e = deviceAllowance(c.Device)
	}
	if e == nil {
		e = c.validateWorkerSlice()
	}
	if e == nil && (c.Version < 0 || c.Version > 1) {
		return c, errors.New("unsupported installed config version")
	}
	if e == nil && c.Role == "queue" {
		b, err := os.ReadFile(queueOutputDeliverySettings(path))
		switch {
		case err == nil:
			if json.Unmarshal(b, &c.OutputDeliveryRoot) != nil {
				return c, errors.New("invalid saved output-delivery root")
			}
		case !errors.Is(err, os.ErrNotExist):
			return c, err
		}
	}
	return c, e
}
func uninstallLocal(ctx context.Context, c ServiceConfig, dry bool, command func(context.Context, string, ...string) ([]byte, error), beforeStop, afterStop func() error) error {
	unit := filepath.Base(c.Service)
	validUnit := false
	switch c.Detection.OS {
	case "linux":
		validUnit = c.Role == "worker" && ValidWorkerUnit(unit) || c.Role == "queue" && unit == "myce-queue.service"
	case "darwin":
		validUnit = (c.Role == "worker" || c.Role == "queue") && unit == "local.mycelium."+c.Role+".plist"
	}
	if !validUnit {
		return errors.New("refusing non-Mycelium service unit")
	}

	if dry {
		return nil
	}
	if command == nil {
		return errors.New("service runner unavailable")
	}
	if beforeStop != nil {
		if err := beforeStop(); err != nil {
			return err
		}
	}
	// If a prior run already retired the service file, it already stopped the unit.
	_, e := os.Lstat(c.Service)
	servicePresent := e == nil
	if servicePresent {
		if c.Detection.OS == "linux" {
			_, e = command(ctx, "systemctl", "--user", "disable", "--now", unit)
		} else {
			e = (installManager{os: "darwin", command: command}).stop(ctx, installUnit{path: c.Service, label: "local.mycelium." + c.Role})
		}
		if e != nil {
			return fmt.Errorf("stop service before removing setup: %w", e)
		}
	} else if !errors.Is(e, os.ErrNotExist) || afterStop == nil {
		return e
	}
	// Revoke only this installation's health access after stopping its service.
	// Keep the config/ownership identity available if cleanup needs a retry.
	if e = xpuHealthAccess(ctx, c, "remove", command); e != nil {
		return e
	}
	if afterStop != nil {
		if err := afterStop(); err != nil {
			return err
		}
	}
	// Preserve the installed data in recoverable Trash.
	trash := filepath.Join(filepath.Dir(filepath.Dir(c.Config)), ".Trash")
	if e = os.MkdirAll(trash, 0700); e != nil {
		return e
	}
	if servicePresent {
		name := ID() + "-" + unit
		e = os.Rename(c.Service, filepath.Join(trash, name))
		if errors.Is(e, syscall.EXDEV) {
			// A custom installation root can live on another volume.
			unitTrash := filepath.Join(filepath.Dir(c.Service), ".Trash")
			if e = os.MkdirAll(unitTrash, 0700); e == nil {
				e = os.Rename(c.Service, filepath.Join(unitTrash, name))
			}
		}
		if e != nil {
			return e
		}
	}
	if c.Detection.OS == "linux" {
		if _, e = command(ctx, "systemctl", "--user", "daemon-reload"); e != nil {
			return e
		}
	}
	return os.Rename(filepath.Dir(c.Config), filepath.Join(trash, ID()+"-"+c.Role))
}

type DoctorCheck struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}
type DoctorProbe struct {
	Machine MachineProbe
	NAS     func(context.Context, string) error
	Disk    func(string) (int64, error)
	Queue   func(context.Context, ServiceConfig) error
}

func LocalDoctorProbeWithMachine(token string, machine MachineProbe) DoctorProbe {
	return DoctorProbe{Machine: machine, NAS: func(ctx context.Context, path string) error {
		if machine.Command == nil {
			return errors.New("command probe missing")
		}
		b, e := machine.Command(ctx, "mount")
		if e != nil {
			return e
		}
		mounted := false
		for _, line := range strings.Split(string(b), "\n") {
			_, rest, ok := strings.Cut(line, " on ")
			if !ok {
				continue
			}
			mount, _, ok := strings.Cut(rest, " type ")
			if !ok {
				mount, _, ok = strings.Cut(rest, " (")
			}
			if ok && (path == mount || strings.HasPrefix(path, mount+string(filepath.Separator))) && (strings.Contains(line, "nfs") || strings.Contains(line, "smbfs") || strings.Contains(line, "cifs")) {
				mounted = true
			}
		}
		if !mounted {
			return errors.New("NAS path is not on a visible NFS/SMB mount")
		}
		f, e := os.CreateTemp(path, ".myce-doctor-")
		if e != nil {
			return e
		}
		name := f.Name()
		e = f.Sync()
		e = errors.Join(e, f.Close())
		trash := filepath.Join(path, ".Trash")
		if err := os.MkdirAll(trash, 0700); err != nil {
			return err
		}
		return errors.Join(e, os.Rename(name, filepath.Join(trash, filepath.Base(name))))
	}, Disk: func(path string) (int64, error) {
		for {
			var st syscall.Statfs_t
			e := syscall.Statfs(path, &st)
			if e == nil {
				return int64(st.Bavail) * int64(st.Bsize), nil
			}
			parent := filepath.Dir(path)
			if parent == path {
				return 0, e
			}
			path = parent
		}
	}, Queue: func(ctx context.Context, c ServiceConfig) error {
		client := Client{URL: c.Queue, Token: token}
		if c.JoiningFile != "" {
			i, err := ReadInvitation(c.JoiningFile)
			if err != nil {
				return err
			}
			client, err = i.Client(i.SavedJoiningAddress(c.JoiningFile))
			if err != nil {
				return err
			}
		}
		return client.Call(ctx, "GET", "/api/status", nil, &Snapshot{})
	}}
}
func Doctor(ctx context.Context, c ServiceConfig, p DoctorProbe) []DoctorCheck {
	out := []DoctorCheck{}
	add := func(name string, e error, detail string) {
		if e != nil {
			detail = e.Error()
		}
		out = append(out, DoctorCheck{Name: name, OK: e == nil, Detail: detail})
	}
	if c.Role == "worker" {
		status := WorkerMemoryDelegationStatus(ctx, c, p.Machine.Command)
		// Enforcement is advisory on unsupported hosts; report its capability plainly.
		add("memory ceilings", nil, status)
		if c.Detection.Platform == "cpu" {
			add("CPU target", nil, "Linux/macOS logical cores and host RAM; GPU not required")
		} else {
			d, e := p.Machine.DetectDevice(ctx, c.Device)
			if e == nil && d.Platform != c.Detection.Platform {
				e = fmt.Errorf("detected %s; configured %s", d.Platform, c.Detection.Platform)
			}
			add("GPU visible", e, d.Platform)
		}
	}
	if c.NAS != "" {
		if p.NAS == nil {
			add("NAS mounted and writable", errors.New("NAS probe missing"), "")
		} else {
			add("NAS mounted and writable", p.NAS(ctx, c.NAS), c.NAS)
		}
	}
	if p.Queue == nil {
		add("queue reachable", errors.New("queue probe missing"), "")
	} else {
		add("queue reachable", p.Queue(ctx, c), c.Queue)
	}
	if p.Machine.Command == nil {
		add("uv present", errors.New("command probe missing"), "")
	} else {
		b, e := p.Machine.Command(ctx, "uv", "--version")
		add("uv present", e, strings.TrimSpace(string(b)))
	}
	if c.Detection.OS == "linux" {
		var e error
		detail := "enabled; user service starts at boot and survives logout"
		if p.Machine.Command == nil {
			e = errors.New("command probe missing")
		} else {
			uid := strconv.Itoa(os.Getuid())
			b, err := p.Machine.Command(ctx, "loginctl", "show-user", uid, "--property=Linger", "--value")
			switch {
			case err != nil:
				e = fmt.Errorf("cannot inspect user lingering: %w", err)
			case strings.TrimSpace(string(b)) == "yes":
			case strings.TrimSpace(string(b)) == "no":
				e = fmt.Errorf("disabled; starts only at login and may stop at logout; an administrator must run loginctl enable-linger %s for boot without login", uid)
			default:
				e = fmt.Errorf("cannot inspect user lingering: unexpected loginctl result %q", strings.TrimSpace(string(b)))
			}
		}
		add("Linux user lingering", e, detail)
	}
	if p.Disk == nil {
		add("disk space", errors.New("disk probe missing"), "")
	} else {
		free, e := p.Disk(c.State)
		if e == nil && free < 1024*1024*1024 {
			e = fmt.Errorf("only %d bytes free; need at least 1 GiB", free)
		}
		add("disk space", e, fmt.Sprintf("%d bytes free", free))
	}
	return out
}
func ReadServiceToken(c ServiceConfig) (string, error) {
	if c.JoiningFile != "" {
		i, err := ReadInvitation(c.JoiningFile)
		return i.Token, err
	}
	if c.EnvironmentFile != "" {
		token, _, err := ReadFleetEnvironment(c.EnvironmentFile)
		return token, err
	}
	token, _, err := ReadFleetEnvironment(c.Credentials)
	if err != nil {
		return "", errors.New("service credentials require a literal EnvironmentFile; preserve the secret reference and do a fresh install")
	}
	return token, nil
}
func (c ServiceConfig) Args() []string {
	args := []string{}
	if c.Role == "queue" {
		args = []string{"queue", "--listen", c.Listen, "--db", c.DB, "--checkpoints", c.Checkpoints, "--queue", c.Queue}
		// Read the saved joining bind at startup, rather than embedding an
		// automatic port in systemd's argv that can become stale after fallback.
		args = append(args, "--service-config", c.Config)
	} else {
		args = []string{"join", "--memory-swap-max-bytes", strconv.FormatInt(c.MemorySwapMaxBytes, 10), "--name", c.Name, "--gpu", c.Detection.Platform, "--state-dir", c.State, "--checkpoint-root", c.Checkpoints, "--job-file-root", c.NAS, "--model-root", c.ModelRoot, "--model-cache", c.ModelCache, "--model-cache-bytes", strconv.FormatInt(c.ModelCacheBytes, 10), "--environment-root", c.EnvironmentRoot, "--environment-cache", c.EnvironmentCache, "--environment-cache-bytes", strconv.FormatInt(c.EnvironmentCacheBytes, 10)}
	}
	if c.Role == "worker" {
		if c.ModelListen != "" {
			args = append(args, "--model-listen", c.ModelListen)
		}
		if c.ModelAdvertise != "" {
			args = append(args, "--model-advertise", c.ModelAdvertise)
		}
		if c.SecretRoot != "" {
			args = append(args, "--secret-root", c.SecretRoot)
		}
		if c.FileCacheBytes > 0 {
			args = append(args, "--file-cache-bytes", strconv.FormatInt(c.FileCacheBytes, 10))
		}
		if c.GPUTelemetryHelper != "" {
			args = append(args, "--gpu-telemetry-helper", c.GPUTelemetryHelper)
		}
		for _, root := range c.NativeReadRoots {
			args = append(args, "--native-read-root", root)
		}
		for _, root := range c.NativeExecuteRoots {
			args = append(args, "--native-exec-root", root)
		}
		if len(c.MachineDevices) > 0 {
			data, _ := json.Marshal(c.MachineDevices)
			args = append(args, "--device-settings", string(data))
		}

		if c.Enrollment {
			args = append(args, "--enrollment")
		}
	}
	if c.LogRetention > 0 {
		args = append(args, "--log-retention", c.LogRetention.String())
	}
	if c.Role == "queue" {
		// Always rendered: a saved zero means retain until release, not the default.
		args = append(args, "--file-retention", c.FileRetention.String())
		args = append(args, "--file-store-bytes", strconv.FormatInt(c.FileStoreBytes, 10), "--file-store-production-reserve", strconv.FormatInt(c.FileStoreProductionReserve, 10))
		for _, v := range [][2]string{{"--project-config", c.ProjectConfig}, {"--host-config", c.HostConfig}, {"--upload-spool-dir", c.UploadSpoolDir}, {"--file-store", c.FileStore}, {"--output-delivery-root", c.OutputDeliveryRoot}} {
			if v[1] != "" {
				args = append(args, v[0], v[1])
			}
		}
		if c.SharedAuthority != "" {
			args = append(args, "--shared-authority", c.SharedAuthority)
			if c.SharedAuthorityPasswordFile != "" {
				args = append(args, "--shared-authority-password-file", c.SharedAuthorityPasswordFile)
			}
		}
		args = append(args, "--upload-spool-bytes", strconv.FormatInt(c.UploadSpoolBytes, 10), "--restart-grace", c.RestartGrace.String(), "--production-infrastructure-retries", strconv.Itoa(c.ProductionInfrastructureRetries), "--production-loss-timeout", c.ProductionLossTimeout.String(), "--deadline-loss-timeout", c.DeadlineLossTimeout.String(), "--experiment-loss-timeout", c.ExperimentLossTimeout.String())
	}
	if c.Role == "worker" {
		if c.JoiningFile != "" {
			args = append(args, "--joining-file", c.JoiningFile)
		} else if c.EnvironmentFile == "" {
			args = append(args, "--queue", c.Queue)
		}
		args = append(args, "--host-id", c.HostID, "--heartbeat", c.Heartbeat.String())
		if c.Device != "" {
			args = append(args, "--device", c.Device)
		}
	}
	if c.ModelCatalog != "" {
		args = append(args, "--model-config", c.ModelCatalog)
	}
	if c.EnvironmentCatalog != "" {
		args = append(args, "--environment-config", c.EnvironmentCatalog)
	}
	return args
}
func SetupTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, 15*time.Second)
}

// Guard filesystem discovery as well as vendor subprocesses.
type guardedProbeFS struct{ fs.FS }

func (f guardedProbeFS) Open(name string) (fs.File, error) {
	probeguard.Check()
	return f.FS.Open(name)
}

// ProtectServiceCredentials keeps an installed service's initial environment,
// which can carry the fleet token, from same-user jobs (#1309).
func ProtectServiceCredentials() error { return protectServiceCredentials() }
