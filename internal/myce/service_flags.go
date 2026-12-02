package myce

import (
	"encoding/json"
	"errors"
	"flag"
	"net/url"
	"path/filepath"
	"strings"
	"time"
	"unicode"
)

// BindServiceFlags binds the saved settings that an installed service's argv
// can carry. Units written by earlier releases still pass them, so the runtime
// commands keep accepting every one. The installer takes none of them: it
// measures or preserves them. A name already defined in f keeps that binding.
func BindServiceFlags(f *flag.FlagSet, c *ServiceConfig) {
	for _, s := range []struct {
		name, usage string
		value       any
	}{
		{"name", "stable worker name", &c.Name},
		{"host-id", "physical host identity", &c.HostID},
		{"queue", "queue address", &c.Queue},
		{"joining-file", "private joining invitation", &c.JoiningFile},
		{"listen", "queue bind address", &c.Listen},
		{"discovery-listen", "saved TLS joining bind address", &c.DiscoveryListen},
		{"db", "queue SQLite path", &c.DB},
		{"state-dir", "local state folder", &c.State},
		{"checkpoint-root", "worker checkpoint root", &c.Checkpoints},
		{"checkpoints", "queue checkpoint root", &c.Checkpoints},
		{"model-root", "model source root", &c.ModelRoot},
		{"model-cache", "local model cache", &c.ModelCache},
		{"model-cache-bytes", "local model cache bytes", &c.ModelCacheBytes},
		{"model-config", "model catalog", &c.ModelCatalog},
		{"model-listen", "worker model proxy listen address", &c.ModelListen},
		{"model-advertise", "worker model proxy URL reachable by the queue", &c.ModelAdvertise},
		{"environment-config", "environment catalog", &c.EnvironmentCatalog},
		{"environment-root", "shared environment root", &c.EnvironmentRoot},
		{"environment-cache", "local environment cache", &c.EnvironmentCache},
		{"environment-cache-bytes", "local environment cache bytes", &c.EnvironmentCacheBytes},
		{"file-cache-bytes", "file cache ceiling in bytes (0: automatic)", &c.FileCacheBytes},
		{"secret-root", "worker-local named secrets directory", &c.SecretRoot},
		{"gpu-telemetry-helper", "read-only GPU telemetry executable", &c.GPUTelemetryHelper},
		{"heartbeat", "worker check-in interval", &c.Heartbeat},
		{"device", "physical GPU selector", &c.Device},
		{"gpu", "GPU platform", &c.Detection.Platform},
		{"memory-mode", "GPU memory mode", &c.Detection.MemoryMode},
		{"memory-gb", "GPU memory budget", &c.Detection.MemoryGB},
		{"reserve-memory-gb", "discrete GPU memory reserve", &c.Detection.ReserveGB},
		{"reserve-host-memory-gb", "host RAM reserve", &c.ReserveHostMemoryGB},
		{"reserve-cpu-cores", "logical cores reserved for the owner", &c.CPUReserveCores},
		{"cpu-budget-cores", "host CPU allowance", &c.CPUBudgetCores},
		{"host-memory-budget-gb", "host RAM allowance", &c.HostMemoryBudgetGB},
		{"host-memory-budget-measured", "derive the RAM allowance from measurements", &c.HostMemoryBudgetMeasured},
		{"memory-ceiling-slack-gb", "extra GiB per RAM ceiling", &c.MemoryCeilingSlackGB},
		{"memory-swap-max-bytes", "swap allowance per ceiling", &c.MemorySwapMaxBytes},
		{"require-memory-ceilings", "require tested cgroup v2 ceilings", &c.RequireMemoryCeilings},
		{"daily-use", "wait for owner inactivity and safe power and heat", &c.DailyUse},
		{"laptop", "require external power", &c.Laptop},
		{"desktop", "daily-use desktop", &c.Desktop},
		{"enrollment", "enrolled worker", &c.Enrollment},
		{"log-retention", "completed log retention", &c.LogRetention},
		{"file-retention", "terminal job file retention", &c.FileRetention},
		{"file-store", "authoritative file store folder", &c.FileStore},
		{"file-store-bytes", "file store byte limit", &c.FileStoreBytes},
		{"file-store-production-reserve", "file store bytes reserved for production", &c.FileStoreProductionReserve},
		{"upload-spool-dir", "local upload spool", &c.UploadSpoolDir},
		{"upload-spool-bytes", "upload spool bytes (-1: measured free disk)", &c.UploadSpoolBytes},
		{"project-config", "project policy YAML", &c.ProjectConfig},
		{"host-config", "host policy YAML", &c.HostConfig},
		{"restart-grace", "queue restart recovery grace", &c.RestartGrace},
		{"production-infrastructure-retries", "infrastructure requeues per production job", &c.ProductionInfrastructureRetries},
		{"production-loss-timeout", "production quiet timeout", &c.ProductionLossTimeout},
		{"deadline-loss-timeout", "deadline quiet timeout", &c.DeadlineLossTimeout},
		{"experiment-loss-timeout", "experiment quiet timeout", &c.ExperimentLossTimeout},
		{"shared-authority", "shared-queue PostgreSQL authority DSN, without a password", &c.SharedAuthority},
		{"shared-authority-password-file", "private file holding the shared authority password", &c.SharedAuthorityPasswordFile},
	} {
		if f.Lookup(s.name) != nil {
			continue
		}
		switch p := s.value.(type) {
		case *string:
			f.StringVar(p, s.name, *p, s.usage)
		case *bool:
			f.BoolVar(p, s.name, *p, s.usage)
		case *int:
			f.IntVar(p, s.name, *p, s.usage)
		case *int64:
			f.Int64Var(p, s.name, *p, s.usage)
		case *float64:
			f.Float64Var(p, s.name, *p, s.usage)
		case *time.Duration:
			f.DurationVar(p, s.name, *p, s.usage)
		}
	}
}

// RetiredServiceFlags are flags of features removed under MY-69 that units
// written by earlier releases can still pass. Runtime commands accept and
// ignore them for one release; the installer drops them when it compares or
// rewrites a unit.
var RetiredServiceFlags = []string{"output-delivery-root"}

// BindRetiredServiceFlags accepts each retired flag and discards its value.
func BindRetiredServiceFlags(f *flag.FlagSet) {
	for _, name := range RetiredServiceFlags {
		if f.Lookup(name) == nil {
			f.String(name, "", "retired (MY-69); ignored")
		}
	}
}

// ServiceFlagValues renders saved settings in their flag spelling.
func (c ServiceConfig) ServiceFlagValues() map[string]string {
	f := flag.NewFlagSet("saved", flag.ContinueOnError)
	BindServiceFlags(f, &c)
	out := map[string]string{}
	f.VisitAll(func(v *flag.Flag) { out[v.Name] = v.Value.String() })
	return out
}

// NativeRootPaths accepts one operator grant per flag, without splitting paths.
// An explicit empty value clears all preceding grants for that flag.
type NativeRootPaths []string

func (p *NativeRootPaths) String() string {
	if p == nil || len(*p) == 0 {
		return ""
	}
	b, _ := json.Marshal(*p)
	return string(b)
}

func (p *NativeRootPaths) Get() any { return []string(*p) }

func (p *NativeRootPaths) Set(root string) error {
	if root == "" {
		*p = NativeRootPaths{}
		return nil
	}
	if !filepath.IsAbs(root) || strings.ContainsAny(root, "\x00\n\r*?[]~") {
		return errors.New("native roots must be absolute, nonempty, single-line paths without globs or tilde")
	}
	*p = append(*p, root)
	return nil
}

// ValidateInstall checks a planned or saved installation before the installer
// writes its unit, so a hand-edited config can't produce an unsafe service.
func (c ServiceConfig) ValidateInstall() error {
	if c.Role != "worker" && c.Role != "queue" {
		return errors.New("install requires worker or queue")
	}
	if c.Version < 0 || c.Version > 1 {
		return errors.New("unsupported installed config version")
	}
	if c.LocalDisableReceipts {
		return ErrLegacyLocalDisableReceipts
	}
	if _, err := deviceAllowance(c.Device); err != nil {
		return err
	}
	if err := ValidateDeviceSettings(c.MachineDevices); err != nil {
		return err
	}
	if err := c.validateWorkerSlice(); err != nil {
		return err
	}
	required := []string{c.Binary, c.Credentials, c.Service, c.Config, c.State}
	for i, p := range append(required, c.NAS, c.Checkpoints, c.ModelRoot, c.ModelCache, c.EnvironmentRoot, c.EnvironmentCache,
		c.SecretRoot, c.DB, c.UploadSpoolDir, c.FileStore, c.JoiningFile, c.EnvironmentFile) {
		if (p != "" || i < len(required)) && (!filepath.IsAbs(p) || strings.ContainsAny(p, "\x00\n\r")) {
			return errors.New("installed paths must be absolute and single-line")
		}
	}
	if c.Binary == "/usr/local/libexec/myce" || strings.HasPrefix(c.Binary, "/usr/local/libexec/myce/") {
		return errors.New("installer cannot write the protected root binary tree")
	}
	if strings.ContainsAny(c.Path, "\x00\n\r\"\\") {
		return errors.New("PATH cannot contain newlines, quotes or backslashes for service capture")
	}
	directives := []string{c.EnvironmentFile}
	if c.Role == "worker" {
		directives = append(directives, c.GPUEnvironmentFile())
	}
	for _, p := range directives {
		if c.Detection.OS == "linux" && (strings.ContainsAny(p, "'\"\\") || strings.IndexFunc(p, unicode.IsSpace) >= 0) {
			return errors.New("systemd directive paths cannot contain whitespace, quotes or backslashes")
		}
	}
	if u, err := url.Parse(c.Queue); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("queue must be an HTTP URL")
	}
	if c.Role == "queue" && c.NAS == "" {
		return errors.New("queue requires a NAS root")
	}
	if c.Role == "worker" && !validGPU(c.Detection.Platform) {
		return errors.New("worker GPU platform required")
	}
	if !validMemoryValue(c.ReserveHostMemoryGB) || !validMemoryValue(c.Detection.MemoryGB) || !validMemoryValue(c.Detection.ReserveGB) {
		return errors.New("memory sizes must be finite and nonnegative")
	}
	if c.Role == "queue" && (c.FileStoreBytes <= 0 || c.FileStoreProductionReserve < 0 || c.FileStoreProductionReserve > c.FileStoreBytes) {
		return errors.New("file store needs a positive size and a production share no larger than it")
	}
	if strings.ContainsAny(c.SharedAuthority, "\x00\n\r") || sharedQueueDSNHasPassword(c.SharedAuthority) {
		return errors.New("shared authority must be one line without a password")
	}
	_, err := MemoryCeilingConfig(c.HostMemoryBudgetGB, c.MemoryCeilingSlackGB, c.MemorySwapMaxBytes)
	return err
}
