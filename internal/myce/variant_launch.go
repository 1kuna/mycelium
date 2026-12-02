package myce

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"
)

// errExtensionUnavailable reports launch work the worker could not prepare
// (variant, source or setup); the queue requeues the attempt.
var errExtensionUnavailable = errors.New("variant unavailable")

func DefaultExtensionRoot() string {
	d, e := os.UserCacheDir()
	if e != nil {
		return ""
	}
	return filepath.Join(d, "myce", "extensions")
}

// variantCache is a variant's persistent per-machine directory ({cache}).
// Translated registrations keep the previous release's path, so data their
// commands downloaded there stays usable.
func variantCache(root string, s Spec, platform string) string {
	if name, version, ok := strings.Cut(s.Extension, "@"); ok && s.SourceBundle != nil {
		return filepath.Join(root, "cache", name, version, platform)
	}
	digest := variantDigest(s)
	return filepath.Join(root, "cache", s.Work, digest[:min(16, len(digest))], platform)
}

// variantSource is the folder {source} names in a staged attempt.
func variantSource(s Spec, work string) string {
	if s.SourceBundle != nil {
		return filepath.Join(work, ".myce-extension")
	}
	return work
}

// prepareVariantExecution lowers the selected variant into the attempt's
// command before staging. Source and cache placeholders expand once the
// attempt directory exists (bindVariantSource).
func (w Worker) prepareVariantExecution(j *Job) (map[string]string, error) {
	if !j.Spec.hasVariants() {
		return nil, nil
	}
	v := jobVariant(j, &w.Machine)
	if v == nil || j.Variant == nil || *j.Variant != v.Target {
		return nil, fmt.Errorf("%w: no variant matches this worker's target", errExtensionUnavailable)
	}
	args := slices.Clone(j.Spec.Args)
	if err := lowerVariant(&j.Spec, v); err != nil {
		return nil, fmt.Errorf("%w: %w", errExtensionUnavailable, err)
	}
	if err := validateEphemeralExecution(j.Spec); err != nil {
		return nil, reject("job_worker_data_unsupported", err)
	}
	j.Spec.Run.Command = append(j.Spec.Run.Command, args...)
	if r, ok := variantMainRecipe(v); ok {
		j.EnvironmentRecipes = map[string]EnvironmentRecipe{w.Machine.GPU: r}
	}
	env := map[string]string{"PYTHONDONTWRITEBYTECODE": "1", "MYCE_DEVICE": ExtensionDevice(w.Machine.GPU), "MYCE_PLATFORM": w.Machine.GPU, "MYCE_DEVICES": w.Machine.Device, "MYCE_WORK": j.Spec.workType()}
	if w.Machine.Device != "" || w.Machine.GPU == "cpu" {
		model, err := WithModelDevice(Model{}, w.Machine.GPU, w.Machine.Device)
		if err != nil {
			return nil, err
		}
		for k, v := range model.DeviceEnv {
			env[k] = v
		}
	}
	controls, err := w.deviceEnvironment()
	if err != nil {
		return nil, err
	}
	for k, v := range controls {
		env[k] = v
	}
	return env, nil
}

// bindVariantSource expands {source} and {cache} once the attempt's source
// is staged, and holds the cache's use lock until the attempt ends.
func (w Worker) bindVariantSource(j *Job, env map[string]string, work string, workdir *string) (func(), error) {
	if !j.Spec.hasVariants() {
		return nil, nil
	}
	source, err := filepath.Abs(variantSource(j.Spec, work))
	if err != nil {
		return nil, err
	}
	cache, err := filepath.Abs(variantCache(w.ExtensionRoot, j.Spec, w.Machine.GPU))
	if err != nil {
		return nil, err
	}
	release, err := lockVariantCache(cache, syscall.LOCK_SH)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", errExtensionUnavailable, err)
	}
	env["MYCE_SOURCE_DIR"], env["MYCE_CACHE_DIR"] = source, cache
	if j.Spec.SourceBundle != nil {
		// Translated registrations' commands still read the previous names.
		name, version, _ := strings.Cut(j.Spec.Extension, "@")
		env["MYCE_EXTENSION_DIR"], env["MYCE_EXTENSION_CACHE"] = source, cache
		env["MYCE_EXTENSION_NAME"], env["MYCE_EXTENSION_VERSION"] = name, version
	}
	env["PATH"] = filepath.Join(cache, "venv", "bin") + string(os.PathListSeparator) + filepath.Join(cache, "bin") + string(os.PathListSeparator) + os.Getenv("PATH")
	r := strings.NewReplacer("{source}", source, "{cache}", cache)
	expandExecutionReference(&j.Spec, r)
	*workdir = r.Replace(*workdir)
	return release, nil
}

// runVariantSetup runs the variant's setup once per machine, source and
// environment identity, before the first command that needs it.
func (w Worker) runVariantSetup(ctx context.Context, j *Job, env map[string]string) error {
	if !j.Spec.hasVariants() {
		return nil
	}
	v := j.Spec.variant(machineTarget(&w.Machine))
	if v == nil || len(v.Setup) == 0 {
		return nil
	}
	cache := env["MYCE_CACHE_DIR"]
	done := filepath.Join(cache, ".setup-"+setupKey(j.Spec, v, &w.Machine))
	if _, err := os.Stat(done); err == nil {
		return nil
	}
	if j.Spec.SourceBundle != nil && w.environmentCache != nil && w.environmentCache.ready(legacySetupKey(j.Spec, &w.Machine)) && legacySetupOutputKept(cache) {
		// The previous release already ran this registration's setup here,
		// and the disk sweep has not freed the cache it filled.
		return writeFileAtomic(done, nil)
	}
	f, err := os.OpenFile(filepath.Join(cache, "setup.lock"), os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return err
	}
	defer syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
	if _, err := os.Stat(done); err == nil {
		return nil
	}
	if err := checkLaunchGate(ctx); err != nil {
		return err
	}
	setupEnv := map[string]string{}
	for k, v := range env {
		setupEnv[k] = v
	}
	setup := expandArgs(v.Setup, strings.NewReplacer("{source}", env["MYCE_SOURCE_DIR"], "{cache}", cache))
	if r, ok := variantMainRecipe(v); ok && w.environmentCache != nil {
		root, release, err := w.environmentCache.Acquire(ctx, EnvironmentRecipe{Key: r.Key, readyOnly: true})
		if err != nil {
			return err
		}
		defer release()
		bindEnvironment(setupEnv, root)
		setup = expandArgs(setup, executionReplacer(env["MYCE_SOURCE_DIR"], root, v.Execution.Main.Environment, v.Target))
	}
	log, err := os.OpenFile(filepath.Join(cache, "setup.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer log.Close()
	if err := runRecordedCommand(ctx, setup, env["MYCE_SOURCE_DIR"], cleanExtensionEnv(setupEnv), log, commandScope{StateDir: cache, Clock: w.Clock}, "setup-state.json"); err != nil {
		return fmt.Errorf("%w: setup failed: %w", errExtensionUnavailable, err)
	}
	return writeFileAtomic(done, nil)
}

// lockVariantCache takes the cache's use lock: shared while an attempt runs,
// exclusive for removal by the disk sweep.
func lockVariantCache(dir string, op int) (func(), error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, "use.lock")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), op|syscall.LOCK_NB); err != nil {
		f.Close()
		return nil, errors.New("variant cache in use")
	}
	if op == syscall.LOCK_SH {
		now := workerNow(nil)
		_ = os.Chtimes(path, now, now) // The disk sweep frees least recently used caches first.
	}
	return func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); _ = f.Close() }, nil
}

// variantCacheCandidates lets the worker's one disk sweep free variant caches
// no attempt holds, least recently used first, and the previous release's
// installed extension library, which nothing reads any more.
func variantCacheCandidates(root string) func(context.Context) (diskBudgetCandidateSet, error) {
	return func(ctx context.Context) (diskBudgetCandidateSet, error) {
		var out []diskBudgetCandidate
		caches, _ := filepath.Glob(filepath.Join(root, "cache", "*", "*", "*"))
		for _, dir := range caches {
			info, err := os.Lstat(filepath.Join(dir, "use.lock"))
			if err != nil {
				info, err = os.Lstat(dir)
			}
			if err != nil {
				continue
			}
			out = append(out, diskBudgetCandidate{path: dir, used: info.ModTime(), tree: true, evict: func(ctx context.Context, _ diskCacheEviction) (bool, error) {
				release, err := lockVariantCache(dir, syscall.LOCK_EX)
				if err != nil {
					return false, nil
				}
				defer release()
				return true, errors.Join(ctx.Err(), removeOwnedTreeBelow(root, dir))
			}})
		}
		library, _ := filepath.Glob(filepath.Join(root, "library", "*", "*"))
		for _, dir := range library {
			info, err := os.Lstat(dir)
			if err != nil {
				continue
			}
			out = append(out, diskBudgetCandidate{path: dir, used: info.ModTime(), tree: true, evict: func(ctx context.Context, _ diskCacheEviction) (bool, error) {
				return true, errors.Join(ctx.Err(), removeOwnedTreeBelow(root, dir))
			}})
		}
		return diskBudgetCandidateSet{entries: out}, nil
	}
}

func cleanExtensionEnv(extra map[string]string) []string {
	env := jobBaseEnvironment()
	for k, v := range extra {
		env[k] = v
	}
	return environmentList(env)
}

func ExtensionDevice(platform string) string {
	return backendFor(platform).extensionDevice
}

// ExtensionFingerprint hashes the machine's hardware and driver identity. It
// keys learned memory and setup caches; a failed identity probe fails closed.
func ExtensionFingerprint(ctx context.Context, platform, device string) (string, error) {
	return extensionFingerprintFrom(ctx, platform, device, extensionIdentityProbe)
}

func extensionFingerprintFrom(ctx context.Context, platform, device string, identity func() MachineProbe) (string, error) {
	return extensionFingerprintWithInventory(ctx, platform, device, identity, nil)
}

func extensionFingerprintWithInventory(ctx context.Context, platform, device string, identity func() MachineProbe, inventory func(context.Context) ([]MachineDevice, error)) (string, error) {
	if backendFor(platform).cpu {
		device = ""
	}
	if !validGPU(platform) {
		return "", errors.New("invalid platform")
	}
	// The default fake runtime has always meant its single device. Canonical
	// machine inventory calls that same simulated component "0".
	if backendFor(platform).simulated && device == "" {
		device = "0"
	}
	probe := identity()
	data := []byte(runtime.GOOS + "/" + runtime.GOARCH + "/" + platform + "/" + device)
	operation := backendFor(platform).fingerprint
	if operation == nil {
		return "", errors.New("hardware/driver identity unavailable")
	}
	data, commands, err := operation(ctx, probe, device, data, inventory)
	if err != nil {
		return "", err
	}
	for _, args := range commands {
		b, err := probe.Command(ctx, args[0], args[1:]...)
		if err != nil {
			return "", errors.New("hardware/driver identity unavailable")
		}
		data = append(data, b...)
	}
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:]), nil
}

// Live MHz, topology order and idle counters are not CPU identity. Hash only
// stable implementation/feature fields, deduplicated across logical CPUs.
func cpuIdentity(facts []byte) string {
	fields := map[string]bool{}
	for _, line := range strings.Split(string(facts), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch strings.ToLower(strings.TrimSpace(key)) {
		case "vendor_id", "model name", "cpu family", "model", "stepping", "flags", "hardware", "cpu implementer", "cpu architecture", "cpu variant", "cpu part", "cpu revision", "features":
			fields[strings.TrimSpace(key)+":"+strings.TrimSpace(value)] = true
		}
	}
	values := make([]string, 0, len(fields))
	for value := range fields {
		values = append(values, value)
	}
	slices.Sort(values)
	return strings.Join(values, "\n")
}

var extensionIdentityProbe = localExtensionIdentityProbe

func localExtensionIdentityProbe() MachineProbe {
	p := LocalMachineProbe()
	p.Info = nil
	return p
}

// expandExecutionReference applies literal placeholder replacement to every
// member's argv, workdir and env.
func expandExecutionReference(s *Spec, r *strings.Replacer) {
	s.Run.Command = expandArgs(s.Run.Command, r)
	s.Run.Workdir = r.Replace(s.Run.Workdir)
	for k, v := range s.Run.Env {
		s.Run.Env[k] = r.Replace(v)
	}
	for i := range s.Run.Sidecars {
		side := &s.Run.Sidecars[i]
		side.Command = expandArgs(side.Command, r)
		side.Env = maps.Clone(side.Env)
		for k, v := range side.Env {
			side.Env[k] = r.Replace(v)
		}
	}
}

func workerNow(c Clock) time.Time {
	if c == nil {
		return RealClock{}.Now()
	}
	return c.Now()
}

// legacySetupOutputKept reports whether the cache still holds what the
// previous release's setup wrote. Eviction removes the whole cache, and with it
// this release's marker, so after a sweep both receipts stop counting and
// setup runs again. Only this release's own bookkeeping does not count.
func legacySetupOutputKept(cache string) bool {
	entries, err := os.ReadDir(cache)
	if err != nil {
		return false
	}
	for _, e := range entries {
		switch name := e.Name(); {
		case name == "use.lock", name == "setup.lock", name == "setup.log", name == "setup-state.json", strings.HasPrefix(name, ".setup-"):
		default:
			return true
		}
	}
	return false
}

// legacySetupKey is the previous release's setup receipt for a registration
// on this machine: its prepared key in the environment cache (one release).
func legacySetupKey(s Spec, m *Machine) string {
	return identityHash(struct {
		Digest      string
		Target      ExecutionTarget
		Fingerprint string
	}{s.VariantDigest, machineTarget(m), m.ExtensionFingerprint})
}
