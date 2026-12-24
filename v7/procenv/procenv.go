// Package procenv builds the environment of every process Mycelium starts
// for work (spec §1 rule 1 and §3.6): a job's command, an extension's
// qualification check, and an environment's setup steps. Base is the one
// starting point for all of them; Attempt is the whole environment of one
// attempt, used both for its command and for the check that gates it, so
// the two cannot drift apart again (#2909).
//
// Everything starts from the allow-listed part of the worker's own
// environment, never the whole of it: a service may run inside a login
// session whose agent sockets and bus addresses are credentials. The fleet's
// own variables are removed last. The runner removes MYCE_TOKEN once more as
// a last guard.
package procenv

import (
	"cmp"
	"maps"
	"math"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"mycelium/v7/contract"
)

// gpuRuntimeVariables are driver and runtime settings an operator sets on
// the worker for accelerator libraries to load. Selectors among them are
// replaced by the runner's device binding for the attempt's own cards.
var gpuRuntimeVariables = strings.Fields(`LD_LIBRARY_PATH LIBRARY_PATH
	ZE_AFFINITY_MASK ZE_ENABLE_PCI_ID_DEVICE_ORDER ZE_FLAT_DEVICE_HIERARCHY ZE_ENABLE_VALIDATION_LAYER
	ZE_ENABLE_LOADER_DEBUG_TRACE ZE_DEBUG ONEAPI_DEVICE_SELECTOR ONEAPI_ROOT SYCL_DEVICE_FILTER
	SYCL_DEVICE_ALLOWLIST SYCL_PI_TRACE SYCL_UR_TRACE SYCL_CACHE_PERSISTENT SYCL_CACHE_DIR
	SYCL_ENABLE_DEFAULT_CONTEXTS SYCL_ENABLE_PCI_ID_DEVICE_ORDER CUDA_VISIBLE_DEVICES CUDA_DEVICE_ORDER
	CUDA_HOME CUDA_PATH CUDA_MODULE_LOADING`)

// networkVariables let dependency downloads work behind a proxy or a custom
// CA. A value holding "@" carries credentials and is dropped.
var networkVariables = strings.Fields(`HTTPS_PROXY https_proxy HTTP_PROXY http_proxy NO_PROXY no_proxy
	ALL_PROXY all_proxy SSL_CERT_FILE SSL_CERT_DIR REQUESTS_CA_BUNDLE CURL_CA_BUNDLE NODE_EXTRA_CA_CERTS`)

// threadVariables size the common thread pools (OpenMP, MKL, OpenBLAS,
// vecLib, NumExpr, Rayon, Go). Unset, each sizes itself to every core on
// the host and oversubscribes it.
var threadVariables = strings.Fields(`OMP_NUM_THREADS MKL_NUM_THREADS OPENBLAS_NUM_THREADS
	VECLIB_MAXIMUM_THREADS NUMEXPR_NUM_THREADS RAYON_NUM_THREADS GOMAXPROCS`)

// fleetVariables never reach a work process (MY-23).
var fleetVariables = []string{contract.EnvToken, contract.EnvQueue, contract.EnvJoin, contract.EnvDevSessionRoot}

// ProgressName is the file where the job reports
// progress (MYCE_PROGRESS_FILE).
const ProgressName = "progress.json"

// ProgressFile is MYCE_PROGRESS_FILE for an attempt.
func ProgressFile(d contract.AttemptDirs) string {
	dir := d.Root
	if runtime.GOOS == "windows" {
		dir = d.Tmp // the runner account cannot write beside the worker's log spool
	}
	return filepath.Join(dir, ProgressName)
}

// Base is the allow-listed part of the worker's environment, with every
// layer laid over it in order and the fleet's variables removed.
func Base(environ []string, layers ...map[string]string) map[string]string {
	env := map[string]string{}
	for _, entry := range environ {
		k, v, ok := strings.Cut(entry, "=")
		if runtime.GOOS == "windows" && strings.EqualFold(k, "PATH") {
			k = "PATH"
		}
		switch {
		case !ok || slices.Contains(fleetVariables, k):
		case slices.Contains(networkVariables, k):
			if !strings.Contains(v, "@") {
				env[k] = v
			}
		case slices.Contains(contract.JobBaseEnv, k), strings.HasPrefix(k, "LC_"), slices.Contains(gpuRuntimeVariables, k):
			env[k] = v
		}
	}
	for _, l := range layers {
		maps.Copy(env, l)
	}
	for _, k := range fleetVariables {
		delete(env, k)
	}
	return env
}

// Attempt is the environment of one attempt's processes: its command and
// the extension check that runs before it, which r6.77 ran as the job's own
// command with the same variables. run.env and the environment's activation
// layer over the worker's allow-list, then the MYCE_* job variables, which
// neither may override.
func Attempt(environ []string, l *contract.Launch, d contract.AttemptDirs, act contract.Activation, inputs map[string]string, devices []contract.Device, machine string) map[string]string {
	platform := l.Variant.Target.Platform
	if l.Variant.Cards == 0 {
		platform = "cpu"
	}
	if f := l.Variant.Form; f != nil && f.Kind == contract.FormGPU {
		platform = f.From // the program sees the GPU it was written for
	}
	charged := max(1, int(math.Ceil(l.Cores)))
	threads := cmp.Or(l.Threads, charged)
	cpus := strconv.Itoa(threads)
	selectors := make([]string, 0, len(devices))
	for _, dev := range devices {
		selectors = append(selectors, dev.Selector)
	}
	job := map[string]string{
		contract.EnvJobID:         l.Ref.Job,
		contract.EnvAttempt:       strconv.Itoa(l.Ref.Attempt),
		contract.EnvCheckpointDir: d.Checkpoint,
		contract.EnvPlatform:      platform,
		contract.EnvDevice:        deviceName(platform),
		contract.EnvDevices:       strings.Join(selectors, ","),
		contract.EnvGPUCount:      strconv.Itoa(len(devices)),
		contract.EnvMachine:       machine,
		contract.EnvCPUs:          cpus,
		contract.EnvScratch:       d.Scratch,
		contract.EnvProgressFile:  ProgressFile(d),
		"TMPDIR":                  d.Tmp,
		"TMP":                     d.Tmp,
		"TEMP":                    d.Tmp,
	}
	if l.WorkerData == contract.WorkerDataEphemeral {
		job["HOME"] = d.Tmp
		job["XDG_CACHE_HOME"] = filepath.Join(d.Tmp, "cache")
		job["XDG_CONFIG_HOME"] = filepath.Join(d.Tmp, "config")
		job["XDG_DATA_HOME"] = filepath.Join(d.Tmp, "data")
		job["XDG_STATE_HOME"] = filepath.Join(d.Tmp, "state")
		job["CUDA_CACHE_PATH"] = filepath.Join(d.Tmp, "cuda-cache")
		job["SYCL_CACHE_DIR"] = filepath.Join(d.Tmp, "sycl-cache")
	}
	if l.RetainEnvironment && act.View == nil {
		job["PYTHONDONTWRITEBYTECODE"] = "1"
	}
	if l.CheckpointPolicy == "local_files" {
		job[contract.EnvCheckpointProt] = contract.CheckpointProtocolFiles
	}
	if l.Interruption > 0 {
		job[contract.EnvInterruption] = strconv.FormatFloat(l.Interruption.Seconds(), 'f', -1, 64)
	}
	if l.MemoryLimit > 0 {
		job[contract.EnvMemoryLimit] = strconv.FormatUint(l.MemoryLimit, 10)
	}
	if act.Dir != "" {
		job[contract.EnvEnvironmentDir] = act.Dir
	}
	if x := l.Extension; x != nil {
		// r6.77's extension stage variables. MYCE_EXTENSION_DIR and the
		// extension's cache come with the activation (env.extensionCache);
		// without one, the main environment is the cache.
		job[contract.EnvExtensionName], job[contract.EnvExtensionVersion] = x.Name, x.Version
		job[contract.EnvWork] = ExtensionWork(x)
		job[contract.EnvExtensionCache] = cmp.Or(act.Env[contract.EnvExtensionCache], act.Dir)
		job["PYTHONDONTWRITEBYTECODE"] = "1"
	}
	for k, v := range inputs { // MYCE_INPUT_* and MYCE_MODEL_*; the runtime adds MYCE_SIDECAR_*
		job[k] = v
	}
	env := Base(environ, l.Env, act.Env, job)
	if own, locked := l.Env["LD_LIBRARY_PATH"], act.Env["LD_LIBRARY_PATH"]; own != "" && locked != "" {
		env["LD_LIBRARY_PATH"] = own + ":" + locked // what the job set itself comes first
	}
	// Reserve the name even without source. Windows treats environment names
	// case-insensitively, so remove alternate spellings before setting it.
	for k := range env {
		if strings.EqualFold(k, contract.EnvSourceDigest) {
			delete(env, k)
		}
	}
	if l.Source != nil {
		// The worker builds the attempt environment after staging succeeds.
		env[contract.EnvSourceDigest] = l.Source.SHA256
	}
	for _, k := range threadVariables {
		if _, set := env[k]; !set {
			env[k] = cpus
		}
	}
	// Threads beyond its charge run on cores it may have to give back. OpenMP
	// threads spin while they wait for each other, which on shared cores made
	// one program 17 times slower beside others. Asleep they cost nothing.
	if _, set := env["OMP_WAIT_POLICY"]; !set && threads > charged {
		env["OMP_WAIT_POLICY"] = "passive"
	}
	return env
}

// ExtensionWork is MYCE_WORK, and MYCE_CHECK_WORK in a check: the work an
// extension's baseline is keyed by.
func ExtensionWork(x *contract.Extension) string { return "extension:" + x.Name }

// deviceName is MYCE_DEVICE: the device string the job hands its framework.
// Cards are renumbered from zero in the job's own view.
func deviceName(platform string) string {
	switch platform {
	case "cuda":
		return "cuda:0"
	case "xpu":
		return "xpu:0"
	case "metal":
		return "mps"
	}
	return "cpu"
}
