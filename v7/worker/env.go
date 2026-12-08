package worker

import (
	"math"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"mycelium/v7/contract"
)

// The job environment (spec §1 rule 1 and §3.6). It starts from the
// allow-listed part of the worker's own environment, never the whole of it:
// a service may run inside a login session whose agent sockets and bus
// addresses are credentials. Then run.env, the environment's activation and
// the MYCE_* job variables layer on top, and the fleet's own variables are
// removed again. The runner removes MYCE_TOKEN once more as a last guard.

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

// fleetVariables never reach a job (MY-23).
var fleetVariables = []string{contract.EnvToken, contract.EnvQueue, contract.EnvJoin}

// progressFile is where a job reports its progress (MYCE_PROGRESS_FILE).
func progressFile(d contract.AttemptDirs) string { return filepath.Join(d.Root, "progress.json") }

// baseEnv keeps the allow-listed part of the worker's environment.
func baseEnv(environ []string) map[string]string {
	env := map[string]string{}
	for _, entry := range environ {
		k, v, ok := strings.Cut(entry, "=")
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
	return env
}

// jobEnv is the final environment of one attempt's command.
func jobEnv(environ []string, l *contract.Launch, d contract.AttemptDirs, act contract.Activation, devices []contract.Device, machine string) map[string]string {
	env := baseEnv(environ)
	for k, v := range l.Env {
		env[k] = v
	}
	for k, v := range act.Env {
		env[k] = v
	}
	platform := l.Variant.Target.Platform
	if l.Variant.Cards == 0 {
		platform = "cpu"
	}
	cpus := strconv.Itoa(max(1, int(math.Ceil(l.Cores))))
	job := map[string]string{
		contract.EnvJobID:         l.Ref.Job,
		contract.EnvAttempt:       strconv.Itoa(l.Ref.Attempt),
		contract.EnvCheckpointDir: d.Checkpoint,
		contract.EnvPlatform:      platform,
		contract.EnvDevice:        deviceName(platform),
		contract.EnvGPUCount:      strconv.Itoa(len(devices)),
		contract.EnvMachine:       machine,
		contract.EnvCPUs:          cpus,
		contract.EnvScratch:       d.Scratch,
		contract.EnvProgressFile:  progressFile(d),
		"TMPDIR":                  d.Tmp,
	}
	if l.Resumable {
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
	for name := range l.SharedInputs {
		job[contract.EnvInputPrefix+envName(name)] = inputBinding(d.Work, "inputs", name)
	}
	for name := range l.Models {
		job[contract.EnvModelPrefix+envName(name)] = inputBinding(d.Work, "models", name)
	}
	for _, s := range l.Sidecars {
		if s.Port != nil {
			job[contract.EnvSidecarPrefix+envName(s.Name)+"_PORT"] = strconv.Itoa(*s.Port)
		}
	}
	for k, v := range job {
		env[k] = v
	}
	for _, k := range threadVariables {
		if _, set := env[k]; !set {
			env[k] = cpus
		}
	}
	for _, k := range fleetVariables {
		delete(env, k)
	}
	return env
}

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

func envName(name string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z':
			return r - 'a' + 'A'
		case r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			return r
		}
		return '_'
	}, name)
}
