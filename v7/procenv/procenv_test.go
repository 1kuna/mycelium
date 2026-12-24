package procenv

import (
	"strings"
	"testing"

	"mycelium/v7/contract"
)

// Security invariant (MY-23): the job environment never holds the fleet's
// variables or a credentialed proxy from the worker, whatever run.env or
// the environment's activation say.
func TestJobEnvNeverCarriesFleetSecrets(t *testing.T) {
	environ := []string{
		"PATH=/usr/bin", "HOME=/home/w", "LC_ALL=C",
		"MYCE_TOKEN=fleet-secret", "MYCE_QUEUE=https://queue", "MYCE_JOINING_FILE=/etc/join",
		"HTTPS_PROXY=http://user:pass@proxy:3128", "ALL_PROXY=socks5://u@p", "HTTP_PROXY=http://proxy:3128",
		"SSH_AUTH_SOCK=/tmp/agent", "AWS_SECRET_ACCESS_KEY=x", "LD_LIBRARY_PATH=/opt/lib",
	}
	l := &contract.Launch{
		Ref:     contract.AttemptRef{Job: "j", Attempt: 2},
		Env:     map[string]string{"MYCE_TOKEN": "from-run-env", "MYCE_QUEUE": "q", "OMP_NUM_THREADS": "1", "TMPDIR": "/elsewhere"},
		Variant: contract.Variant{Target: contract.ExecutionTarget{Platform: "cuda"}, Cards: 2},
		Cores:   2.5, Resumable: true, MemoryLimit: 1 << 30,
		SharedInputs: map[string]contract.SharedInput{"corpus-v2": {}},
		Sidecars:     []contract.Sidecar{{Name: "db", Port: ptr(5432)}},
	}
	dirs := contract.AttemptDirs{Root: "/state/j-2", Work: "/state/j-2/work", Tmp: "/state/j-2/tmp", Checkpoint: "/state/j-2/checkpoint", Scratch: "/state/j-2/scratch"}
	act := contract.Activation{Env: map[string]string{"MYCE_JOINING_FILE": "x", "MYCE_DEV_SESSION_ROOT": "outer", "VIRTUAL_ENV": "/env"}, Dir: "/env"}
	l.CheckpointPolicy = "local_files"
	inputs := map[string]string{"MYCE_INPUT_CORPUS-V2": "/cache/trees/x"}
	l.Extension = &contract.Extension{Name: "stage", Version: "3"}
	devices := []contract.Device{{Selector: "2"}, {Selector: "5"}}
	env := Attempt(environ, l, dirs, act, inputs, devices, "node-a")
	for _, k := range []string{"MYCE_TOKEN", "MYCE_QUEUE", "MYCE_JOINING_FILE", "MYCE_DEV_SESSION_ROOT", "HTTPS_PROXY", "ALL_PROXY", "SSH_AUTH_SOCK", "AWS_SECRET_ACCESS_KEY"} {
		if v, ok := env[k]; ok {
			t.Errorf("%s=%q reached the job", k, v)
		}
	}
	for k, v := range env {
		if strings.Contains(v, "fleet-secret") || (strings.HasSuffix(strings.ToUpper(k), "_PROXY") && strings.Contains(v, "@")) {
			t.Errorf("%s=%q reached the job", k, v)
		}
	}
	want := map[string]string{
		"PATH": "/usr/bin", "LC_ALL": "C", "HTTP_PROXY": "http://proxy:3128", "LD_LIBRARY_PATH": "/opt/lib",
		"VIRTUAL_ENV": "/env", "MYCE_ENVIRONMENT_DIR": "/env",
		"MYCE_JOB_ID": "j", "MYCE_ATTEMPT": "2", "MYCE_CHECKPOINT_DIR": dirs.Checkpoint,
		"MYCE_CHECKPOINT_PROTOCOL": contract.CheckpointProtocolFiles, "MYCE_PLATFORM": "cuda", "MYCE_DEVICE": "cuda:0",
		"MYCE_GPU_COUNT": "2", "MYCE_MACHINE": "node-a", "MYCE_CPUS": "3", "MYCE_MEMORY_LIMIT_BYTES": "1073741824",
		"OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "3", "TMPDIR": dirs.Tmp, "MYCE_SCRATCH_DIR": dirs.Scratch,
		"MYCE_INPUT_CORPUS-V2": "/cache/trees/x", "TMP": dirs.Tmp, "TEMP": dirs.Tmp, "MYCE_DEVICES": "2,5",
		"MYCE_PROGRESS_FILE": "/state/j-2/progress.json",
		// r6.77's extension stage variables (#2909).
		"MYCE_EXTENSION_NAME": "stage", "MYCE_EXTENSION_VERSION": "3", "MYCE_WORK": "extension:stage",
		"MYCE_EXTENSION_CACHE": "/env", "PYTHONDONTWRITEBYTECODE": "1",
	}
	for k, v := range want {
		if env[k] != v {
			t.Errorf("%s=%q, want %q", k, env[k], v)
		}
	}
	// The job's own library folders stay ahead of its environment's.
	act.Env["LD_LIBRARY_PATH"], l.Env["LD_LIBRARY_PATH"] = "/env/lib:/opt/lib", "/own"
	if got := Attempt(environ, l, dirs, act, inputs, devices, "node-a")["LD_LIBRARY_PATH"]; got != "/own:/env/lib:/opt/lib" {
		t.Errorf("LD_LIBRARY_PATH=%q", got)
	}
}

// A program running in a form still sees the GPU it was written for.
func TestDerivedFormNamesTheProgramsOwnGPU(t *testing.T) {
	l := &contract.Launch{Variant: contract.Variant{Target: contract.ExecutionTarget{Platform: "metal"}, Cards: 1,
		Form: &contract.Form{Kind: contract.FormGPU, From: "xpu"}}}
	env := Attempt(nil, l, contract.AttemptDirs{}, contract.Activation{}, nil, nil, "")
	if env["MYCE_PLATFORM"] != "xpu" || env["MYCE_DEVICE"] != "xpu:0" {
		t.Errorf("platform %q, device %q", env["MYCE_PLATFORM"], env["MYCE_DEVICE"])
	}
}

func TestSourceDigestAbsentWithoutArchive(t *testing.T) {
	l := &contract.Launch{Env: map[string]string{contract.EnvSourceDigest: "authored"}}
	act := contract.Activation{Env: map[string]string{"myce_source_digest": "activation"}}
	for name := range Attempt(nil, l, contract.AttemptDirs{}, act, nil, nil, "") {
		if strings.EqualFold(name, contract.EnvSourceDigest) {
			t.Errorf("unexpected provenance variable %s without an archive", name)
		}
	}
}

func ptr[T any](v T) *T { return &v }
