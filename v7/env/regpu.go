package env

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"mycelium/v7/contract"
)

// A lock written for one maker's GPU names that maker's PyTorch build and
// runtime. Keep every version it chose, drop what belongs to the maker, and
// let uv resolve the same versions for the GPU that is here.

const regpuPins, regpuLock = "translate.in", "translate.txt"

var (
	// One maker's runtime, which its PyTorch build pulls in by itself.
	gpuRuntimePackage = regexp.MustCompile(`^(nvidia-(cu|n)[a-z0-9-]*|cuda-[a-z0-9-]+|intel-(cmplr|opencl|openmp|pti|sycl)[a-z0-9-]*|onemkl[a-z0-9-]*|dpcpp[a-z0-9-]*|impi[a-z0-9-]*|oneccl[a-z0-9-]*|mkl|tbb|tcmlib|umf|(pytorch-)?triton(-xpu)?)$`)
	torchPackage      = regexp.MustCompile(`^torch(audio|vision|codec|text|data)?$`)
	requirementName   = regexp.MustCompile(`^([a-zA-Z0-9][a-zA-Z0-9._-]*)(\[[^\]]*\])?\s*(==|@)\s*(\S+)\s*(;.*)?$`)
	requirementHashes = regexp.MustCompile(`(?:[ \t]+--hash(?:=|[ \t]+)[a-zA-Z0-9]+:[a-fA-F0-9]+)+$`)
	torchWheelURL     = regexp.MustCompile(`^https://download(-r2)?\.pytorch\.org/whl/.*/[a-zA-Z0-9_]+-([0-9][^-/]*)-[^/]+\.whl`)
	makerExtensions   = map[string]string{"intel-extension-for-pytorch": "Intel's own PyTorch extension", "oneccl-bind-pt": "Intel's own multi-GPU library",
		"flash-attn": "compiled NVIDIA kernels", "mamba-ssm": "compiled NVIDIA kernels", "tensorrt": "NVIDIA's own inference engine", "nvidia-dali-cuda": "NVIDIA's own data loader",
		"mlx": "Apple's own machine learning library", "coremltools": "Apple's own model format"}
)

// usesTorch reports whether a recipe is a Python environment with a pinned
// PyTorch, the only programs the translation covers.
func usesTorch(r *contract.EnvironmentRecipe) bool {
	if r == nil || r.Backend != "" && r.Backend != "uv" || len(r.Build) > 0 {
		return false
	}
	if lock := r.Files["uv.lock"]; lock != nil {
		return uvTorch.Match(lock)
	}
	for line := range requirementLines(string(r.Files["requirements.txt"])) {
		if m := requirementName.FindStringSubmatch(withoutHashes(line)); m != nil && normalizedPackage(m[1]) == "torch" {
			return true
		}
	}
	return false
}

var uvTorch = regexp.MustCompile(`(?m)^name = "torch"\r?$`)

var (
	uvSupported = regexp.MustCompile(`(?ms)^supported-markers = \[(.*?)^\]`)
	quoted      = regexp.MustCompile(`"([^"]*)"`)
)

// everySystem lifts the limit a uv.lock made for some systems puts on every
// package, and keeps the conditions the program's own packages set.
func everySystem(raw string, lock []byte) string {
	var supported []string
	if m := uvSupported.FindSubmatch(lock); m != nil {
		for _, marker := range quoted.FindAllSubmatch(m[1], -1) {
			supported = append(supported, string(marker[1]))
		}
	}
	if len(supported) == 0 {
		return raw
	}
	slices.Sort(supported)
	lines := strings.Split(raw, "\n")
	for i, line := range lines {
		pin, marker, _ := strings.Cut(line, " ; ")
		covers := strings.Split(marker, ") or (")
		if len(covers) > 1 {
			covers[0] = strings.TrimPrefix(covers[0], "(")
			covers[len(covers)-1] = strings.TrimSuffix(covers[len(covers)-1], ")")
		}
		slices.Sort(covers)
		if slices.Equal(covers, supported) {
			lines[i] = pin
		}
	}
	return strings.Join(lines, "\n")
}

func withoutHashes(line string) string {
	return requirementHashes.ReplaceAllString(line, "")
}

// translatedPins rewrites exact requirements without one maker's builds.
func translatedPins(raw string) (string, error) {
	var out []string
	torch := map[string]string{}
	for line := range requirementLines(raw) {
		line = withoutHashes(line)
		if strings.HasPrefix(line, "-") {
			continue // the indexes serve the maker's builds; the target names its own
		}
		m := requirementName.FindStringSubmatch(line)
		if m == nil {
			out = append(out, line)
			continue
		}
		name, version := normalizedPackage(m[1]), m[4]
		if why := makerExtensions[name]; why != "" {
			return "", fmt.Errorf("it needs %s (%s)", m[1], why)
		}
		if gpuRuntimePackage.MatchString(name) {
			continue
		}
		if m[3] == "@" {
			wheel := torchWheelURL.FindStringSubmatch(version)
			if wheel == nil {
				out = append(out, line)
				continue
			}
			version = strings.ReplaceAll(wheel[2], "%2B", "+")
		}
		version, local, _ := strings.Cut(version, "+")
		if torchPackage.MatchString(name) {
			// One version for every system. A build for a real GPU speaks for
			// the program; the plain or CPU one is often for another machine.
			if torch[name] == "" || local != "" && local != "cpu" {
				torch[name] = m[1] + m[2] + "==" + version
			}
			continue
		}
		if local != "" {
			version += "+" + local // someone's own build: keep it exact, or fail to find it
		}
		out = append(out, strings.TrimSpace(m[1]+m[2]+"=="+version+" "+m[5]))
	}
	if torch["torch"] == "" {
		return "", errors.New("its lock does not pin PyTorch")
	}
	for _, line := range torch {
		out = append(out, line)
	}
	slices.Sort(out)
	return strings.Join(slices.Compact(out), "\n") + "\n", nil
}

var errNoResolution = errors.New("no version of a package fits")

// noResolution tells uv's verdict on the packages from a failure to reach them.
func noResolution(output []byte) bool {
	s := string(output)
	return strings.Contains(s, "No solution found") || strings.Contains(s, "Failed to build") || strings.Contains(s, "has no wheels") || strings.Contains(s, "no source distribution")
}

const torchIndex = "https://download.pytorch.org/whl/"

// torchIndexes are the places to look for a platform's PyTorch build, in
// order. NVIDIA on Arm has no single one: older releases are only on the
// index of the CUDA version they were built with.
func torchIndexes(platform string) []string {
	switch platform {
	case "xpu":
		return []string{torchIndex + "xpu"}
	case "cuda":
		return []string{"", torchIndex + "cu132", torchIndex + "cu130", torchIndex + "cu129", torchIndex + "cu128", torchIndex + "cu126"}
	}
	return []string{""}
}

// retarget replaces r's files with a lock for r.Platform on this machine.
// run executes uv in dir. A lock no resolution satisfies is a form_refused
// cause: the program can't run on this GPU, and no other machine is at fault.
func retarget(ctx context.Context, r *contract.EnvironmentRecipe, dir string, logs io.Writer, run func(args ...string) error) error {
	raw := string(r.Files["requirements.txt"])
	if r.Files["uv.lock"] != nil {
		if err := run("export", "--frozen", "--no-dev", "--no-emit-project", "--no-hashes", "--no-annotate", "--no-header", "--python", r.Python, "-o", regpuPins); err != nil {
			return err
		}
		b, err := os.ReadFile(filepath.Join(dir, regpuPins))
		if err != nil {
			return err
		}
		raw = everySystem(string(b), r.Files["uv.lock"])
		for name := range r.Files { // uv must not read the project's own indexes and sources again
			if err := os.Remove(filepath.Join(dir, filepath.FromSlash(name))); err != nil {
				return err
			}
		}
	}
	pins, err := translatedPins(raw)
	if err != nil {
		return formRefused(err.Error())
	}
	if r.Platform == "xpu" {
		pins += "triton-xpu>=0.dev0\n" // allows its pre-releases; PyTorch names the version
	}
	if err := os.WriteFile(filepath.Join(dir, regpuPins), []byte(pins), 0o600); err != nil {
		return err
	}
	for _, index := range torchIndexes(r.Platform) {
		args := []string{"pip", "compile", regpuPins, "-o", regpuLock, "--no-header", "--no-annotate", "--generate-hashes", "--no-config",
			"--python-version", r.Python, "--index-strategy", "unsafe-best-match", "--upgrade"}
		if index != "" {
			args = append(args, "--extra-index-url", index)
		}
		if r.Platform == "xpu" {
			args = append(args, "--prerelease", "if-necessary-or-explicit")
		}
		if err = run(args...); err != nil {
			if !errors.Is(err, errNoResolution) {
				return err // an outage or a broken tool says nothing about the program
			}
			continue
		}
		b, readErr := os.ReadFile(filepath.Join(dir, regpuLock))
		if readErr != nil {
			return readErr
		}
		lock := string(b)
		if r.Platform == "cuda" && !strings.Contains(lock, "\nnvidia-") && !strings.HasPrefix(lock, "nvidia-") {
			continue // a CPU-only build
		}
		if index != "" {
			lock = "--extra-index-url " + index + "\n" + lock
		}
		fmt.Fprintf(logs, "environment: rebuilt the lock for %s with the same versions\n", r.Platform)
		r.LockFile, r.Files = path.Join(path.Dir(r.LockFile), "requirements.txt"), map[string][]byte{"requirements.txt": []byte(lock)}
		return os.WriteFile(filepath.Join(dir, "requirements.txt"), []byte(lock), 0o600)
	}
	return formRefused(fmt.Sprintf("its packages have no build for %s on %s/%s", platformName(r.Platform), runtime.GOOS, runtime.GOARCH))
}

func platformName(platform string) string {
	switch platform {
	case "cuda":
		return "NVIDIA"
	case "xpu":
		return "Intel"
	case "metal":
		return "Apple"
	}
	return platform
}

func formRefused(why string) error {
	return &contract.CauseError{Cause: contract.Cause{Operation: "form", Class: "form", Code: contract.CauseFormRefused, Reason: why}}
}
