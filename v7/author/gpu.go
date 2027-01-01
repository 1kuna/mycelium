package author

import (
	"fmt"
	"maps"
	"path"
	"regexp"
	"slices"
	"strings"

	"github.com/pelletier/go-toml/v2"
	"gopkg.in/yaml.v3"

	"mycelium/v7/contract"
)

// InferGPU is the internal value for a bare --gpu.
const InferGPU = "auto"

var gpuBackends = []string{"cuda", "metal", "xpu"}

func inferGPU(s *contract.Spec, name string, sources []string, native bool) error {
	declared := slices.Clone(s.Needs.Platform.Required)
	for _, target := range s.Targets {
		if target.Platform != "" {
			declared = append(declared, target.Platform)
		}
	}
	var builds []string
	for _, source := range sources {
		backend := compilers[strings.TrimPrefix(source, name)].platform
		if !slices.Contains(builds, backend) {
			builds = append(builds, backend)
		}
	}
	locked := lockGPU(s.Environment)
	var choices []string
	var routes []contract.ExecutionTarget
	for _, backend := range gpuBackends {
		if !allows(s.Needs.Platform, backend, false) ||
			len(s.Environment.Platforms) != 0 && !slices.Contains(s.Environment.Platforms, backend) ||
			native && !slices.Contains(builds, backend) {
			continue
		}
		targets := locked[backend]
		if len(locked) == 0 {
			targets = []contract.ExecutionTarget{{Platform: backend}}
		}
		targets = intersectTargets(s.Targets, targets)
		// Several builds or declared backends are alternatives. Finding
		// several runtimes in a lock alone doesn't tell us which one is used.
		if len(targets) > 0 && (native || slices.Contains(declared, backend) || len(locked) == 1) {
			choices = append(choices, backend)
			routes = append(routes, targets...)
		}
	}
	if len(choices) == 0 {
		found := "no backend in the project setup"
		if len(declared)+len(builds)+len(locked) != 0 {
			found = fmt.Sprintf("declared platforms %v, native builds %v, lock packages %v", declared, builds, slices.Sorted(maps.Keys(locked)))
		}
		return fmt.Errorf("--gpu could not identify a compatible backend (found %s). Use --gpu cuda, --gpu xpu or --gpu metal", found)
	}
	s.Needs.Platform = contract.Platform{Required: choices}
	if len(locked) > 0 {
		s.Targets = routes
	}
	return nil
}

var (
	cudaTorch  = regexp.MustCompile(`\+cu[0-9]{2,3}$`)
	gpuPackage = regexp.MustCompile(`^([a-zA-Z0-9_-]+)\s*==\s*([a-zA-Z0-9.+_-]+)`)
)

// A uv resolution marker constrains this package, not the entire workspace.
// Accept only the exact OS and architecture conjunction we can express.
func gpuPackageTarget(marker string) (contract.ExecutionTarget, bool) {
	var os, arch string
	for _, part := range strings.Split(marker, " and ") {
		key, value, ok := strings.Cut(part, " == ")
		if !ok {
			return contract.ExecutionTarget{}, false
		}
		switch {
		case key == "sys_platform" && os == "":
			os = strings.Trim(value, "'")
		case key == "platform_machine" && arch == "":
			arch = strings.Trim(value, "'")
		default:
			return contract.ExecutionTarget{}, false
		}
	}
	switch os + "/" + arch {
	case "linux/aarch64":
		return pixiPlatforms["linux-aarch64"], true
	case "linux/x86_64":
		return pixiPlatforms["linux-64"], true
	case "darwin/arm64":
		return pixiPlatforms["osx-arm64"], true
	case "darwin/x86_64":
		return pixiPlatforms["osx-64"], true
	}
	return contract.ExecutionTarget{}, false
}

func lockGPU(e contract.Environment) map[string][]contract.ExecutionTarget {
	found := map[string][]contract.ExecutionTarget{}
	pkg := func(name, version string, target contract.ExecutionTarget) {
		name = strings.ToLower(strings.ReplaceAll(name, "_", "-"))
		switch {
		case name == "torch" && cudaTorch.MatchString(version), name == "pytorch-cuda",
			strings.HasPrefix(name, "cupy-cuda"):
			target.Platform = "cuda"
		case name == "torch" && strings.HasSuffix(version, "+xpu"), name == "torch-xpu":
			target.Platform = "xpu"
		case name == "mlx-metal", name == "tensorflow-metal":
			if target.OS != "" && target.OS != "darwin" {
				return
			}
			target.OS, target.Platform = "darwin", "metal"
		default:
			return
		}
		if !slices.Contains(found[target.Platform], target) {
			found[target.Platform] = append(found[target.Platform], target)
		}
	}
	for _, file := range slices.Sorted(maps.Keys(e.Files)) {
		data := e.Files[file]
		switch {
		case file == "uv.lock" || file == "pylock.toml":
			var lock struct {
				Package, Packages []struct {
					Name, Version, Marker string
					ResolutionMarkers     []string `toml:"resolution-markers"`
				}
			}
			if toml.Unmarshal(data, &lock) == nil {
				for _, p := range append(lock.Package, lock.Packages...) {
					markers := p.ResolutionMarkers
					if p.Marker != "" {
						markers = append(markers, p.Marker)
					}
					if len(markers) == 0 {
						pkg(p.Name, p.Version, contract.ExecutionTarget{})
					}
					for _, marker := range markers {
						if target, ok := gpuPackageTarget(marker); ok {
							pkg(p.Name, p.Version, target)
						}
					}
				}
			}
		case file == "requirements.txt" || requirementsAlias(file):
			for line := range strings.SplitSeq(string(data), "\n") {
				line, _, _ = strings.Cut(line, "#")
				if strings.Contains(line, ";") {
					continue
				}
				if m := gpuPackage.FindStringSubmatch(strings.TrimSpace(line)); m != nil {
					pkg(m[1], m[2], contract.ExecutionTarget{})
				}
			}
		case file == "pixi.lock":
			var lock struct {
				Platforms    []struct{ Name, Subdir string }
				Environments map[string]struct {
					Packages map[string][]struct{ Conda, Pypi string }
				}
			}
			if yaml.Unmarshal(data, &lock) == nil {
				for _, platform := range slices.Sorted(maps.Keys(lock.Environments["default"].Packages)) {
					subdir := platform
					for _, p := range lock.Platforms {
						if p.Name == platform && p.Subdir != "" {
							subdir = p.Subdir
							break
						}
					}
					target, ok := pixiPlatforms[subdir]
					if !ok {
						continue
					}
					for _, p := range lock.Environments["default"].Packages[platform] {
						if m := condaPackage.FindStringSubmatch(path.Base(p.Conda)); m != nil {
							pkg(m[1], "", target)
						}
						if wheel, ok := strings.CutSuffix(path.Base(p.Pypi), ".whl"); ok {
							name, rest, _ := strings.Cut(wheel, "-")
							version, _, _ := strings.Cut(rest, "-")
							pkg(name, strings.ReplaceAll(strings.ToLower(version), "%2b", "+"), target)
						}
					}
				}
			}
		}
	}
	return found
}
