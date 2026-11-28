package myce

import (
	"bytes"
	"encoding/json"
	"path"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"
)

// EnvironmentLockCoverage describes only frozen dependency metadata. It grants
// neither native build support nor application portability or production parity.
type EnvironmentLockCoverage struct {
	State             string            `json:"state"`
	Environment       string            `json:"environment,omitempty"`
	Targets           []ExecutionTarget `json:"targets"`
	UnmappedPlatforms bool              `json:"unmapped_platforms,omitempty"`
}

var (
	uvSupportedMarkers = regexp.MustCompile(`(?m)^supported-markers[ \t]*=[ \t]*(\[[^\]]*\])[ \t]*$`)
	uvPlatformMarker   = regexp.MustCompile(`^(sys_platform|platform_machine) == '([A-Za-z0-9_]+)'$`)
)

// platform_machine has OS-specific spellings. A Go architecture label or a
// spelling from another OS can name a platform that native uv will refuse.
var uvPlatformTargets = map[[2]string]ExecutionTarget{
	{"darwin", "arm64"}:  {OS: "darwin", Arch: "arm64"},
	{"darwin", "x86_64"}: {OS: "darwin", Arch: "amd64"},
	{"linux", "aarch64"}: {OS: "linux", Arch: "arm64"},
	{"linux", "x86_64"}:  {OS: "linux", Arch: "amd64"},
	{"win32", "AMD64"}:   {OS: "windows", Arch: "amd64"},
	{"win32", "ARM64"}:   {OS: "windows", Arch: "arm64"},
}

// Read the platform-only supported markers emitted by uv lock for explicit
// tool.uv.environments. Resolution markers partition dependencies and do not
// establish a coverage boundary. Leave other marker expressions to native uv.
func uvPortabilityCoverage(data []byte, platform string) EnvironmentLockCoverage {
	unknown := EnvironmentLockCoverage{State: "unknown: native frozen install required"}
	header, _, _ := bytes.Cut(data, []byte("\n["))
	matches := uvSupportedMarkers.FindAllSubmatch(header, 2)
	if len(matches) != 1 {
		return unknown
	}
	// uv emits double-quoted strings, optionally with a trailing array comma.
	array := matches[0][1]
	items := bytes.TrimSpace(array[1 : len(array)-1])
	items = bytes.TrimSuffix(items, []byte(","))
	var markers []string
	if json.Unmarshal(append(append([]byte{'['}, items...), ']'), &markers) != nil || len(markers) == 0 {
		return unknown
	}
	var targets []ExecutionTarget
	for _, marker := range markers {
		left, right, _ := strings.Cut(marker, " and ")
		a, b := uvPlatformMarker.FindStringSubmatch(left), uvPlatformMarker.FindStringSubmatch(right)
		if a == nil || b == nil || a[1] == b[1] {
			return unknown
		}
		if a[1] == "platform_machine" {
			a, b = b, a
		}
		target, ok := uvPlatformTargets[[2]string{a[2], b[2]}]
		if !ok {
			return unknown
		}
		target.Platform = platform
		targets = append(targets, target)
	}
	return EnvironmentLockCoverage{State: "declared: native frozen install required", Targets: targets}
}

func environmentInput(r EnvironmentRecipe, files map[string][]byte, name string) []byte {
	if b := r.Files[name]; len(b) > 0 {
		return b
	}
	if b := r.Files["extension/"+path.Join(path.Dir(r.LockFile), name)]; len(b) > 0 {
		return b
	}
	return files[path.Join(path.Dir(r.LockFile), name)]
}

// Select lock coverage for opt-in CPU discovery from each frozen member recipe.
func commandDiscoveryLockCoverage(r EnvironmentRecipe) EnvironmentLockCoverage {
	if (r.Backend == "uv" || r.Backend == "") && len(environmentInput(r, nil, "pyproject.toml")) > 0 {
		return uvPortabilityCoverage(environmentInput(r, nil, "uv.lock"), "cpu")
	}
	return environmentLockCoverage(r, nil, "cpu")
}

func environmentLockCoverage(r EnvironmentRecipe, files map[string][]byte, platform string) EnvironmentLockCoverage {
	out := EnvironmentLockCoverage{State: "unknown: native frozen install required", Targets: []ExecutionTarget{}}
	if r.Backend != "pixi" {
		if r.Binary != "" || len(r.Build) > 0 {
			out.State = "unknown: native build toolchain required"
		}
		return out
	}
	name := r.Environment
	if name == "" {
		name = "default"
	}
	out.Environment = safePortabilityID(name)
	data := environmentInput(r, files, "pixi.lock")
	if len(data) == 0 || len(environmentInput(r, files, "pixi.toml")) == 0 {
		out.State = "unknown: missing inputs"
		return out
	}
	var lock struct {
		Environments map[string]struct {
			Packages map[string][]any `yaml:"packages"`
		} `yaml:"environments"`
	}
	if yaml.Unmarshal(data, &lock) != nil {
		out.State = "unknown: invalid lock"
		return out
	}
	env, ok := lock.Environments[name]
	if !ok || env.Packages == nil {
		out.State = "unknown: selected lock environment missing"
		return out
	}
	out.State = "declared: native frozen install required"
	// Package-manager vocabulary, not a list of this installation's machines.
	for key := range env.Packages {
		target, ok := map[string]ExecutionTarget{
			"linux-64":      {"linux", "amd64", platform},
			"linux-aarch64": {"linux", "arm64", platform},
			"osx-64":        {"darwin", "amd64", platform},
			"osx-arm64":     {"darwin", "arm64", platform},
			"win-64":        {"windows", "amd64", platform},
		}[key]
		if !ok {
			out.UnmappedPlatforms = true
			continue
		}
		out.Targets = append(out.Targets, target)
	}
	slices.SortFunc(out.Targets, func(a, b ExecutionTarget) int { return strings.Compare(targetLabel(a), targetLabel(b)) })
	return out
}
