package env

import (
	"bytes"
	"regexp"
	"slices"
	"strings"

	"github.com/pelletier/go-toml/v2"

	"mycelium/v7/contract"
)

var uvPlatformMarker = regexp.MustCompile(`^(sys_platform|platform_machine) == '([A-Za-z0-9_]+)'$`)

// platform_machine uses the values reported by Python on each OS.
var uvPlatformTargets = map[[2]string]contract.ExecutionTarget{
	{"darwin", "arm64"}:  {OS: "darwin", Arch: "arm64"},
	{"darwin", "x86_64"}: {OS: "darwin", Arch: "amd64"},
	{"linux", "aarch64"}: {OS: "linux", Arch: "arm64"},
	{"linux", "x86_64"}:  {OS: "linux", Arch: "amd64"},
	{"win32", "AMD64"}:   {OS: "windows", Arch: "amd64"},
	{"win32", "ARM64"}:   {OS: "windows", Arch: "arm64"},
}

// supported-markers is uv's coverage boundary from tool.uv.environments.
// resolution-markers only partition the solve. If any supported marker is
// outside the platform-only form, leave the entire decision to uv.
func uvLockTargets(lock []byte) []contract.ExecutionTarget {
	header, _, _ := bytes.Cut(lock, []byte("\n[[package]]"))
	var metadata struct {
		Version int
		Markers []string `toml:"supported-markers"`
	}
	if toml.Unmarshal(header, &metadata) != nil || metadata.Version != 1 {
		return nil
	}
	var targets []contract.ExecutionTarget
	for _, marker := range metadata.Markers {
		left, right, _ := strings.Cut(marker, " and ")
		a, b := uvPlatformMarker.FindStringSubmatch(left), uvPlatformMarker.FindStringSubmatch(right)
		if a == nil || b == nil || a[1] == b[1] {
			return nil
		}
		if a[1] == "platform_machine" {
			a, b = b, a
		}
		target, ok := uvPlatformTargets[[2]string{a[2], b[2]}]
		if !ok {
			return nil
		}
		if !slices.Contains(targets, target) {
			targets = append(targets, target)
		}
	}
	return targets
}
