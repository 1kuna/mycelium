package env

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

var authoredHash = regexp.MustCompile(`--hash=sha256:([a-fA-F0-9]{64})`)

// pinnedInstall is one requirements.txt installation into a clean venv.
type pinnedInstall struct {
	recipe  contract.EnvironmentRecipe
	dir     string // holds requirements.txt, the installer's working directory
	scratch string // worker-owned, on the wheel cache's volume
	python  string
	env     map[string]string
	cache   string // uv cache for the served wheels; empty keeps env's
	unsized uint64 // bytes to reserve for a wheel of unknown length
	logs    io.Writer
	run     func(env map[string]string, args ...string) error
	expect  func(bytes uint64) error // makes room for an install of this size; nil when nothing bounds it
}

// syncPinnedWheels installs registry pins from archives the worker keeps.
// uv downloads and unpacks all its wheels at once and discards every
// unfinished one when it stops, so a large install that keeps being
// interrupted can transfer its full size each time and retain nothing.
// Here uv still resolves, selects and installs. The worker's wheel broker
// downloads, and each archive survives the installer by digest.
//
// It reports false with no error when uv should install directly: for a
// source build, another registry, no room to keep the archives or a wheel
// the registry refused. The venv is still clean then.
func (c *Cache) syncPinnedWheels(ctx context.Context, req contract.EnvRequest, in pinnedInstall) (bool, error) {
	r := in.recipe
	raw := string(r.Files["requirements.txt"])
	// An attempt-owned cache is deleted with its attempt.
	if req.AttemptOnly || c.measurements != nil || len(r.Files) != 1 || !registryRequirements(raw, false) {
		return false, nil
	}
	direct := func(reason string) (bool, error) {
		fmt.Fprintf(in.logs, "environment %s: uv is installing directly: %s\n", short(r.Key), reason)
		return false, nil
	}
	planFile := filepath.Join(in.dir, wheelPlanFile)
	defer os.Remove(planFile)
	compile := []string{"pip", "compile", "--no-build", "--no-deps", "--python", in.python,
		"--format", wheelPlanFile, "-o", wheelPlanFile, "requirements.txt"}
	if r.PublicPackages {
		compile = append(compile, "--no-config")
	}
	if err := in.run(in.env, compile...); err != nil {
		if ctx.Err() != nil || !IsInstallerExit(err) {
			return false, err
		}
		return direct("the pins have no wheel-only plan")
	}
	plan, err := readPinnedPlan(in.dir, raw)
	if err != nil {
		return direct("the worker cannot verify every planned wheel")
	}
	if in.expect != nil {
		// uv's plan names the size of each wheel, which the pins did not.
		if err := in.expect(plan.installBytes()); err != nil && !errors.Is(err, files.ErrNoRoom) {
			return false, err
		}
	}
	wheels := cmp.Or(c.public, c)
	wheels.mu.Lock()
	wheels.inUse[r.Key]++ // keeps the record of which wheels this recipe used
	wheels.mu.Unlock()
	defer wheels.Release(r.Key)
	lock, server, err := wheels.serveWheels(ctx, in.scratch, r.Key, "", in.unsized, plan)
	if err != nil {
		return false, err
	}
	defer server.release()
	if err := os.WriteFile(planFile, lock, 0600); err != nil {
		return false, err
	}
	env := maps.Clone(in.env)
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		env[key] = strings.Trim(env[key]+",127.0.0.1", ",")
	}
	// The broker replies once a whole archive is verified, and it watches
	// the registry's progress itself.
	env["UV_HTTP_TIMEOUT"] = "86400"
	if in.cache != "" {
		env["UV_CACHE_DIR"] = in.cache
	}
	fmt.Fprintf(in.logs, "environment %s: installing verified wheels\n", short(r.Key))
	err = in.run(env, "pip", "sync", "--python", in.python, "--no-config", "--no-build", "--no-index", "--require-hashes", wheelPlanFile)
	if err == nil {
		return true, nil
	}
	if failure := server.close(); failure == nil || ctx.Err() != nil || !IsInstallerExit(err) {
		return false, err
	}
	return direct("the worker could not keep a wheel this install needs")
}

// installBytes estimates the room installing p takes on this machine: for each
// package, its largest wheel that could run here.
func (p wheelPlan) installBytes() uint64 {
	var archives uint64
	for _, pkg := range p.packages {
		var largest int64
		for _, candidate := range wheelCandidates(pkg) {
			artifact, _ := candidate.(map[string]any)
			address, _ := artifact["url"].(string)
			size, _ := artifact["size"].(int64)
			platforms := wheelPlatforms(address)
			if len(platforms) == 0 || slices.ContainsFunc(platforms, func(t contract.ExecutionTarget) bool {
				return t.OS == runtime.GOOS && (t.Arch == "" || t.Arch == runtime.GOARCH)
			}) {
				largest = max(largest, size)
			}
		}
		archives = contract.AddBytes(archives, uint64(largest))
	}
	return stagingForArchives(archives)
}

// readPinnedPlan parses uv's plan and drops every candidate the author's
// hashes exclude. uv compile reports hashes without enforcing them.
func readPinnedPlan(dir, requirements string) (wheelPlan, error) {
	plan, err := readWheelPlan(dir, false)
	if err != nil {
		return wheelPlan{}, err
	}
	pins := make(map[string][]string)
	for line := range requirementLines(requirements) {
		if match := pinnedRequirement.FindStringSubmatch(line); match != nil {
			name := normalizedPackage(match[1])
			for _, hash := range authoredHash.FindAllStringSubmatch(line, -1) {
				pins[name] = append(pins[name], strings.ToLower(hash[1]))
			}
		}
	}
	for _, pkg := range plan.packages {
		name := pkg["name"].(string) // checked by parseWheelPlan
		allowed := pins[normalizedPackage(name)]
		if len(allowed) == 0 {
			continue
		}
		kept := slices.DeleteFunc(slices.Clone(wheelCandidates(pkg)), func(candidate any) bool {
			wheel, err := reportedWheel(candidate)
			return err != nil || !slices.Contains(allowed, wheel.digest)
		})
		if len(kept) == 0 {
			return wheelPlan{}, fmt.Errorf("%w: no wheel of %s matches its pinned hash", contract.ErrPublicEnvironment, name)
		}
		if pkg["archive"] == nil {
			pkg["wheels"] = kept
		}
	}
	return plan, nil
}
