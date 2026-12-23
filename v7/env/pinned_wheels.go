package env

import (
	"archive/zip"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

var authoredHash = regexp.MustCompile(`--hash=sha256:([a-fA-F0-9]{64})`)

// pinnedInstall is one installation of pinned wheels into a clean venv.
type pinnedInstall struct {
	recipe  contract.EnvironmentRecipe
	dir     string // holds the lock file, the installer's working directory
	scratch string // worker-owned, on the wheel cache's volume
	python  string
	env     map[string]string
	cache   string // uv cache for the served wheels; empty keeps env's
	unsized uint64 // bytes to reserve for a wheel of unknown length
	logs    io.Writer
	run     func(env map[string]string, args ...string) error
	admit   func(archive *os.File, size int64) error // reserves what a verified archive unpacks to before uv gets it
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
// the registry refused. The venv is still clean then. With admit, a machine
// with no room is an error instead.
func (c *Cache) syncPinnedWheels(ctx context.Context, req contract.EnvRequest, in pinnedInstall) (bool, error) {
	r := in.recipe
	raw := string(r.Files["requirements.txt"])
	locked := in.admit != nil && len(r.Files["uv.lock"]) != 0
	if !c.keepsWheels(req) || !locked && (len(r.Files) != 1 || !registryRequirements(raw, false)) {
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
	if locked {
		compile = []string{"export", "--offline", "--frozen", "--no-dev", "--no-emit-project", "--format", wheelPlanFile, "-o", wheelPlanFile}
	} else if r.PublicPackages {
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
	wheels := cmp.Or(c.public, c.sharedWheels, c)
	wheels.mu.Lock()
	wheels.inUse[r.Key]++ // keeps the record of which wheels this recipe used
	wheels.mu.Unlock()
	defer wheels.Release(r.Key)
	fetch := ctx
	if in.admit == nil || req.Spare() {
		// Retaining an archive is work ahead of need. It must not evict
		// what waiting jobs read.
		fetch = files.WithBackground(ctx)
	}
	lock, server, err := wheels.serveWheels(fetch, in.scratch, r.Key, "", in.unsized, plan, in.admit)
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
	sync := []string{"pip", "sync", "--python", in.python, "--no-config", "--no-build", "--no-index", "--require-hashes", wheelPlanFile}
	if locked {
		// A lock can name packages with no wheel for this machine.
		if err := in.run(env, append(sync, "--dry-run")...); err != nil {
			if ctx.Err() != nil || !IsInstallerExit(err) {
				return false, err
			}
			return direct("a locked package has no wheel for this machine")
		}
	}
	fmt.Fprintf(in.logs, "environment %s: installing verified wheels\n", short(r.Key))
	err = in.run(env, sync...)
	if err == nil {
		return true, nil
	}
	failure := server.close()
	if in.admit != nil && errors.Is(failure, files.ErrNoRoom) {
		return false, failure
	}
	if failure == nil || ctx.Err() != nil || !IsInstallerExit(err) {
		return false, err
	}
	return direct("the worker could not keep a wheel this install needs")
}

// keepsWheels is false for an attempt-owned cache, which is deleted with its
// attempt.
func (c *Cache) keepsWheels(req contract.EnvRequest) bool {
	return !req.AttemptOnly && c.measurements == nil
}

// unpackedBytes is the most disk uv can take to install a wheel: the archive,
// which uv saves first if it can't unpack the stream, and every file in it
// with allocation and metadata overhead.
func unpackedBytes(archive *os.File, size int64) (uint64, error) {
	wheel, err := zip.NewReader(archive, size)
	if err != nil {
		return 0, err
	}
	total := uint64(size)
	for _, file := range wheel.File {
		total = contract.AddBytes(total, allocationBytes(file.UncompressedSize64))
	}
	return total, nil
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
