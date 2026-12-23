package env

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"

	"mycelium/v7/contract"
)

var authoredHash = regexp.MustCompile(`--hash=sha256:([a-fA-F0-9]{64})`)

// pythonInstall is one Python environment being installed at
// UV_PROJECT_ENVIRONMENT by whichever process supervisor runs uv.
type pythonInstall struct {
	dir     string // holds the lock, uv's working directory
	scratch string // worker-owned, on the wheel cache's volume
	env     map[string]string
	unsized uint64 // bytes to reserve for a wheel of unknown length; 0 when already reserved
	logs    io.Writer
	run     func(env map[string]string, args ...string) error
	wheels  *[]string // receives the digests of the installed archives
}

// installPython runs the frozen install for every kind of Python lock. The
// environment's launchers work from any directory.
func (c *Cache) installPython(ctx context.Context, req contract.EnvRequest, in pythonInstall) error {
	r := req.Recipe
	if err := validateUVLock(r.Files["uv.lock"]); err != nil {
		return err
	}
	venv := in.env["UV_PROJECT_ENVIRONMENT"]
	// uv sync keeps an environment that already matches, so every kind of
	// lock installs into this one.
	if err := in.run(in.env, "venv", "--relocatable", "--no-project", "--python", r.Python, venv); err != nil {
		return err
	}
	python := filepath.Join(venv, "bin", "python")
	if runtime.GOOS == "windows" {
		python = filepath.Join(venv, "Scripts", "python.exe")
	}
	switch path.Base(r.LockFile) {
	case wheelPlanFile:
		plan, err := readWheelPlan(in.dir, true)
		if err != nil {
			return invalidRecipe(invalid("job_environment_invalid", err.Error()))
		}
		wheelErr, err := c.syncWheels(ctx, req, in, python, plan)
		return cmp.Or(wheelErr, err)
	case "requirements.txt":
		installed, err := c.syncPinnedWheels(ctx, req, in, python)
		if err != nil || installed {
			return err
		}
		args := []string{"pip", "sync", "--python", python}
		if publicPythonRecipe(r) {
			args = append(args, "--only-binary", ":all:")
		}
		return in.run(in.env, append(args, "requirements.txt")...)
	}
	return in.run(in.env, "sync", "--frozen", "--no-dev", "--no-install-project", "--no-editable", "--python", r.Python)
}

// attemptOwned caches are deleted with their attempt, so they keep no wheels.
func (c *Cache) attemptOwned(req contract.EnvRequest) bool {
	return req.AttemptOnly || c.measurements != nil
}

// syncWheels installs exactly the plan's wheels. The worker's broker
// downloads and verifies each one, and is the only origin uv may use.
// wheelErr is a wheel the broker could not supply.
func (c *Cache) syncWheels(ctx context.Context, req contract.EnvRequest, in pythonInstall, python string, plan wheelPlan) (wheelErr, err error) {
	r := req.Recipe
	var recipe string // empty: keep no wheels
	if !c.attemptOwned(req) {
		recipe = r.Key
		wheels := cmp.Or(c.sharedWheels, c)
		wheels.mu.Lock()
		wheels.inUse[recipe]++ // keeps the record of which wheels this recipe used
		wheels.mu.Unlock()
		defer wheels.Release(recipe)
	}
	lock, server, err := c.serveWheels(ctx, in.scratch, recipe, r.WheelProject, in.unsized, plan)
	if err != nil {
		return nil, err
	}
	defer server.release()
	// fuse2fs built on libfuse 3 ignores truncation on open, which leaves the
	// tail of uv's longer plan behind. Replace the file instead.
	file := filepath.Join(in.dir, wheelPlanFile)
	if err := os.Remove(file); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	if err := os.WriteFile(file, lock, 0600); err != nil {
		return nil, err
	}
	env := maps.Clone(in.env)
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		env[key] = strings.Trim(env[key]+",127.0.0.1", ",")
	}
	// The broker replies once a whole archive is verified, and it watches
	// the registry's progress itself.
	env["UV_HTTP_TIMEOUT"] = "86400"
	fmt.Fprintf(in.logs, "environment %s: installing verified wheels\n", short(r.Key))
	err = in.run(env, "pip", "sync", "--python", python, "--no-build", "--no-index", "--require-hashes", wheelPlanFile)
	if err == nil && in.wheels != nil {
		*in.wheels = server.installed()
	}
	if err != nil && ctx.Err() == nil && IsInstallerExit(err) {
		wheelErr = server.close()
	}
	return wheelErr, err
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
func (c *Cache) syncPinnedWheels(ctx context.Context, req contract.EnvRequest, in pythonInstall, python string) (bool, error) {
	r := req.Recipe
	raw := string(r.Files["requirements.txt"])
	if c.attemptOwned(req) || len(r.Files) != 1 || !registryRequirements(raw, false) {
		return false, nil
	}
	direct := func(reason string) (bool, error) {
		fmt.Fprintf(in.logs, "environment %s: uv is installing directly: %s\n", short(r.Key), reason)
		return false, nil
	}
	defer os.Remove(filepath.Join(in.dir, wheelPlanFile))
	if err := in.run(in.env, "pip", "compile", "--no-build", "--no-deps", "--python", python,
		"--format", wheelPlanFile, "-o", wheelPlanFile, "requirements.txt"); err != nil {
		if ctx.Err() != nil || !IsInstallerExit(err) {
			return false, err
		}
		return direct("the pins have no wheel-only plan")
	}
	plan, err := readPinnedPlan(in.dir, raw)
	if err != nil {
		return direct("the worker cannot verify every planned wheel")
	}
	wheelErr, err := c.syncWheels(ctx, req, in, python, plan)
	if wheelErr != nil {
		return direct("the worker could not keep a wheel this install needs")
	}
	return err == nil, err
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
