package env

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"github.com/pelletier/go-toml/v2"
	"mycelium/v7/contract"
)

func isolatedImageKey(r contract.EnvironmentRecipe, project string) string {
	if project == "" || r.LockedWheels() || r.Backend != "" && r.Backend != "uv" ||
		r.LockFile == "" || len(r.Build) != 0 || r.Binary != "" || len(r.Assets) != 0 {
		return ""
	}
	r.PublicPackages = false
	return hash(struct{ Project, Recipe string }{project, "isolated-python-image-v1:" + RecipeKey(r)})
}

var fullCommit = regexp.MustCompile(`(?i)^[a-f0-9]{40}$`)
var localRequirement = regexp.MustCompile(`(?i)(?:(?:^|[\s=@])(?:[.]{0,2}[/\\]|~[/\\]|[a-z]:[/\\])|(?:^|[\s=@+])file:)`)
var requirementDirective = regexp.MustCompile(`^(?:-[rcef]|--(?:requirement|constraint|editable|find-links)(?:\s|=|$))`)
var sourceArchiveHash = regexp.MustCompile(`(?i)^sha256:[a-f0-9]{64}$`)
var requirementCommit = regexp.MustCompile(`(?i)@[a-f0-9]{40}(?:[#\s;]|$)`)

func localLockSource(r contract.EnvironmentRecipe) bool {
	for _, line := range strings.Split(string(r.Files["requirements.txt"]), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "#") {
			continue
		}
		if localRequirement.MatchString(line) || requirementDirective.MatchString(line) {
			return true
		}
		if fields := strings.Fields(line); len(fields) > 0 && !strings.HasPrefix(fields[0], "-") &&
			strings.ContainsAny(fields[0], "/\\") && !strings.Contains(fields[0], "://") {
			return true
		}
	}
	var lock struct {
		Packages []struct {
			Source map[string]string
		} `toml:"package"`
	}
	if toml.Unmarshal(r.Files["uv.lock"], &lock) == nil {
		for _, pkg := range lock.Packages {
			for kind, value := range pkg.Source {
				switch kind {
				case "editable", "virtual":
					if value != "." {
						return true
					}
				case "directory", "path":
					return true
				case "git", "url", "registry":
					u, err := url.Parse(value)
					if err != nil || u.Host == "" || u.Scheme == "file" {
						return true
					}
				}
			}
		}
	}
	return false
}

func validateImageRecipe(r contract.EnvironmentRecipe) error {
	if !publicPython.MatchString(r.Python) {
		return invalid("job_environment_invalid", "isolated Python builds require a Python version")
	}
	for name := range r.Files {
		if name != "uv.lock" && name != "pyproject.toml" && name != "requirements.txt" {
			return invalid("job_environment_invalid", "isolated Python builds require only their frozen lock and manifest")
		}
	}
	var lock struct {
		Packages []struct {
			Source map[string]string
			Sdist  *struct {
				Hash string
				URL  string
			}
		} `toml:"package"`
	}
	if b := r.Files["uv.lock"]; len(b) != 0 {
		if err := toml.Unmarshal(b, &lock); err != nil {
			return invalid("job_environment_invalid", "invalid frozen uv.lock")
		}
		for _, pkg := range lock.Packages {
			if raw := pkg.Source["git"]; raw != "" {
				u, err := url.Parse(raw)
				if err != nil || !fullCommit.MatchString(u.Fragment) {
					return invalid("job_environment_invalid", "VCS dependencies must pin a full commit")
				}
			}
			if sdist := pkg.Sdist; sdist != nil {
				u, err := url.Parse(sdist.URL)
				if err != nil || u.Host == "" || u.Scheme != "https" && u.Scheme != "http" || !sourceArchiveHash.MatchString(sdist.Hash) {
					return invalid("job_environment_invalid", "source archives require network URLs and SHA-256 hashes")
				}
			}
		}
	}
	for _, line := range strings.Split(string(r.Files["requirements.txt"]), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "#") && strings.Contains(line, "git+") && !requirementCommit.MatchString(line) {
			return invalid("job_environment_invalid", "VCS dependencies must pin a full commit")
		}
	}
	return nil
}

// buildIsolated uses the same per-key lease and atomic publication as a wheel
// image. The supervisor's plan and custody never sit in the writable subtree.
func (c *Cache) buildIsolated(ctx context.Context, req contract.EnvRequest, logs io.Writer) (_ marker, err error) {
	r := req.Recipe
	if err := validateImageRecipe(r); err != nil {
		return marker{}, invalidRecipe(err)
	}
	stage := filepath.Join(c.root, publicBuilds, r.Key)
	if err := c.cleanPublicBuild(ctx, stage); err != nil {
		return marker{}, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	work := filepath.Join(stage, "work")
	image := filepath.Join(work, "image")
	if err := os.MkdirAll(image, 0700); err != nil {
		return marker{}, err
	}
	for name, data := range r.Files {
		if err := os.WriteFile(filepath.Join(work, name), data, 0600); err != nil {
			return marker{}, err
		}
	}
	environ := buildEnv(work, work)
	environ["HOME"] = work
	environ["UV_PYTHON_INSTALL_DIR"] = filepath.Join(image, "python")
	environ["UV_PROJECT_ENVIRONMENT"] = filepath.Join(image, "venv")
	environ["UV_PYTHON_PREFERENCE"] = "only-managed"
	environ["UV_NO_CONFIG"] = "true"
	environ["GIT_CONFIG_NOSYSTEM"] = "1"
	environ["GIT_TERMINAL_PROMPT"] = "0"
	if runtime.GOOS == "darwin" {
		if out, err := exec.CommandContext(ctx, "/usr/bin/xcode-select", "-p").Output(); err == nil {
			dir := strings.TrimSpace(string(out))
			environ["DEVELOPER_DIR"] = dir
			environ["PATH"] = joinPath(filepath.Join(dir, "usr", "bin"), environ["PATH"])
		}
	}
	uv, err := c.tool(ctx, "uv", environ["PATH"])
	if err != nil {
		return marker{}, err
	}
	uv, err = filepath.EvalSymlinks(uv)
	if err != nil {
		return marker{}, err
	}
	tmp := environ["TMPDIR"]
	if err := os.Mkdir(tmp, 0700); err != nil {
		return marker{}, err
	}
	start := time.Now()
	m := marker{Key: r.Key, Backend: r.Backend, IsolatedBuild: true, WheelRecordsChecked: true,
		Activation: map[string]string{"PATH": "venv/bin", "VIRTUAL_ENV": "venv"}}
	run := func(args ...string) error {
		spec := contract.ProcessSpec{
			Ref: contract.AttemptRef{Job: "env-" + r.Key[:12]}, Dirs: contract.AttemptDirs{Root: stage, Work: work, Tmp: tmp, Scratch: tmp},
			Workdir: work, Command: append([]string{uv, "--no-progress"}, args...), Env: environ,
			IsolatedBuild: true, Network: true, ReadRoots: []string{uv}, OOMScoreAdj: req.OOMScoreAdj,
			Background: req.BackgroundRAM > 0, MemoryLimit: req.BackgroundRAM, Logs: io.Discard,
		}
		reading, err := c.runStep(ctx, spec, filepath.Join(stage, stepFile))
		m.PeakBytes = max(m.PeakBytes, reading.HighWater["ram"])
		m.CPUSeconds += reading.CPUSeconds
		return err
	}
	fmt.Fprintf(logs, "environment %s: building in isolation\n", short(r.Key))
	switch path.Base(r.LockFile) {
	case "uv.lock", "pyproject.toml":
		err = run("sync", "--frozen", "--no-dev", "--no-install-project", "--no-editable", "--python", r.Python)
	case "requirements.txt":
		err = run("venv", "--no-project", "--python", r.Python, environ["UV_PROJECT_ENVIRONMENT"])
		if err == nil {
			err = run("pip", "sync", "--python", filepath.Join(image, "venv", "bin", "python"), "requirements.txt")
		}
	}
	if err != nil {
		return marker{}, fmt.Errorf("isolated Python build: %w", err)
	}
	// Check names and file types before any privileged read of a build result.
	if err := validateIsolatedTree(ctx, image); err != nil {
		return marker{}, err
	}
	if err := checkWheelRecords(ctx, image, m); err != nil {
		return marker{}, fmt.Errorf("isolated Python image integrity: %w", err)
	}
	dst := c.envDir(r.Key)
	if err := relocatePython(ctx, image, image, dst, overwrite); err != nil {
		return marker{}, err
	}
	if c.sweep != nil {
		if err := c.sweep.Need(ctx, c.root, 0); err != nil {
			return marker{}, err
		}
	}
	if err := ctx.Err(); err != nil {
		return marker{}, err
	}
	m.Build, m.Bytes = time.Since(start), treeBytes(image)
	data, err := json.Marshal(m)
	if err != nil {
		return marker{}, err
	}
	if err := writeFile(filepath.Join(image, markerFile), data); err != nil {
		return marker{}, err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return marker{}, err
	}
	if err := os.Rename(image, dst); err != nil {
		return marker{}, err
	}
	c.recordBytes(r.Key, m.Bytes)
	return m, nil
}

func validateIsolatedTree(ctx context.Context, image string) error {
	resolvedRoot, err := filepath.EvalSymlinks(image)
	if err != nil {
		return err
	}
	return filepath.WalkDir(image, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.IsDir() || entry.Type().IsRegular() {
			if entry.Type().IsRegular() {
				if info, err := entry.Info(); err != nil {
					return err
				} else if !imageRegularFile(info) {
					return errors.New("isolated environment contains a hard link or privileged file")
				}
			}
			return nil
		}
		if name == image || entry.Type()&fs.ModeSymlink == 0 {
			return errors.New("isolated environment contains a special file")
		}
		original, err := os.Readlink(name)
		if err != nil {
			return err
		}
		target := original
		if !filepath.IsAbs(original) {
			target = filepath.Join(filepath.Dir(name), original)
		}
		fromRoot, err := filepath.Rel(image, target)
		if err == nil && !filepath.IsLocal(fromRoot) && filepath.IsAbs(original) {
			fromRoot, err = filepath.Rel(resolvedRoot, target)
			if err == nil && filepath.IsLocal(fromRoot) {
				target = filepath.Join(image, fromRoot)
			}
		}
		if err != nil || !filepath.IsLocal(fromRoot) {
			return errors.New("isolated environment contains a link outside its image")
		}
		resolved, err := filepath.EvalSymlinks(name)
		if err != nil {
			return errors.New("isolated environment contains an unresolved link")
		}
		fromRoot, err = filepath.Rel(resolvedRoot, resolved)
		if err != nil || !filepath.IsLocal(fromRoot) {
			return errors.New("isolated environment contains an indirect link outside its image")
		}
		if !filepath.IsAbs(original) {
			return nil
		}
		relative, err := filepath.Rel(filepath.Dir(name), target)
		if err != nil {
			return err
		}
		if err := os.Remove(name); err != nil {
			return err
		}
		return os.Symlink(relative, name)
	})
}
