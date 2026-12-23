package env

import (
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	"mycelium/v7/procenv"

	"github.com/pelletier/go-toml/v2"
)

var (
	fullCommit         = regexp.MustCompile(`(?i)^[a-f0-9]{40}$`)
	requirementsDirect = regexp.MustCompile(`^(?:[a-zA-Z0-9][a-zA-Z0-9._-]*(?:\[[a-zA-Z0-9,._-]+\])?\s*@\s*)?(\S+?)(?:\s*;[^@/\\]*?)?((?:\s+--hash=sha256:[a-fA-F0-9]{64})*)$`)
)

// PrivateInstallReason says why an attempt installs this recipe into its
// own folder instead of using a reusable image. It is empty when the recipe
// has an image.
func PrivateInstallReason(r *contract.EnvironmentRecipe) string {
	switch {
	case r == nil || r.IsolatedImage():
		return ""
	case r.PythonLock() && r.ImageKey == "":
		return "installing the environment for this attempt only: a reusable image needs every package at an exact version, with a SHA-256 hash if it comes from outside PyPI and PyTorch"
	case r.PythonLock():
		return "installing the environment for this attempt only: this worker cannot build environment images"
	}
	return "installing the environment for this attempt only: environment images need a Python lock"
}

// imageKey names a Python recipe's image. A version range or a branch means
// whatever it resolves to today, so each attempt installs it. Only a lock whose every package is
// a hashed wheel from a public registry is shared between projects.
func imageKey(r contract.EnvironmentRecipe, project string) string {
	if !r.PythonLock() || path.Base(r.LockFile) == "requirements.txt" && !frozenRequirements(string(r.Files["requirements.txt"])) ||
		path.Base(r.LockFile) == "uv.lock" && !frozenUVLock(r.Files["uv.lock"]) {
		return ""
	}
	if publicPythonRecipe(r) {
		project = ""
	}
	return hash(struct{ Project, Recipe string }{project, "python-image-v4:" + RecipeKey(r)})
}

// The queue compiles every live job's recipes on each plan; parsing the same
// lock file each time held its decisions for seconds. The selection depends
// only on the recipe and project.
type isolatedSelection struct {
	key      string
	estimate uint64
	targets  map[contract.ExecutionTarget]uint64
}

var (
	isolatedMu    sync.Mutex
	isolatedCache = map[string]isolatedSelection{}
)

func selectIsolatedRecipe(r *contract.EnvironmentRecipe, project string) {
	raw, err := json.Marshal(struct {
		R       *contract.EnvironmentRecipe
		Project string
	}{r, project})
	if err != nil {
		selectIsolatedRecipeUncached(r, project)
		return
	}
	sum := sha256.Sum256(raw)
	id := string(sum[:])
	isolatedMu.Lock()
	s, ok := isolatedCache[id]
	isolatedMu.Unlock()
	if !ok {
		c := *r
		selectIsolatedRecipeUncached(&c, project)
		s = isolatedSelection{c.ImageKey, c.StagingEstimate, c.TargetStaging}
		isolatedMu.Lock()
		if len(isolatedCache) >= 4096 {
			clear(isolatedCache)
		}
		isolatedCache[id] = s
		isolatedMu.Unlock()
	}
	r.ImageKey, r.StagingEstimate, r.TargetStaging = s.key, s.estimate, s.targets
}

func selectIsolatedRecipeUncached(r *contract.EnvironmentRecipe, project string) {
	r.ImageKey = imageKey(*r, project)
	if r.ImageKey == "" {
		return
	}
	var lock uvImageLock
	if toml.Unmarshal(r.Files["uv.lock"], &lock) != nil {
		return
	}
	all, targets := uvLockStaging(lock)
	if all != 0 {
		r.StagingEstimate, r.TargetStaging = all, targets
	}
}

var uvStagingTargets = [...]contract.ExecutionTarget{
	{OS: "darwin", Arch: "arm64"}, {OS: "darwin", Arch: "amd64"},
	{OS: "linux", Arch: "arm64"}, {OS: "linux", Arch: "amd64"},
	{OS: "windows", Arch: "arm64"}, {OS: "windows", Arch: "amd64"},
}

func uvLockStaging(lock uvImageLock) (uint64, map[contract.ExecutionTarget]uint64) {
	var all uint64
	var archives [len(uvStagingTargets)]uint64
	add := func(a uvImageArtifact, platforms []contract.ExecutionTarget) {
		if a.Size <= 0 {
			return
		}
		size := uint64(a.Size)
		all = contract.AddBytes(all, size)
		for i, target := range uvStagingTargets {
			if len(platforms) == 0 || slices.ContainsFunc(platforms, func(p contract.ExecutionTarget) bool {
				return p.OS == target.OS && (p.Arch == "" || p.Arch == target.Arch)
			}) {
				archives[i] = contract.AddBytes(archives[i], size)
			}
		}
	}
	for _, p := range lock.Package {
		if p.SDist != nil {
			add(*p.SDist, nil)
		}
		for _, wheel := range p.Wheels {
			add(wheel, wheelPlatforms(wheel.URL))
		}
	}
	// Three times the archives covers download, unpack and build files.
	// The base covers managed Python, uv and filesystem overhead.
	estimate := func(bytes uint64) uint64 {
		if all == 0 {
			return 0
		}
		return contract.AddBytes(512<<20, contract.AddBytes(bytes, contract.AddBytes(bytes, bytes)))
	}
	var targets map[contract.ExecutionTarget]uint64
	for i, target := range uvStagingTargets {
		if archives[i] == all {
			continue
		}
		if targets == nil {
			targets = make(map[contract.ExecutionTarget]uint64, len(uvStagingTargets))
		}
		targets[target] = estimate(archives[i])
	}
	return estimate(all), targets
}

var macWheelTag = regexp.MustCompile(`^macosx_[0-9]+_[0-9]+_(arm64|x86_64|universal2)$`)
var linuxWheelTag = regexp.MustCompile(`^(?:linux|manylinux(?:1|2010|2014|_[0-9]+_[0-9]+)|musllinux_[0-9]+_[0-9]+)_(x86_64|aarch64|i686|armv7l|ppc64le|s390x|riscv64)$`)

// Only rule out wheels with wholly recognized, incompatible platform tags.
// Keep universal and unfamiliar tags, and leave Python, ABI, OS versions
// and Linux libc compatibility to uv.
func wheelPlatforms(raw string) []contract.ExecutionTarget {
	u := networkArtifact(raw)
	if u == nil {
		return nil
	}
	name, ok := strings.CutSuffix(path.Base(u.Path), ".whl")
	parts := strings.Split(name, "-")
	if !ok || (len(parts) != 5 && len(parts) != 6) || slices.Contains(parts, "") {
		return nil
	}
	var platforms []contract.ExecutionTarget
	for tag := range strings.SplitSeq(parts[len(parts)-1], ".") {
		var os, arch string
		switch {
		case tag == "win32":
			os, arch = "windows", "386"
		case tag == "win_amd64" || tag == "win_arm64":
			os, arch = "windows", strings.TrimPrefix(tag, "win_")
		default:
			if m := macWheelTag.FindStringSubmatch(tag); m != nil {
				os, arch = "darwin", m[1]
			} else if m := linuxWheelTag.FindStringSubmatch(tag); m != nil {
				os, arch = "linux", m[1]
			} else {
				return nil
			}
		}
		switch arch {
		case "x86_64":
			arch = "amd64"
		case "aarch64":
			arch = "arm64"
		case "universal2":
			arch = ""
		}
		platforms = append(platforms, contract.ExecutionTarget{OS: os, Arch: arch})
	}
	return platforms
}

var localRequirement = regexp.MustCompile(`(?i)(?:(?:^|[\s=@])(?:[.]{0,2}[/\\]|~[/\\]|[a-z]:[/\\])|(?:^|[\s=@+])file:)`)
var requirementDirective = regexp.MustCompile(`^(?:-[rcef]|--(?:requirement|constraint|editable|find-links)(?:\s|=|$))`)
var pythonPackageSeparators = regexp.MustCompile(`[-_.]+`)

func localLockSource(r contract.EnvironmentRecipe) bool {
	for line := range requirementLines(string(r.Files["requirements.txt"])) {
		if localRequirement.MatchString(line) || requirementDirective.MatchString(line) {
			return true
		}
		// A relative source may follow "name @" on the next physical line.
		if name, source, ok := strings.Cut(line, "@"); ok && !strings.Contains(name, "://") {
			line = source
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

// frozenRequirements reports whether the text alone fixes what it installs.
// PyPI and PyTorch name one release per version, so an exact pin or wheel
// URL there needs no hash. The first build then decides the bytes. Any other
// source needs one.
func frozenRequirements(requirements string) bool {
	unhashed, otherIndex := false, false
	for line := range requirementLines(requirements) {
		if line[0] == '-' {
			at := strings.IndexAny(line, " =\t")
			if at < 0 {
				return false
			}
			switch line[:at] {
			case "-i", "--index-url", "--extra-index-url", "--index", "--default-index":
				index := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line[at:]), "="))
				if networkArtifact(index) != nil {
					otherIndex = otherIndex || !publicRegistryURL(index)
					continue
				}
			}
			return false
		}
		if pinnedRequirement.MatchString(line) {
			unhashed = unhashed || !strings.Contains(line, "--hash=sha256:")
			continue
		}
		m := requirementsDirect.FindStringSubmatch(line)
		if len(m) == 0 {
			return false
		}
		if raw, git := strings.CutPrefix(m[1], "git+"); git {
			u, err := url.Parse(raw)
			if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http" && u.Scheme != "ssh") {
				return false
			}
			at := strings.LastIndex(u.Path, "@")
			if at < 0 || !fullCommit.MatchString(u.Path[at+1:]) {
				return false
			}
			continue
		}
		u := networkArtifact(m[1])
		if u == nil {
			return false
		}
		digest, hasDigest := strings.CutPrefix(u.Fragment, "sha256=")
		if m[2] == "" && !(hasDigest && wheelDigest.MatchString(digest)) && !(publicRegistryURL(m[1]) && strings.HasSuffix(u.Path, ".whl")) {
			return false
		}
	}
	return !unhashed || !otherIndex
}

// frozenUVLock applies the same rule to uv.lock, which records the exact
// version, source and files of every package.
func frozenUVLock(data []byte) bool {
	var lock uvImageLock
	if toml.Unmarshal(data, &lock) != nil {
		return false
	}
	for _, p := range lock.Package {
		if p.Source["url"] != "" && p.SDist == nil && len(p.Wheels) == 0 {
			return false // edited by hand: uv records the file and its hash
		}
		if git, ok := p.Source["git"]; ok {
			u, err := url.Parse(git)
			if err != nil || !fullCommit.MatchString(u.Fragment) {
				return false
			}
			continue
		}
		files := p.Wheels
		if p.SDist != nil {
			files = append(slices.Clone(files), *p.SDist)
		}
		for _, f := range files {
			digest, hashed := strings.CutPrefix(f.Hash, "sha256:")
			if !(hashed && wheelDigest.MatchString(digest)) && !publicRegistryURL(f.URL) {
				return false
			}
		}
	}
	return true
}

func networkArtifact(raw string) *url.URL {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
		return nil
	}
	return u
}

type uvImageArtifact struct {
	Hash, URL string
	Size      int64
}

type uvImageLock struct {
	Version int
	Package []struct {
		Name, Version string
		Source        map[string]string
		SDist         *uvImageArtifact
		Wheels        []uvImageArtifact
	}
}

// buildIsolated uses the same per-key lease and atomic publication as a wheel
// image. The supervisor's plan and custody never sit in the writable subtree.
func (c *Cache) buildIsolated(ctx context.Context, req contract.EnvRequest, logs io.Writer) (_ marker, err error) {
	// Classify after cleanup. A killed helper may report only its signal,
	// while a recorded installer exit still describes a completed failure.
	defer func() {
		if canceled := ctx.Err(); canceled != nil && !errors.Is(err, errBuildStepStillRunning) && !IsInstallerExit(err) && !buildResourceRefusal(err) {
			err = canceled
		}
	}()
	r := req.Recipe
	lock := readInstallerLock(r, "uv")
	if err := lock.preflight(pinnedUVVersion); err != nil {
		return marker{}, err
	}
	// uv replaces an environment whose path goes through a link.
	if err := os.MkdirAll(c.root, 0700); err != nil {
		return marker{}, isolationSetupFailure(contract.BuildDiagnosticStaging, err)
	}
	root, err := filepath.EvalSymlinks(c.root)
	if err != nil {
		return marker{}, isolationSetupFailure(contract.BuildDiagnosticStaging, err)
	}
	stage := filepath.Join(root, publicBuilds, r.Key)
	if err := c.cleanPublicBuild(ctx, stage); err != nil {
		return marker{}, isolationSetupFailure(contract.BuildDiagnosticStaging, err)
	}
	installer, err := c.isolatedUV(ctx, false)
	if err != nil {
		return marker{}, isolationSetupFailure(contract.BuildDiagnosticMissingTool, err)
	}
	measured := c.measuredBytes(r.Key)
	staging := cmp.Or(c.fixedStaging, r.IsolatedStagingBytes(measured))
	publish := filepath.Join(stage, "publish")
	backing := filepath.Join(stage, buildVolumeBacking)
	var hold contract.DiskReservation
	if c.sweep != nil {
		hold, err = c.sweep.Reserve(c.buildWrite(ctx, r.Key, req.AttemptOnly),
			contract.DiskWrite{Path: backing, Bytes: staging},
			contract.DiskWrite{Path: publish, Bytes: staging})
		if err != nil {
			return marker{}, err
		}
		// Release after staging cleanup. Any backing file left for recovery
		// already occupies disk and the installer cannot write outside it.
		defer hold.Release()
	}
	defer func() {
		if errors.Is(err, errBuildStepStillRunning) {
			return
		}
		// A fresh, bounded detach can finish cleanup after cancellation
		// interrupted the publication detach.
		if cleanup := removeBuildStage(ctx, stage); cleanup != nil {
			if ctx.Err() != nil {
				log.Printf("worker: isolated environment %s: staging cleanup deferred: %.1024q", short(r.Key), cleanup.Error())
			} else {
				err = errors.Join(err, cleanup)
			}
		}
	}()
	volume, err := c.mountBuildVolume(ctx, stage, staging, hold, req.DiskWeight)
	if err != nil {
		if errors.Is(err, syscall.ENOSPC) {
			return marker{}, err
		}
		return marker{}, isolationSetupFailure(contract.BuildDiagnosticStaging, err)
	}
	// Grant only a child of the mounted filesystem. Its writable path
	// ceases to exist if the mount goes away.
	work := filepath.Join(volume, "build")
	image := filepath.Join(work, "image")
	if err := os.MkdirAll(image, 0700); err != nil {
		return marker{}, isolationSetupFailure(contract.BuildDiagnosticStaging, err)
	}
	for name, data := range r.Files {
		if err := os.WriteFile(filepath.Join(work, name), data, 0600); err != nil {
			return marker{}, isolationSetupFailure(contract.BuildDiagnosticStaging, err)
		}
	}
	environ := buildEnv(work, work)
	pythonBuildEnv(environ, image)
	environ["UV_PYTHON_PREFERENCE"] = "only-managed" // the image carries its interpreter
	if runtime.GOOS == "linux" {
		// Both trees live on the same private staging volume. Copying
		// unpacked wheels again can exhaust it during installation.
		environ["UV_LINK_MODE"] = "hardlink"
	}
	if runtime.GOOS == "darwin" {
		if out, err := procenv.CommandContext(ctx, "/usr/bin/xcode-select", "-p").Output(); err == nil {
			dir := strings.TrimSpace(string(out))
			environ["DEVELOPER_DIR"] = dir
			environ["PATH"] = joinPath(filepath.Join(dir, "usr", "bin"), environ["PATH"])
		}
	}
	uv, err := installer.stage(ctx, volume)
	if err != nil {
		return marker{}, isolationSetupFailure(contract.BuildDiagnosticMissingTool, err)
	}
	// The sandbox makes TMPDIR the build's HOME. Write there only now, before
	// package code can replace the directory with a link.
	if err := writeBuildConfig(environ["TMPDIR"]); err != nil {
		return marker{}, isolationSetupFailure(contract.BuildDiagnosticStaging, err)
	}
	start := time.Now()
	m := pythonMarker(r)
	m.RecipeKey, m.IsolatedBuild = RecipeKey(r), true
	phase := func(name string) {
		if req.BuildPhase != nil {
			req.BuildPhase(name)
		}
	}
	run := func(environ map[string]string, args ...string) error {
		phase("install")
		reading, err := c.runIsolatedBuildStep(ctx, stage, work, uv, append([]string{uv, "--no-progress"}, args...), environ, req, lock)
		m.PeakBytes = max(m.PeakBytes, reading.HighWater["ram"])
		m.CPUSeconds += reading.CPUSeconds
		return err
	}
	fmt.Fprintf(logs, "environment %s: building in isolation\n", short(r.Key))
	err = c.installPython(ctx, req, pythonInstall{dir: work, scratch: stage, env: environ, unsized: staging, logs: logs, run: run, wheels: &m.WheelDigests})
	if err != nil {
		var failure *contract.CauseError
		if errors.As(err, &failure) && failure.Cause.DetailCode == contract.BuildDiagnosticDiskLimit {
			// The installer writes only to its bounded volume, so running out
			// of space means the volume was too small, even when the installer
			// removed its partial files before exiting. A full volume gives only
			// a lower bound: grow geometrically without skipping the
			// all-platform budget that this build might already fit.
			twice := contract.AddBytes(staging, staging)
			next := contract.AddBytes(twice, twice)
			if r.AllPlatformStagingEstimate != 0 {
				if all := r.IsolatedStagingBytes(r.AllPlatformStagingEstimate); all > staging {
					next = min(next, all)
				}
				// Fit both copies in the room observed before allocating the
				// backing file. When already at capacity, wait for at least
				// one more allocation unit instead of repeating a known failure.
				const mib = 1 << 20
				room := files.AdmissionRoom(hold, contract.AddBytes(next, next))
				next = min(next, max(contract.AddBytes(staging, mib), room/(2*mib)*mib))
			}
			return marker{}, c.recordDiskOverage(r, staging, next, err)
		}
		return marker{}, err
	}
	// Attempts run from private views that are thrown away, so an image
	// without bytecode is compiled again at every start. The recorded path is
	// neutral: Python replaces it on import, and the files can be shared and
	// moved. A checked hash still notices a source file the attempt edits.
	// Packages ship templates that do not compile, and an image works without
	// bytecode, so only a build that has to stop returns here. Files that
	// arrived compiled carry a source time the published copy won't have.
	phase("compile")
	python := filepath.Join(image, "venv", "bin", "python")
	if _, err := c.runIsolatedBuildStep(ctx, stage, work, uv, []string{python, "-I", "-S", "-c", compileImage, "-q", "-f", "-j", "0",
		"--invalidation-mode", "checked-hash", "-s", image, "-p", imageRoot, image}, environ, req, lock); err != nil {
		if ctx.Err() != nil || errors.Is(err, errBuildStepStillRunning) || buildResourceRefusal(err) {
			return marker{}, err
		}
		fmt.Fprintf(logs, "environment %s: compiling stopped, so some files have no bytecode: %v\n", short(r.Key), err)
	}
	phase("verify")
	free, _, err := localfs.Usage(volume)
	if err != nil {
		return marker{}, err
	}
	used := staging - min(staging, free)
	if runtime.GOOS == "linux" {
		// Drop the cache's names after measuring staging. Verification
		// must still reject every remaining hard link in the image.
		if err := os.RemoveAll(filepath.Join(work, "downloads")); err != nil {
			return marker{}, err
		}
	}
	// Check names and file types before any privileged read of a build result.
	if err = validateIsolatedTree(ctx, image); err == nil {
		err = checkWheelRecords(ctx, image, m)
	}
	if err != nil {
		return marker{}, buildFailure(contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticIntegrity, err)
	}
	copyBytes, imageBytes, err := isolatedPublishBytes(ctx, image)
	if err != nil {
		return marker{}, err
	}
	needed := copyBytes
	if copyBytes > staging {
		// Bytecode is not worth another build. The next one has room for it.
		if err := dropBytecode(image); err != nil {
			return marker{}, err
		}
		if copyBytes, imageBytes, err = isolatedPublishBytes(ctx, image); err != nil {
			return marker{}, err
		}
	}
	m.Bytes = imageBytes
	if copyBytes > staging {
		// The completed image gives the exact copy requirement, regardless
		// of how the installer obtained its current staging budget.
		return marker{}, c.recordDiskOverage(r, staging, copyBytes, errIsolatedImageBudget)
	}
	if c.sweep != nil {
		// Recheck physical room in case something outside the sweeper wrote
		// to the volume. The verified copy is already covered by our hold.
		free, total, err := localfs.Usage(c.root)
		if err != nil {
			return marker{}, err
		}
		if free < files.Floor(total)+copyBytes {
			return marker{}, syscall.ENOSPC
		}
	}
	phase("publish")
	if err := os.Mkdir(publish, 0777); err != nil {
		return marker{}, err
	}
	m.measure(req, start)
	// Convert only file payloads to physical space. The remaining hold
	// covers filesystem metadata, including recursive publication ACLs.
	var allocatePublication func(int64, func() (bool, error)) (bool, error)
	if hold != nil {
		allocatePublication = func(size int64, allocate func() (bool, error)) (bool, error) {
			return hold.Allocate(publish, uint64(size), allocate)
		}
	}
	if err := c.copyBuildPublication(ctx, req.DiskWeight, publish, image, allocatePublication); err != nil {
		return marker{}, err
	}
	if err := forgetBuildPath(publish, image); err != nil {
		return marker{}, buildFailure(contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticIntegrity, err)
	}
	// Start the copy away from where it was built, as every attempt does.
	// Nothing after this changes it but the directory its home names.
	if err := setImageHome(publish, publish); err != nil {
		return marker{}, buildFailure(contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticIntegrity, err)
	}
	if _, err := c.runIsolatedBuildStep(ctx, stage, work, uv, []string{filepath.Join(publish, "venv", "bin", "python"), "-I", "-B", "-c", startImage}, environ, req, lock, publish); err != nil {
		if ctx.Err() != nil || errors.Is(err, errBuildStepStillRunning) || buildResourceRefusal(err) {
			return marker{}, err
		}
		return marker{}, buildFailure(contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticIntegrity, fmt.Errorf("the finished environment's Python does not start: %w", err))
	}
	if m.Tree, err = imageTree(ctx, publish); err != nil {
		return marker{}, err
	}
	if err := detachBuildVolume(ctx, stage, unmountBuildVolume); err != nil {
		if canceled := ctx.Err(); canceled != nil {
			return marker{}, canceled
		}
		return marker{}, isolationSetupFailure(contract.BuildDiagnosticStaging, err)
	}
	if err := c.publishImageTree(ctx, publish, m, logs); err != nil {
		return marker{}, err
	}
	// Keep learned headroom for transient installer files on future rebuilds.
	c.recordBytes(r.Key, max(measured, needed, used+used/8))
	return m, nil
}

// compileImage is python -m compileall, whose workers on Linux otherwise
// need a socket in a temporary directory too deep for a socket's name.
const compileImage = `import compileall, multiprocessing, sys
if __name__ == "__main__":
    multiprocessing.set_start_method("spawn")
    if not compileall.main():
        print("the files named above have no bytecode")`

// startImage passes when the interpreter finds its standard library and the
// environment's packages.
const startImage = `import json, sys
assert any(p.startswith(sys.prefix) and p.endswith("site-packages") for p in sys.path), sys.path`

func pythonMarker(r contract.EnvironmentRecipe) marker {
	bin := "bin"
	if runtime.GOOS == "windows" {
		bin = "Scripts"
	}
	// Every file of a wheel-only install must still match its RECORD.
	return marker{Key: r.Key, Backend: r.Backend, Public: r.LockedWheels(), WheelRecordsChecked: true,
		ImageBuildVersion: imageBuildVersion,
		Activation:        map[string]string{"PATH": filepath.Join("venv", bin), "VIRTUAL_ENV": "venv"}}
}

func pythonBuildEnv(environ map[string]string, dir string) {
	environ["UV_PYTHON_INSTALL_DIR"] = filepath.Join(dir, "python")
	environ["UV_PROJECT_ENVIRONMENT"] = filepath.Join(dir, "venv")
	environ["UV_NO_CONFIG"] = "true"
	environ["GIT_CONFIG_NOSYSTEM"] = "1"
	environ["GIT_TERMINAL_PROMPT"] = "0"
}

// installInAttempt is the Python builder on a worker that cannot build or
// attach images. It runs the same install at the attempt's own path, where
// it stays: nothing is copied, shared or reported ready.
func (c *Cache) installInAttempt(ctx context.Context, req contract.EnvRequest, logs io.Writer) (_ marker, err error) {
	r := req.Recipe
	dir := c.envDir(r.Key)
	if err := c.settle(ctx, dir, true, logs); err != nil {
		return marker{}, err
	}
	// uv trusts a wheel's metadata, which it can write before the payload.
	if err := os.RemoveAll(dir); err != nil {
		return marker{}, err
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return marker{}, err
	}
	// uv replaces an environment whose path goes through a link.
	work, err := filepath.EvalSymlinks(dir)
	if err != nil {
		return marker{}, err
	}
	for name, data := range r.Files {
		if err := os.WriteFile(filepath.Join(work, name), data, 0600); err != nil {
			return marker{}, err
		}
	}
	environ := buildEnv(work, work)
	pythonBuildEnv(environ, work)
	m := pythonMarker(r)
	uv, err := c.tool(ctx, "uv", environ["PATH"])
	if err != nil {
		return marker{}, installerFailure(r.Key, err, installerOutput{}, installerLock{}, nil)
	}
	lock := readInstallerLock(r, "uv")
	version, err := c.preflightInstaller(ctx, uv, work, environ, req, lock)
	if err != nil {
		return marker{}, err
	}
	start := time.Now()
	fmt.Fprintf(logs, "environment %s: installing for this attempt\n", short(r.Key))
	err = c.installPython(ctx, req, pythonInstall{dir: work, scratch: work, env: environ, logs: logs,
		run: func(environ map[string]string, args ...string) error {
			argv := append([]string{uv, "--no-progress"}, args...)
			reading, output, err := runInstaller(ctx, req, true, environ, func(output *installerOutput, environ map[string]string) (contract.AttemptReading, error) {
				return c.exec(ctx, argv, work, environ, nil, nil, true, req, 0, output, filepath.Join(work, stepFile), nil, "", contract.OverlayMain)
			})
			if err != nil {
				return installerFailure(r.Key, err, output, lock, version)
			}
			m.PeakBytes = max(m.PeakBytes, reading.HighWater["ram"])
			m.CPUSeconds += reading.CPUSeconds
			return nil
		}})
	if err != nil {
		return marker{}, err
	}
	if err := os.RemoveAll(filepath.Join(work, "downloads")); err != nil {
		return marker{}, err
	}
	if err := checkWheelRecords(ctx, dir, m); err != nil {
		if ctx.Err() != nil {
			return marker{}, ctx.Err()
		}
		return marker{}, buildFailure(contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticIntegrity, err)
	}
	m.measure(req, start)
	m.Bytes = treeBytes(dir)
	b, err := json.Marshal(m)
	if err != nil {
		return marker{}, err
	}
	if err := writeFile(filepath.Join(dir, markerFile), b); err != nil {
		return marker{}, err
	}
	c.recordBytes(r.Key, m.Bytes)
	return m, nil
}

func (c *Cache) copyBuildPublication(ctx context.Context, weight int, dest, source string, reserve func(int64, func() (bool, error)) (bool, error)) error {
	if r, ok := c.run.(interface {
		CopyBuildPublication(context.Context, int, string, string, func(int64, func() (bool, error)) (bool, error)) error
	}); ok {
		return r.CopyBuildPublication(ctx, weight, dest, source, reserve)
	}
	var allocate func(*os.File, int64) (bool, error)
	if reserve != nil {
		allocate = func(f *os.File, size int64) (bool, error) {
			return reserve(size, func() (bool, error) { return localfs.Preallocate(f, size) })
		}
	}
	return localfs.CopyDiskTree(ctx, dest, os.DirFS(source), allocate)
}

func (c *Cache) recordDiskOverage(r contract.EnvironmentRecipe, staging, need uint64, err error) error {
	key := r.Key
	if r.AllPlatformStagingEstimate != 0 {
		key = stagingRetryPrefix + key
	}
	failure := buildFailure(contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticDiskLimit, err)
	if need > staging && c.recordBytes(key, need) == nil {
		failure.Cause.Class = contract.BuildReservationGrew
	}
	return failure
}

type isolatedUVSource struct{ path, digest string }

func (c *Cache) isolatedUV(ctx context.Context, noEvict bool) (isolatedUVSource, error) {
	release, ok := pinnedTool("uv", runtime.GOOS, runtime.GOARCH)
	digest := isolatedUVChecksums[runtime.GOOS+"/"+runtime.GOARCH]
	if !ok || digest == "" {
		return isolatedUVSource{}, errors.New("isolated builds require a pinned uv release for this platform")
	}
	cache := c.buildTools
	if cache == nil {
		cache = c
	}
	path, err := cache.cachedTool(ctx, release, digest, noEvict)
	return isolatedUVSource{path, digest}, err
}

func (source isolatedUVSource) stage(ctx context.Context, volume string) (string, error) {
	src, err := os.Open(source.path)
	if err != nil {
		return "", err
	}
	defer src.Close()
	// Bind only the staged copy. Verify the bytes that cross into the sandbox.
	uv := filepath.Join(volume, "uv")
	f, err := os.OpenFile(uv, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0700)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, err = io.Copy(io.MultiWriter(f, h), contextReader{ctx, src})
	if err := errors.Join(err, f.Close()); err != nil {
		return "", err
	}
	if hex.EncodeToString(h.Sum(nil)) != source.digest {
		return "", errors.New("staged uv executable checksum differs")
	}
	return uv, nil
}

func (c *Cache) runIsolatedBuildStep(ctx context.Context, stage, work, uv string, argv []string, environ map[string]string, req contract.EnvRequest, lock installerLock, read ...string) (contract.AttemptReading, error) {
	reading, output, err := runInstaller(ctx, req, argv[0] == uv, environ, func(output *installerOutput, environ map[string]string) (contract.AttemptReading, error) {
		tmp := environ["TMPDIR"]
		spec := contract.ProcessSpec{
			// A delayed kill must keep targeting the old build's cgroup even
			// if another launch later uses the same stage.
			Ref:     contract.AttemptRef{Job: "env-" + rand.Text()},
			Dirs:    contract.AttemptDirs{Root: stage, Work: work, Tmp: tmp, Scratch: tmp},
			Workdir: work, Command: argv, Env: environ, ReadRoots: append([]string{uv}, read...),
			IsolatedBuild: true, Network: true, OOMScoreAdj: req.OOMScoreAdj,
			Background: req.BackgroundRAM > 0, MemoryLimit: req.BackgroundRAM, Logs: output, DiskWeight: req.DiskWeight,
		}
		if req.PrepareStep != nil {
			defer req.PrepareStep(&spec)()
		}
		return c.runStep(ctx, spec, filepath.Join(stage, stepFile))
	})
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return reading, err
	}
	return reading, isolatedInstallerFailure(req.Recipe.Key, err, output, lock)
}

var errIsolatedImageBudget = errors.New("environment image exceeds its staging volume")

// Measure the trusted copy as it will be written. A sparse file can have a
// logical size much greater than the backing volume, and the copy writes
// every byte, so disk admission charges the logical size with allocation
// and metadata overhead.
func isolatedPublishBytes(ctx context.Context, image string) (reservation, payload uint64, err error) {
	const block = 16 << 10
	reservation = block // ready marker
	err = filepath.WalkDir(image, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		size := info.Size()
		if entry.Type().IsRegular() {
			payload = contract.AddBytes(payload, uint64(size))
		}
		n := contract.AddBytes(uint64(size), block-1) / block * block
		reservation = contract.AddBytes(reservation, contract.AddBytes(n, block))
		return nil
	})
	return reservation, payload, err
}

// dropBytecode removes compiled files, which Python remakes in memory.
func dropBytecode(image string) error {
	return filepath.WalkDir(image, func(name string, entry fs.DirEntry, err error) error {
		if err == nil && entry.Type().IsRegular() && strings.HasSuffix(name, ".pyc") && filepath.Base(filepath.Dir(name)) == "__pycache__" {
			err = os.Remove(name)
		}
		return err
	})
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
