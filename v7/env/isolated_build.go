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
	"strconv"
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

// PrivateInstallReason says why an attempt that keeps its worker data
// private installs this recipe into its own folder instead of copying a
// reusable image. It is empty when the recipe has an image.
func PrivateInstallReason(r *contract.EnvironmentRecipe) string {
	reason := ""
	switch {
	case r == nil || r.LockedWheels() || r.IsolatedImage():
		return ""
	case r.ImageKey != "":
		reason = "this worker cannot build environment images"
	case r.Backend == "pixi":
		reason = publicWheelFinding(*r)
	case r.Backend != "" && r.Backend != "uv" || r.LockFile == "":
		reason = "environment images need a uv lock or requirements.txt"
	case len(r.Build) != 0 || r.Binary != "" || len(r.Assets) != 0:
		reason = "environment images cannot include build steps, binaries or assets"
	default:
		var api *contract.APIError
		if _, err := imageRecipeScope(*r); errors.As(err, &api) {
			reason = api.Message
		}
	}
	if reason == "" {
		return ""
	}
	return "installing the environment for this attempt only: " + reason
}

func isolatedImageKey(r contract.EnvironmentRecipe, project string) string {
	if r.LockedWheels() || r.Backend != "" && r.Backend != "uv" ||
		r.LockFile == "" || len(r.Build) != 0 || r.Binary != "" || len(r.Assets) != 0 {
		return ""
	}
	public, err := imageRecipeScope(r)
	if err != nil || !public && project == "" {
		return ""
	}
	if public {
		project = ""
	}
	r.PublicPackages = false
	return hash(struct{ Project, Recipe string }{project, "isolated-python-image-v2:" + RecipeKey(r)})
}

// The queue compiles every live job's recipes on each plan; parsing the same
// lock file each time held its decisions for seconds. The selection depends
// only on the recipe and project.
type isolatedSelection struct {
	key      string
	hashed   bool
	estimate uint64
	targets  map[contract.ExecutionTarget]uint64
}

var (
	isolatedMu    sync.Mutex
	isolatedCache = map[string]isolatedSelection{}
)

// It reports whether the lock's hashes fix every byte of the image.
func selectIsolatedRecipe(r *contract.EnvironmentRecipe, project string) (hashed bool) {
	raw, err := json.Marshal(struct {
		R       *contract.EnvironmentRecipe
		Project string
	}{r, project})
	if err != nil {
		return selectIsolatedRecipeUncached(r, project)
	}
	sum := sha256.Sum256(raw)
	id := string(sum[:])
	isolatedMu.Lock()
	s, ok := isolatedCache[id]
	isolatedMu.Unlock()
	if !ok {
		c := *r
		hashed := selectIsolatedRecipeUncached(&c, project)
		s = isolatedSelection{c.ImageKey, hashed, c.StagingEstimate, c.TargetStaging}
		isolatedMu.Lock()
		if len(isolatedCache) >= 4096 {
			clear(isolatedCache)
		}
		isolatedCache[id] = s
		isolatedMu.Unlock()
	}
	r.ImageKey, r.StagingEstimate, r.TargetStaging = s.key, s.estimate, s.targets
	return s.hashed
}

// selectImage gives a job's recipe the image it can use. Without hashes, only
// a job that would otherwise install for itself gets one: any other already
// has the worker's shared environment of the same recipe, which stays its own.
func selectImage(r *contract.EnvironmentRecipe, s contract.Spec) {
	before := *r
	hashed := selectIsolatedRecipe(r, s.Project)
	if !hashed && s.WorkerData != contract.WorkerDataEphemeral {
		*r = before
	}
	r.UnhashedImage = !hashed && r.ImageKey != ""
}

func selectIsolatedRecipeUncached(r *contract.EnvironmentRecipe, project string) (hashed bool) {
	r.ImageKey = isolatedImageKey(*r, project)
	_, hashed = frozenRequirements(string(r.Files["requirements.txt"]))
	if r.ImageKey == "" {
		return hashed
	}
	var lock uvImageLock
	if toml.Unmarshal(r.Files["uv.lock"], &lock) != nil {
		return hashed
	}
	all, targets := uvLockStaging(lock)
	if all != 0 {
		r.StagingEstimate, r.TargetStaging = all, targets
	}
	return hashed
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
	estimate := func(bytes uint64) uint64 {
		if all == 0 {
			return 0
		}
		return stagingForArchives(bytes)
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

// Three times the archives covers download, unpack and build files.
// The base covers managed Python, uv and filesystem overhead.
func stagingForArchives(bytes uint64) uint64 {
	return contract.AddBytes(stagingBase, contract.AddBytes(bytes, contract.AddBytes(bytes, bytes)))
}

const stagingBase = 512 << 20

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

var fullCommit = regexp.MustCompile(`(?i)^[a-f0-9]{40}$`)
var localRequirement = regexp.MustCompile(`(?i)(?:(?:^|[\s=@])(?:[.]{0,2}[/\\]|~[/\\]|[a-z]:[/\\])|(?:^|[\s=@+])file:)`)
var requirementDirective = regexp.MustCompile(`^(?:-[rcef]|--(?:requirement|constraint|editable|find-links)(?:\s|=|$))`)
var sourceArchiveHash = regexp.MustCompile(`(?i)^sha256:[a-f0-9]{64}$`)
var requirementsDirect = regexp.MustCompile(`^(?:[a-zA-Z0-9][a-zA-Z0-9._-]*(?:\[[a-zA-Z0-9,._-]+\])?\s*@\s*)?(\S+?)(?:\s*;[^@/\\]*?)?((?:\s+--hash=sha256:[a-fA-F0-9]{64})*)$`)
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

func imageRecipeScope(r contract.EnvironmentRecipe) (public bool, err error) {
	if !publicPython.MatchString(r.Python) || localLockSource(r) {
		return false, invalid("job_environment_invalid", "isolated Python images require an explicit Python version and remote dependencies")
	}
	switch path.Base(r.LockFile) {
	case "requirements.txt":
		if raw := r.Files["requirements.txt"]; len(r.Files) == 1 && len(raw) > 0 {
			if frozen, _ := frozenRequirements(string(raw)); frozen {
				// A public requirements image installs wheels only. Author an
				// explicit archive URL or uv.lock for source builds.
				return publicPythonRecipe(r), nil
			}
		}
	case "uv.lock", "pyproject.toml":
		if len(r.Files) == 2 {
			return frozenUVLock(r)
		}
	}
	return false, invalid("job_environment_invalid", "environment images require exact Python pins with SHA-256 hashes or full Git commits")
}

// frozenRequirements reports whether the text alone fixes what it installs,
// and whether its hashes also fix every byte. PyPI and PyTorch name one
// release per version, so an exact pin or wheel URL there needs no hash. The
// first build then decides the bytes, as it does for a shared environment.
// A file of plain pins alone is left out: its jobs already share a public
// image, which also belongs to every project.
func frozenRequirements(requirements string) (frozen, hashed bool) {
	hashed = true
	otherIndex, plain := false, true
	for line := range requirementLines(requirements) {
		if line[0] == '-' {
			plain = false
			at := strings.IndexAny(line, " =\t")
			if at < 0 {
				return false, false
			}
			switch line[:at] {
			case "-i", "--index-url", "--extra-index-url", "--index", "--default-index":
				index := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line[at:]), "="))
				if networkArtifact(index) != nil {
					otherIndex = otherIndex || !publicRegistryURL(index)
					continue
				}
			}
			return false, false
		}
		if pinnedRequirement.MatchString(line) {
			hashed = hashed && strings.Contains(line, "--hash=sha256:")
			continue
		}
		plain = false
		m := requirementsDirect.FindStringSubmatch(line)
		if len(m) == 0 {
			return false, false
		}
		if raw, git := strings.CutPrefix(m[1], "git+"); git {
			u, err := url.Parse(raw)
			if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") {
				return false, false // the sandbox has no SSH key
			}
			at := strings.LastIndex(u.Path, "@")
			if at < 0 || !fullCommit.MatchString(u.Path[at+1:]) {
				return false, false
			}
			continue
		}
		u := networkArtifact(m[1])
		if u == nil {
			return false, false
		}
		digest, hasDigest := strings.CutPrefix(u.Fragment, "sha256=")
		if m[2] == "" && !(hasDigest && wheelDigest.MatchString(digest)) {
			if !publicRegistryURL(m[1]) || !strings.HasSuffix(u.Path, ".whl") {
				return false, false
			}
			hashed = false
		}
	}
	return hashed || !otherIndex && !plain, hashed
}

var gitRequirement = regexp.MustCompile(`(?m)^[^#\n]*@[ \t]*git\+`)

// linkedRequirements reports whether every wheel a frozen file names is on
// PyPI or PyTorch, where the worker can fetch and keep it. The other packages
// are built from Git or a source archive.
func linkedRequirements(requirements string) bool {
	any := false
	for line := range requirementLines(requirements) {
		any = true
		if line[0] == '-' {
			at := strings.IndexAny(line, " =\t")
			if at < 0 || !publicRegistryURL(strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line[at:]), "="))) {
				return false
			}
			continue
		}
		if source, _, wheel := linkedWheel(line); wheel && !publicRegistryURL(source) {
			return false
		}
	}
	return any
}

// linkedWheel splits a requirement that links to a wheel into the address and
// the SHA-256 digests its author states, which must all match. Anything else after the # stays in
// the address, which then names no public registry.
func linkedWheel(line string) (source string, digests []string, wheel bool) {
	m := requirementsDirect.FindStringSubmatch(line)
	if len(m) == 0 {
		return "", nil, false // a pin
	}
	if u := networkArtifact(m[1]); u == nil || !strings.HasSuffix(u.Path, ".whl") {
		return "", nil, false
	}
	source = m[1]
	if address, digest, ok := strings.Cut(source, "#sha256="); ok && wheelDigest.MatchString(strings.ToLower(digest)) {
		source, digests = address, append(digests, strings.ToLower(digest))
	}
	for _, hash := range authoredHash.FindAllStringSubmatch(m[2], -1) {
		if digest := strings.ToLower(hash[1]); !slices.Contains(digests, digest) {
			digests = append(digests, digest)
		}
	}
	return source, digests, true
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

func frozenUVLock(r contract.EnvironmentRecipe) (bool, error) {
	var lock uvImageLock
	var manifest struct {
		Project struct{ Name string }
	}
	bad := invalid("job_environment_invalid", "uv.lock image requires a frozen project with exact versions, SHA-256 artifacts and full Git commits")
	if toml.Unmarshal(r.Files["pyproject.toml"], &manifest) != nil || len(r.Files["pyproject.toml"]) == 0 ||
		toml.Unmarshal(r.Files["uv.lock"], &lock) != nil || lock.Version != 1 || len(lock.Package) == 0 {
		return false, bad
	}
	name := strings.ToLower(pythonPackageSeparators.ReplaceAllString(manifest.Project.Name, "-"))
	public := publicPythonRecipe(r)
	valid := func(a uvImageArtifact) bool {
		return networkArtifact(a.URL) != nil && sourceArchiveHash.MatchString(a.Hash)
	}
	for _, p := range lock.Package {
		if len(p.Source) != 1 || p.Name == "" || p.Version == "" || !pinnedRequirement.MatchString("package=="+p.Version) {
			return false, bad
		}
		if p.Name == name && (p.Source["editable"] == "." || p.Source["virtual"] == ".") {
			continue // uv sync omits this project
		}
		if raw := p.Source["git"]; raw != "" {
			u, err := url.Parse(raw)
			if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http" && u.Scheme != "ssh") || !fullCommit.MatchString(u.Fragment) {
				return false, bad
			}
			public = false
			continue
		}
		if networkArtifact(p.Source["registry"]) == nil && networkArtifact(p.Source["url"]) == nil {
			return false, bad
		}
		if len(p.Wheels) == 0 && p.SDist == nil {
			return false, bad
		}
		if p.SDist != nil {
			// uv puts a direct archive's URL in source.url and only its
			// digest in sdist. Registry archives carry both under sdist.
			if p.SDist.URL == "" {
				p.SDist.URL = p.Source["url"]
			}
			if !valid(*p.SDist) {
				return false, bad
			}
			public = false
		}
		for _, wheel := range p.Wheels {
			if !valid(wheel) {
				return false, bad
			}
		}
	}
	return public, nil
}

// buildIsolated uses the same per-key lease and atomic publication as a wheel
// image. The supervisor's plan and custody never sit in the writable subtree.
func (c *Cache) buildIsolated(ctx context.Context, req contract.EnvRequest, logs io.Writer) (_ marker, err error) {
	// Classify after cleanup. A killed helper may report only its signal,
	// while a recorded installer exit still describes a completed failure.
	defer func() {
		if canceled := ctx.Err(); canceled != nil && !errors.Is(err, errBuildStepStillRunning) && !IsInstallerExit(err) && !hostRefusal(err) {
			err = canceled
		}
	}()
	r := req.Recipe
	public, err := imageRecipeScope(r)
	if err != nil {
		return marker{}, invalidRecipe(err)
	}
	lock := readInstallerLock(r, "uv")
	if err := lock.preflight(pinnedUVVersion); err != nil {
		return marker{}, err
	}
	stage := c.buildStage(r.Key)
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
	write := c.buildWrite(ctx, r.Key, req.AttemptOnly)
	if req.Spare() {
		write = files.WithSpare(write) // it must not evict what production reads
	}
	var hold contract.DiskReservation
	reserve := func() (err error) {
		if c.sweep != nil {
			hold, err = c.sweep.Reserve(write,
				contract.DiskWrite{Path: backing, Bytes: staging},
				contract.DiskWrite{Path: publish, Bytes: staging})
		}
		return err
	}
	release := func() {
		if hold != nil {
			hold.Release()
			hold = nil
		}
	}
	if err := reserve(); err != nil {
		return marker{}, err
	}
	// Release after staging cleanup. A volume left to a running installer
	// is sealed first, so it can't write unreserved space.
	defer func() { release() }()
	var mounted *buildVolume // nil while the build writes to the worker's own disk
	var usedVolume bool
	// Attempt-owned caches are removed with the attempt. Their cleanup has
	// no shared cache recovery to fence a detached-but-still-open image.
	backgroundEject := runtime.GOOS == "darwin" && !req.AttemptOnly && c.measurements == nil
	committed := false
	keepStage := func(rename func() error, bytes uint64) error {
		written, probeErr := allocatedBytes(backing)
		if probeErr != nil && mounted != nil {
			written = mounted.written
		}
		// RecoverBuilds restores this allowance after a worker restart.
		recordErr := os.WriteFile(filepath.Join(stage, buildCleanupBudgetFile), strconv.AppendUint(nil, staging, 10), 0600)
		if rename != nil {
			if err := errors.Join(probeErr, recordErr); err != nil {
				return err
			}
			return files.PublishWithStagingHold(hold, staging, written, bytes, rename)
		}
		// This copy is on the worker's disk, outside the staged mount.
		// If it cannot be removed yet, keep it charged as private work.
		if err := os.RemoveAll(publish); err != nil {
			files.KeepPrivateHold(hold)
			return errors.Join(err, recordErr)
		}
		files.KeepStagingHold(hold, staging, written)
		return recordErr
	}
	finished := freeOnceCanceled(ctx, stage)
	defer func() {
		var pending *BuildCleanupPending
		if errors.As(err, &pending) {
			// The late exit owns this folder through detach. The recipe is
			// free: another build of it works in a folder of its own.
			done := c.leaveBehind(stage)
			free := func() {}
			if mounted == nil || runtime.GOOS == "darwin" {
				free, release = release, free // it may still write what it was granted
			}
			pending.cleanup = func(ctx context.Context) error {
				err := removeBuildStage(ctx, stage)
				if err == nil {
					finished() // before a new build can have this folder
					done()
					free()
				}
				return err
			}
			if mounted != nil {
				if open := mounted.seal(context.WithoutCancel(ctx)); open != nil {
					log.Printf("worker: isolated environment %s: could not seal its build volume: %.1024q", short(r.Key), open.Error())
				}
			}
		}
		if runtime.GOOS == "darwin" && hold != nil && !committed {
			switch {
			case backgroundEject && usedVolume || pending != nil && mounted != nil:
				if err := keepStage(nil, 0); err != nil {
					log.Printf("worker: isolated environment %s: could not settle its staging hold: %.1024q", short(r.Key), err.Error())
				}
			case pending != nil:
				files.KeepPrivateHold(hold) // the late installer can still use its host allowance
			}
		}
		if pending != nil {
			return // unfinished: its installer may be waiting on the volume
		}
		defer finished()
		if backgroundEject && usedVolume {
			free := release
			release = func() {}
			c.clearBuildStageLater(context.WithoutCancel(ctx), stage, func(ctx context.Context) error {
				return removeBuildStage(ctx, stage)
			}, free)
			return
		}
		if cleanup := removeBuildStage(ctx, stage); cleanup != nil {
			if ctx.Err() != nil {
				log.Printf("worker: isolated environment %s: staging cleanup deferred: %.1024q", short(r.Key), cleanup.Error())
			} else {
				err = errors.Join(err, cleanup)
			}
		}
	}()
	volume := filepath.Join(stage, "work")
	// Grant only a child of the mounted filesystem. Its writable path
	// ceases to exist if the mount goes away.
	work := filepath.Join(volume, "build")
	image := filepath.Join(work, "image")
	environ := buildEnv(work, work)
	environ["HOME"] = work
	environ["UV_PYTHON_INSTALL_DIR"] = filepath.Join(image, "python")
	environ["UV_PROJECT_ENVIRONMENT"] = filepath.Join(image, "venv")
	environ["UV_PYTHON_PREFERENCE"] = "only-managed"
	environ["UV_NO_CONFIG"] = "true"
	environ["GIT_CONFIG_NOSYSTEM"] = "1"
	environ["GIT_TERMINAL_PROMPT"] = "0"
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
	var uv string
	prepare := func() error {
		if err := os.MkdirAll(image, 0700); err != nil {
			return isolationSetupFailure(contract.BuildDiagnosticStaging, err)
		}
		for name, data := range r.Files {
			if err := os.WriteFile(filepath.Join(work, name), data, 0600); err != nil {
				return isolationSetupFailure(contract.BuildDiagnosticStaging, err)
			}
		}
		if uv, err = installer.stage(ctx, volume); err != nil {
			return isolationSetupFailure(contract.BuildDiagnosticMissingTool, err)
		}
		// The sandbox makes TMPDIR the build's HOME. Write there only now, before
		// package code can replace the directory with a link.
		if err := writeBuildConfig(environ["TMPDIR"]); err != nil {
			return isolationSetupFailure(contract.BuildDiagnosticStaging, err)
		}
		return nil
	}
	start := time.Now()
	m := marker{Key: r.Key, RecipeKey: RecipeKey(r), Backend: r.Backend, IsolatedBuild: true, WheelRecordsChecked: true,
		Activation: map[string]string{"PATH": "venv/bin", "VIRTUAL_ENV": "venv"}}
	phase := func(name string) {
		if req.BuildPhase != nil {
			req.BuildPhase(name)
		}
	}
	defer foregroundBuildPhase(req, "")
	// The first size is a guess: a lock can leave out the size of its largest
	// wheels. The volume takes more room from the machine as the installer needs
	// it, for itself and for the copy it publishes. Near the end of that room,
	// take what is left.
	extend := func(bytes uint64) error {
		reserve := func(bytes uint64) (uint64, error) {
			more := mounted.releasable(bytes)
			if more == 0 {
				return 0, files.ErrNoRoom
			}
			return more, files.Grow(write, hold, map[string]uint64{backing: more, publish: more})
		}
		more, err := reserve(bytes)
		if errors.Is(err, files.ErrNoRoom) {
			if left := min(bytes, files.ReservationRoom(err, 0)/2) / volumeUnit * volumeUnit; left > 0 {
				more, err = reserve(left)
			}
		}
		if err != nil {
			return err
		}
		err = mounted.grow(more)
		staging = mounted.bytes
		return err
	}
	step := func(environ map[string]string, args ...string) error {
		phase("install")
		reading, err := c.runIsolatedBuildStep(ctx, stage, work, uv, append([]string{uv, "--no-progress"}, args...), environ, req, lock)
		m.CPUSeconds += reading.CPUSeconds
		return err
	}
	run := func(environ map[string]string, args ...string) error {
		for {
			before := staging
			stop := keepRoom(mounted, extend)
			err := step(environ, args...)
			if failed := stop(); failed != nil {
				log.Printf("worker: isolated environment %s: could not grow its build volume: %.1024q", short(r.Key), failed.Error())
			}
			var failure *contract.CauseError
			full := errors.As(err, &failure) && failure.Cause.DetailCode == contract.BuildDiagnosticDiskLimit && ctx.Err() == nil
			if full {
				// The installer outran the growth. It keeps what it finished, so
				// repeat the step once the volume is much larger.
				if short := extend(staging); short != nil && !errors.Is(short, files.ErrNoRoom) {
					return short
				}
			}
			if staging > before {
				fmt.Fprintf(logs, "environment %s: grew its build volume from %d to %d MiB\n", short(r.Key), before>>20, staging>>20)
				c.recordBytes(sizeKey(r), staging) // a build stopped from here on starts at this size
			}
			if !full || staging-before < before/4 {
				return err
			}
		}
	}
	fmt.Fprintf(logs, "environment %s: building in isolation\n", short(r.Key))
	python := filepath.Join(image, "venv", "bin", "python")
	mount := func() error {
		capacity := staging
		if c.fixedStaging == 0 {
			var err error
			if capacity, err = c.buildCapacity(staging); err != nil {
				return err
			}
		}
		var err error
		usedVolume = true
		if mounted, err = c.mountBuildVolume(ctx, stage, staging, capacity, hold, req.Share); err != nil {
			if errors.Is(err, syscall.ENOSPC) {
				return err
			}
			return isolationSetupFailure(contract.BuildDiagnosticStaging, err)
		}
		return prepare()
	}
	// again clears the work folder for another way to install. That needs the
	// whole first reservation, which may evict the archives this way kept.
	again := func() error {
		if err := detachBuildVolume(ctx, stage, unmountBuildVolume); err != nil {
			return isolationSetupFailure(contract.BuildDiagnosticStaging, err)
		}
		mounted = nil
		if err := errors.Join(os.RemoveAll(volume), os.RemoveAll(backing)); err != nil {
			return isolationSetupFailure(contract.BuildDiagnosticStaging, err)
		}
		usedVolume = false
		release()
		return reserve()
	}
	var installed bool
	var unpacked uint64 // the most that the archives so far take
	linked := c.keepsWheels(req) && linkedRequirements(string(r.Files["requirements.txt"]))
	wheelOnly := c.keepsWheels(req) && publicPythonRecipe(r)
	mixedLock := runtime.GOOS == "linux" && c.keepsWheels(req) && !wheelOnly &&
		publicUVLock(r.Files["uv.lock"], r.Files["pyproject.toml"], true) && publicWheelIn(r.Files["uv.lock"])
	// uv gets no archive before the machine has reserved its unpacked
	// contents and any copy that uv needs to install them. The worker's
	// own disk takes it then, many times faster than a volume does, and
	// the image needs no second copy.
	installWheels := func(built *sourceWheels) error {
		if err := prepare(); err != nil {
			return err
		}
		budget := &wheelBudget{hold: hold, path: publish, write: write, unsized: staging, held: 2 * staging, total: stagingBase,
			grew: func(held uint64) { c.recordBytes(sizeKey(r), held/2) }} // a build stopped from here on starts at this size
		err := step(environ, "venv", "--no-project", "--python", r.Python, environ["UV_PROJECT_ENVIRONMENT"])
		if err == nil {
			budget.hardlinks = wheelHardlinks(environ)
			stop := budget.charge(volume, environ["UV_PROJECT_ENVIRONMENT"])
			installed, err = c.syncPinnedWheels(ctx, req, pinnedInstall{recipe: r, dir: work, scratch: stage, python: python, env: environ,
				logs: logs, run: step, budget: budget, built: built})
			stop()
		}
		unpacked = budget.total
		if err == nil && !installed {
			return again()
		}
		return err
	}
	if wheelOnly || linked && !gitRequirement.Match(r.Files["requirements.txt"]) {
		err = installWheels(nil)
	}
	if err == nil && !installed && (linked || mixedLock) {
		// Only the packages without a wheel need the volume, which costs far
		// more for each file. The rest is most of the image.
		if err = mount(); err != nil {
			return marker{}, err
		}
		in := pinnedInstall{recipe: r, dir: work, scratch: stage, python: python, env: environ, logs: logs, run: run}
		if c.sweep != nil {
			in.reserveSource = func(path string, bytes uint64) (func(), error) {
				hold, err := c.sweep.Reserve(write, contract.DiskWrite{Path: path, Bytes: bytes, NoEvict: true})
				if err != nil {
					return nil, err
				}
				return hold.Release, nil
			}
		}
		build := buildSourceWheels
		if mixedLock {
			build = buildLockedSourceWheels
		}
		built, failure := build(ctx, in)
		if err = failure; err == nil {
			if err = again(); err == nil && built != nil {
				m.CompiledHere = built.compiled
				err = installWheels(built)
			}
		}
	}
	if err == nil && !installed {
		if err := mount(); err != nil {
			return marker{}, err
		}
		switch path.Base(r.LockFile) {
		case "uv.lock", "pyproject.toml":
			if c.keepsWheels(req) && !publicPythonRecipe(r) && publicWheelIn(r.Files["uv.lock"]) {
				// A package with no wheel is built here, on the volume. uv
				// keeps the others' downloads there too, and a stopped build
				// loses them, so install those from the worker's archives.
				if err = run(environ, "venv", "--no-project", "--python", r.Python, environ["UV_PROJECT_ENVIRONMENT"]); err == nil {
					_, err = c.syncPinnedWheels(ctx, req, pinnedInstall{recipe: r, dir: work, scratch: stage, python: python, env: environ,
						unsized: staging, logs: logs, run: run, partial: true})
				}
				if err != nil {
					break
				}
			}
			err = run(environ, "sync", "--frozen", "--no-dev", "--no-install-project", "--no-editable", "--python", r.Python)
		case "requirements.txt":
			err = run(environ, "venv", "--no-project", "--python", r.Python, environ["UV_PROJECT_ENVIRONMENT"])
			if err == nil {
				args := []string{"pip", "sync", "--python", python}
				if public {
					args = append(args, "--only-binary", ":all:")
				}
				err = run(environ, append(args, "requirements.txt")...)
			}
		}
	}
	if errors.Is(err, errNoUnpackRoom) {
		// The machine had no more room to give. Wait until it does.
		return marker{}, c.recordDiskOverage(r, staging, max(contract.AddBytes(staging, staging/4), unpacked/2), err)
	}
	if err != nil {
		var failure *contract.CauseError
		if errors.As(err, &failure) && failure.Cause.DetailCode == contract.BuildDiagnosticDiskLimit {
			// The machine had no more room to give. Wait until it does.
			next := contract.AddBytes(staging, staging/4)
			if mounted != nil && mounted.releasable(volumeUnit) == 0 {
				next = outgrown(staging, hold) // the volume was the limit
			}
			return marker{}, c.recordDiskOverage(r, staging, next, err)
		}
		return marker{}, err
	}
	var used uint64
	if mounted != nil {
		free, _, err := localfs.Usage(volume)
		if err != nil {
			return marker{}, err
		}
		used = staging - min(staging, free)
		wheels, err := wheelsBuiltHere(ctx, environ["UV_CACHE_DIR"])
		if err != nil {
			return marker{}, err
		}
		m.CompiledHere = compiledHere(wheels)
	}
	if runtime.GOOS == "linux" {
		// Drop the cache's names after measuring staging. Verification
		// must still reject every remaining hard link in the image.
		if err := os.RemoveAll(filepath.Join(work, "downloads")); err != nil {
			return marker{}, err
		}
	}
	// Check names and file types before any privileged read of a build result.
	check := func() error {
		phase("verify")
		err := validateIsolatedTree(ctx, image)
		if err == nil {
			err = checkWheelRecords(ctx, image, m)
		}
		if err != nil {
			return buildFailure(contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticIntegrity, err)
		}
		return nil
	}
	if err := check(); err != nil {
		return marker{}, err
	}
	phase("compile")
	// The image is complete. Whatever the compile runs out of, it is published
	// with the bytecode it has.
	copies, need := uint64(0), uint64(0) // reserved for the published copy, and what it takes with bytecode
	if mounted != nil {
		copies = staging
		if need, _, err = isolatedPublishBytes(ctx, image, nil); err != nil {
			return marker{}, err
		}
	}
	if need, err = withBytecode(ctx, image, need); err != nil {
		return marker{}, err
	}
	if need > copies {
		if err = files.Grow(write, hold, map[string]uint64{publish: need - copies}); err == nil {
			copies = need
		}
	}
	if err == nil {
		var reading contract.AttemptReading
		reading, err = c.runIsolatedBuildStep(ctx, stage, work, uv, []string{python, "-I", "-S", "-c", compileImage, image, imageRoot, compileSeconds}, environ, req, lock)
		m.CPUSeconds += reading.CPUSeconds
	}
	if err != nil {
		var refused *contract.CauseError
		if ctx.Err() != nil || errors.Is(err, errBuildStepStillRunning) ||
			errors.As(err, &refused) && refused.Cause.Code == contract.CauseContactLost {
			return marker{}, err
		}
		fmt.Fprintf(logs, "environment %s: compiling stopped, so some files have no bytecode: %v\n", short(r.Key), err)
	}
	if err := check(); err != nil {
		return marker{}, err
	}
	phase("relocate")
	dst := c.envDir(r.Key)
	// Calculate the relocated contents before allocating the publication
	// tree. Each file is copied directly to its final size.
	relocated := make(map[string][]byte)
	resolvedImage, err := filepath.EvalSymlinks(image)
	if err != nil {
		return marker{}, err
	}
	err = relocatePython(ctx, image, image, dst, func(name string, contents []byte) error {
		resolved, err := filepath.EvalSymlinks(name)
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(resolvedImage, resolved)
		if err != nil {
			return err
		}
		relocated[filepath.ToSlash(relative)] = contents
		return nil
	})
	if err != nil {
		return marker{}, err
	}
	copyBytes, imageBytes, err := isolatedPublishBytes(ctx, image, relocated)
	if err != nil {
		return marker{}, err
	}
	m.Bytes = imageBytes
	if mounted == nil {
		for name, contents := range relocated {
			if err := overwrite(filepath.Join(image, filepath.FromSlash(name)), contents); err != nil {
				return marker{}, err
			}
		}
		phase("publish")
		m.measure(req, start)
		if err := c.publishImageTree(ctx, image, m, logs); err != nil {
			return marker{}, err
		}
		c.recordBytes(r.Key, max(measured, copyBytes))
		return m, nil
	}
	if copyBytes > copies && files.Grow(write, hold, map[string]uint64{publish: copyBytes - copies}) != nil {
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
	if err := c.copyBuildPublication(ctx, req.Share, publish, image, relocated, allocatePublication); err != nil {
		return marker{}, err
	}
	rename := os.Rename
	if backgroundEject && hold != nil {
		rename = func(from, to string) error {
			err := keepStage(func() error { return os.Rename(from, to) }, m.Bytes)
			committed = err == nil
			return err
		}
	}
	// The verified copy lives on the worker's disk. The old build volume
	// cannot change it and can be cleared after publication on macOS.
	if !backgroundEject {
		if err := detachBuildVolume(ctx, stage, unmountBuildVolume); err != nil {
			if canceled := ctx.Err(); canceled != nil {
				return marker{}, canceled
			}
			return marker{}, isolationSetupFailure(contract.BuildDiagnosticStaging, err)
		}
	}
	if err := c.publishImageTreeWithRename(ctx, publish, m, logs, rename); err != nil {
		return marker{}, err
	}
	// Keep learned headroom for transient installer files on future rebuilds.
	c.recordBytes(r.Key, max(measured, copyBytes, used+used/8))
	return m, nil
}

// keepRoom grows a volume ahead of the installer writing to it, until the
// returned function stops it and reports the last failure other than a full
// machine.
func keepRoom(v *buildVolume, extend func(uint64) error) func() error {
	const ahead = 1 << 30
	quit, done := make(chan struct{}), make(chan error, 1)
	go func() {
		var failed error
		var refused time.Time
		look := time.NewTicker(100 * time.Millisecond)
		defer look.Stop()
		for {
			select {
			case <-quit:
				done <- failed
				return
			case <-look.C:
			}
			free, _, err := localfs.Usage(v.work)
			if err == nil {
				err = v.charge()
			}
			if err == nil && free < min(ahead, v.bytes/2) && time.Since(refused) > time.Second {
				if err = extend(ahead); err != nil {
					refused = time.Now()
				}
			}
			if err != nil && !errors.Is(err, files.ErrNoRoom) {
				failed = err
			}
		}
	}()
	return func() error {
		close(quit)
		return <-done
	}
}

func (c *Cache) copyBuildPublication(ctx context.Context, weight int, dest, source string, replacements map[string][]byte, reserve func(int64, func() (bool, error)) (bool, error)) error {
	if r, ok := c.run.(interface {
		CopyBuildPublication(context.Context, int, string, string, map[string][]byte, func(int64, func() (bool, error)) (bool, error)) error
	}); ok {
		return r.CopyBuildPublication(ctx, weight, dest, source, replacements, reserve)
	}
	var allocate func(*os.File, int64) (bool, error)
	if reserve != nil {
		allocate = func(f *os.File, size int64) (bool, error) {
			return reserve(size, func() (bool, error) { return localfs.Preallocate(f, size) })
		}
	}
	return localfs.CopyDiskTree(ctx, dest, os.DirFS(source), replacements, allocate)
}

// sizeKey keeps a corrected size apart from the last published one while
// workers that only know the all-platform estimate can still read it.
func sizeKey(r contract.EnvironmentRecipe) string {
	if r.AllPlatformStagingEstimate != 0 {
		return stagingRetryPrefix + r.Key
	}
	return r.Key
}

func (c *Cache) recordDiskOverage(r contract.EnvironmentRecipe, staging, need uint64, err error) error {
	failure := buildFailure(contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticDiskLimit, err)
	if need > staging && c.recordBytes(sizeKey(r), need) == nil {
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

func (c *Cache) runIsolatedBuildStep(ctx context.Context, stage, work, uv string, argv []string, environ map[string]string, req contract.EnvRequest, lock installerLock) (contract.AttemptReading, error) {
	reading, output, err := runInstaller(ctx, req, argv[0] == uv, "", environ, func(output *installerOutput, environ map[string]string) (contract.AttemptReading, error) {
		tmp := environ["TMPDIR"]
		spec := contract.ProcessSpec{
			// A delayed kill must keep targeting the old build's cgroup even
			// if another launch later uses the same stage.
			Ref:     contract.AttemptRef{Job: "env-" + rand.Text()},
			Dirs:    contract.AttemptDirs{Root: stage, Work: work, Tmp: tmp, Scratch: tmp},
			Workdir: work, Command: argv, Env: environ, ReadRoots: []string{uv},
			IsolatedBuild: true, Network: true, OOMScoreAdj: req.OOMScoreAdj,
			Background: req.BackgroundRAM > 0, MemoryLimit: req.BackgroundRAM, Logs: output, Share: req.Share,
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
func isolatedPublishBytes(ctx context.Context, image string, relocated map[string][]byte) (reservation, payload uint64, err error) {
	reservation = allocationBytes(0) // ready marker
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
		if len(relocated) != 0 {
			relative, err := filepath.Rel(image, name)
			if err != nil {
				return err
			}
			if contents, ok := relocated[filepath.ToSlash(relative)]; ok {
				size = int64(len(contents))
			}
		}
		if entry.Type().IsRegular() {
			payload = contract.AddBytes(payload, uint64(size))
		}
		reservation = contract.AddBytes(reservation, allocationBytes(uint64(size)))
		return nil
	})
	return reservation, payload, err
}

// allocationBytes is the room a file of size can take with its metadata.
func allocationBytes(size uint64) uint64 {
	const block = 16 << 10
	return contract.AddBytes(contract.AddBytes(size, block-1)/block*block, block)
}

// Attempts run from views that are thrown away, so an image without bytecode
// is compiled again at every start. compileImage does the work of python -m
// compileall, whose own workers either start a fresh Python each, slow while the
// standard library has no bytecode, or need a socket in a temporary directory
// too deep for a socket's name. The path it records is neutral: Python replaces
// it on import, and the files can be shared and moved. A checked hash still
// notices a source file the attempt edits. Files that arrived compiled carry a
// source time the published copy won't have, so they are compiled again.
// Packages ship templates that do not compile, and an image works without
// bytecode, so only a build that has to stop fails on this. Each worker takes
// about 45 MiB, and more than eight save little.
const compileImage = `import compileall, multiprocessing, os, py_compile, sys
from concurrent.futures import ProcessPoolExecutor, wait
def compiled(names):
    return all([compileall.compile_file(name, force=True, quiet=1, stripdir=sys.argv[1], prependdir=sys.argv[2],
        invalidation_mode=py_compile.PycInvalidationMode.CHECKED_HASH) for name in names])
names = sorted((os.path.join(d, f) for d, _, files in os.walk(sys.argv[1]) for f in files if f.endswith(".py")),
    key=lambda name: ("site-packages" in name, name))
with ProcessPoolExecutor(min(8, os.cpu_count() or 1), mp_context=multiprocessing.get_context("fork")) as pool:
    work = [pool.submit(compiled, names[i:i+16]) for i in range(0, len(names), 16)]
    done, late = wait(work, timeout=float(sys.argv[3]))
    pool.shutdown(cancel_futures=True)
    if not all([w.result() for w in done]):
        print("the files named above have no bytecode")
    if late:
        print("compiled", len(done), "of", len(work), "parts in the time a build has for it")`

// The first job waits for the compile. Each start saves about two seconds of
// processor time, and half of all environments start 14 times within a day, so
// starting more files after this would not pay off. Those under way still
// finish. An idle machine needs 2 to 12 seconds. The standard library, which
// every start imports, comes first.
const compileSeconds = "30"

// withBytecode adds the room that the image's compiled files can take.
func withBytecode(ctx context.Context, image string, bytes uint64) (uint64, error) {
	err := filepath.WalkDir(image, func(name string, entry fs.DirEntry, err error) error {
		if err := errors.Join(err, ctx.Err()); err != nil || !entry.Type().IsRegular() || filepath.Ext(name) != ".py" {
			return err
		}
		info, err := entry.Info()
		if err == nil {
			bytes = contract.AddBytes(bytes, allocationBytes(uint64(info.Size())))
		}
		return err
	})
	return bytes, err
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
