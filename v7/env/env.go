// Package env builds locked environments per machine, derives extension
// qualification from what is on disk, compiles specs into variants, and
// answers the read-only resolve and portability advice.
//
// Qualification is never a stored verdict that can go stale: a variant is
// qualified on this machine while its environments are present and its
// check passed against the bundled baseline on devices whose fingerprints
// still match. Anything missing is preparation, which Prepare does on
// demand: evict an environment or change a driver, and the next Prepare
// rebuilds or rechecks by itself (#2832).
package env

import (
	"bytes"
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
	"maps"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/anygpu"
	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	"mycelium/v7/procenv"
)

// Cache is one machine's environment cache under root:
//
//	envs-v2/KEY/                  a build at its permanent path
//	envs-v2/KEY/.myce-env.json    an atomically published completed build
//	envs-v2/KEY/.myce-checks/     passed qualification checks
//	ext/DIGEST/                 an extension's files, for checks and builds
//	downloads/                  the package managers' download caches
type Cache struct {
	// A disposable worker has no successor to clean up an interrupted
	// mount. Its probe process owns the volume through detach and removal.
	DevVolumeProbe func(context.Context, string) error
	DevViewProbe   func(context.Context, ViewProbe) error

	root            string
	run             contract.Runner
	replayGrant     time.Time // only for a recovered attempt's private installers
	sweep           contract.Sweeper
	clock           contract.Clock
	public          *Cache
	project         *Cache
	buildsIsolated  atomic.Bool // the last IsolatedBuildStatus passed
	sharedWheels    *Cache
	pixiFallback    func()
	pixiArchives    *Cache // only for private attempts allowed to retain public downloads
	getProjectWheel func(context.Context, string, contract.FileRef, string) error
	images          ImageShare    // publishes and fetches built images; nil keeps them local
	shareSlot       chan struct{} // one image upload at a time per machine
	cloneTree       func(context.Context, string, string) string
	publish         func(context.Context, string, func() error) error
	stagingRevision atomic.Uint64
	fixedStaging    uint64 // tests: build volume size instead of the recipe's

	packages     sync.RWMutex // shared prepares exclude retirement of auxiliary package trees
	mu           sync.Mutex
	inUse        map[string]int
	usersChanged chan struct{}
	recovered    int // adopted commands can still open paths from either cache layout
	keyLock      map[string]chan struct{}
	leftovers    map[string]*Leftover // build folders an unfinished installer still owns
	buildStops   *buildStopReports    // shared by all build caches for this worker
	buildTools   *Cache               // worker-owned pinned tools for scoped builds
	measurements *Cache               // attempt-only builds keep size estimates outside the attempt

	downloadSizes        sync.Map // download cache folder -> measuredDownloads
	evictedDownloadSizes sync.Map // detached path -> charged bytes until removed

	attemptFailures sync.Map // check ID -> check, negative route evidence for this process only

	viewMu      sync.Mutex // serializes capability proofs
	viewStorage []viewStorage
}

const (
	envsDir        = "envs-v2"
	retiredEnvsDir = "envs"
	markerFile     = ".myce-env.json"
	pythonDir      = "python" // the Pythons uv installed, shared by environments
)

// stepFile, in a build folder, holds the custody of the build step under
// way, so a later worker process can find a step that outlived its own.
const stepFile = ".myce-build-step.json"

const npmBuildVersion = 1

// pixiBuildVersion 1 records the activation Pixi reports. Earlier Pixi
// builds put only bin/ on PATH, which hid tools packages install elsewhere.
const pixiBuildVersion = 1

// marker is written last into a built environment: the build is complete.
type marker struct {
	GoCacheVersion      int               `json:"go_cache_version,omitempty"` // preparation considered, including a cold fallback
	NPMBuildVersion     int               `json:"npm_build_version,omitempty"`
	PixiBuildVersion    int               `json:"pixi_build_version,omitempty"`
	Key                 string            `json:"key"`
	Backend             string            `json:"backend"`
	Activation          map[string]string `json:"activation"`          // values relative to the environment dir
	Variables           map[string]string `json:"variables,omitempty"` // exact values; {root} is the environment dir
	Bytes               uint64            `json:"bytes"`
	Build               time.Duration     `json:"build"`
	PrepareID           string            `json:"prepare_id,omitempty"`
	PeakBytes           uint64            `json:"peak_bytes"`
	CPUSeconds          float64           `json:"cpu_seconds"`
	Public              bool              `json:"public,omitempty"`
	WheelDigests        []string          `json:"wheel_digests,omitempty"` // verified archives installed in this image
	WheelRecordsChecked bool              `json:"wheel_records_checked,omitempty"`
	IsolatedBuild       bool              `json:"isolated_build,omitempty"`
	CompiledHere        bool              `json:"compiled_here,omitempty"` // a package was compiled on this machine and may not run on another
	RecipeKey           string            `json:"recipe_key,omitempty"`    // unscoped recipe for registered image protection
}

// check records one passed qualification and what it ran against.
type check struct {
	Revision  int               `json:"revision,omitempty"` // comparison rule used for a pass
	Extension string            `json:"extension"`          // digest
	Variant   string            `json:"variant"`            // contract.VariantKey
	Devices   map[string]string `json:"devices"`            // device ID -> fingerprint at check time
	Host      string            `json:"host,omitempty"`     // host fingerprint at check time
	At        time.Time         `json:"at"`
	Failed    string            `json:"failed,omitempty"` // a failed check's finding (failedDir)
	// Translation is the version of package anygpu that a rebuilt variant was
	// checked under. The check says nothing about another.
	Translation string `json:"translation,omitempty"`
}

var _ contract.Environments = (*Cache)(nil)

// ErrQualification identifies a failure in the extension's check itself.
var ErrQualification = errors.New("extension qualification failed")

type qualificationError struct {
	err  error
	tail []byte
}

func (e *qualificationError) Error() string { return e.err.Error() }
func (e *qualificationError) Unwrap() error { return e.err }

// QualificationOutput returns the job-private output kept for the attempt
// that actually ran the unsuccessful check.
func QualificationOutput(err error) []byte {
	var failure *qualificationError
	if errors.As(err, &failure) {
		return failure.tail
	}
	return nil
}

// New opens the cache at root and registers it with the machine's sweep.
func New(root string, sweep contract.Sweeper, run contract.Runner) contract.Environments {
	return newCacheWithClock(root, sweep, run, contract.SystemClock{})
}

func NewWithProjectWheels(root string, sweep contract.Sweeper, run contract.Runner,
	get func(context.Context, string, contract.FileRef, string) error, images ImageShare) contract.Environments {
	c := newCacheWithClock(root, sweep, run, contract.SystemClock{})
	c.project = newCacheAt(ProjectWheelCache(root), sweep, run, c.clock)
	c.project.buildStops = c.buildStops
	c.project.sharedWheels, c.project.getProjectWheel = c.public, get
	c.public.buildTools, c.project.buildTools = c, c
	c.project.publish = c.publish
	if images != nil {
		slot := make(chan struct{}, 1)
		c.public.images, c.project.images = images, images
		c.public.shareSlot, c.project.shareSlot = slot, slot
	}
	return c
}

func (c *Cache) SupportsWheelImages() bool {
	protected, ok := c.run.(interface{ ProtectsWheelImages() bool })
	return c.project != nil && c.project.getProjectWheel != nil && ok && protected.ProtectsWheelImages()
}

func (c *Cache) hasIsolatedBuildRuntime() bool {
	runner, ok := c.run.(interface{ IsolatesBuilds() bool })
	return c.project != nil && ok && runner.IsolatesBuilds()
}

func (c *Cache) isolatedBuildPrerequisite(checkStaging bool) *contract.CauseError {
	if !c.hasIsolatedBuildRuntime() {
		cause := isolationSetupFailure(contract.BuildDiagnosticSandbox, nil)
		cause.Cause.Reason = "worker has no isolated build runtime"
		return cause
	}
	if checkStaging {
		if reason := buildVolumeDependencyProblem(); reason != "" {
			cause := isolationSetupFailure(contract.BuildDiagnosticStaging, nil)
			cause.Cause.Reason = reason
			return cause
		}
	}
	return nil
}

// A runner across a process boundary can return just the public cause,
// without the underlying system error.
func preparationHeadroom(err error) *contract.Cause {
	cause := contract.Cause{Operation: "environment"}
	var failure *contract.CauseError
	if errors.As(err, &failure) {
		cause = failure.Cause
	}
	return cause.Headroom(err)
}

// IsolatedBuildStatus returns nil when the runtime and staging storage passed.
// The worker runs this off the check-in path while the qualification is pending.
func (c *Cache) IsolatedBuildStatus(ctx context.Context) *contract.Cause {
	failure := c.isolatedBuildPrerequisite(true)
	if failure == nil {
		cause := probeFailure(ctx, c.probeBuildVolume(ctx))
		c.buildsIsolated.Store(cause == nil)
		return cause
	}
	c.buildsIsolated.Store(false)
	return &failure.Cause
}

func probeFailure(ctx context.Context, err error) *contract.Cause {
	if err != nil {
		if canceled := ctx.Err(); canceled != nil && errors.Is(err, canceled) {
			return &contract.Cause{Code: contract.CauseIsolatedBuildUnavailable, Reason: "isolated build probe was canceled before qualification finished"}
		}
		if cause := preparationHeadroom(err); cause != nil {
			return cause
		}
		var failure *contract.CauseError
		if errors.As(err, &failure) && failure.Cause.Code == contract.CauseIsolatedBuildUnavailable {
			return &failure.Cause
		}
		return &isolationSetupFailure(contract.BuildDiagnosticStaging, err).Cause
	}
	return nil
}

func newCacheWithClock(root string, sweep contract.Sweeper, run contract.Runner, clock contract.Clock) *Cache {
	c := newCacheAt(root, sweep, run, clock)
	c.public = newCacheAt(filepath.Join(root, publicCacheDir), sweep, run, clock)
	c.public.buildStops = c.buildStops
	if protection, ok := run.(interface {
		PublishEnvironment(context.Context, string, func() error) error
	}); ok {
		c.publish, c.public.publish = protection.PublishEnvironment, protection.PublishEnvironment
	}
	return c
}

func (c *Cache) publishEnvironment(ctx context.Context, dir string, publish func() error) error {
	if c.publish != nil {
		return c.publish(ctx, dir, publish)
	}
	return publish()
}

func newCacheAt(root string, sweep contract.Sweeper, run contract.Runner, clock contract.Clock) *Cache {
	if clock == nil {
		clock = contract.SystemClock{}
	}
	c := &Cache{root: root, run: run, sweep: sweep, clock: clock, cloneTree: clonePublicTree,
		inUse: map[string]int{}, keyLock: map[string]chan struct{}{},
		buildStops: &buildStopReports{stops: make(map[*BuildCleanupPending]Leftover)}}
	if sweep != nil {
		sweep.Register(c)
	}
	return c
}

func (c *Cache) envDir(key string) string { return filepath.Join(c.root, envsDir, key) }

func (c *Cache) lockKey(key string) func() {
	unlock, _ := c.lockKeyContext(context.Background(), key)
	return unlock
}

func (c *Cache) keyGate(key string) chan struct{} {
	c.mu.Lock()
	defer c.mu.Unlock()
	gate := c.keyLock[key]
	if gate == nil {
		gate = make(chan struct{}, 1)
		c.keyLock[key] = gate
	}
	return gate
}

func (c *Cache) lockKeyContext(ctx context.Context, key string) (func(), error) {
	gate := c.keyGate(key)
	select {
	case gate <- struct{}{}:
		return func() { <-gate }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Cache) tryLockKey(key string) (func(), bool) {
	gate := c.keyGate(key)
	select {
	case gate <- struct{}{}:
		return func() { <-gate }, true
	default:
		return nil, false
	}
}

func readMarker(dir string) (marker, error) {
	var m marker
	b, err := os.ReadFile(filepath.Join(dir, markerFile))
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	return m, err
}

// The cache marker is the commit point. A crash after publication must
// leave the receipt and its duration together, including for wheel images.
func (m *marker) measure(req contract.EnvRequest, start time.Time) {
	m.Build = time.Since(start)
	if req.BuildReceipt != nil && m.Key == req.Recipe.Key {
		m.PrepareID = req.BuildReceipt()
	}
}

// Attempt-owned installers use the same disk admission without adding
// their working trees to retention.
func (c *Cache) privateCache(root string, logs io.Writer) *Cache {
	private := newCacheAt(root, nil, c.run, c.clock)
	private.buildStops = c.buildStops
	private.sweep, private.measurements, private.buildTools = c.sweep, c, c
	return private
}

// An attempt owns all its package managers, image scopes, extension files
// and checks. Use the host disk budget without registering any of these
// directories for eviction. Only size observations and pinned worker tools
// outlive this cache on disk. A failed route stays in memory.
func (c *Cache) attemptCache(root string) *Cache {
	scoped := func(path string, parent *Cache) *Cache {
		cache := newCacheAt(path, nil, c.run, c.clock)
		cache.buildStops = c.buildStops
		cache.sweep, cache.measurements = c.sweep, parent
		return cache
	}
	private := scoped(root, c)
	private.buildTools = c
	private.public = scoped(filepath.Join(root, publicCacheDir), c.public)
	if c.project != nil {
		private.project = scoped(ProjectWheelCache(root), c.project)
		private.project.sharedWheels, private.project.getProjectWheel = private.public, c.project.getProjectWheel
		private.public.buildTools, private.project.buildTools = c, c
	}
	return private
}

// Prepare makes the recipe's environment present (building it from the
// exact lock when missing) and verifies the selected variant's qualification
// for req.Target on req.Devices. HeldKeys names the shared holds the caller
// owns, including on view attachment failure so it can retry from the image.
func (c *Cache) Prepare(ctx context.Context, r contract.EnvRequest) (contract.Activation, error) {
	if r.Recipe.Retarget {
		r.ViewRoot = "" // a shared wheel image is keyed by the author's lock
	}
	ctx = procenv.WithBackground(ctx, r.SharedHost)
	routes := c
	if r.AttemptOnly {
		if r.PrivateRoot == "" {
			return contract.Activation{}, errors.New("attempt environment needs its own root")
		}
		c = c.attemptCache(r.PrivateRoot)
		r.PrivateRoot = ""
	} else {
		c.packages.RLock()
		defer c.packages.RUnlock()
	}
	if r.Lent && c.buildsIsolated.Load() {
		// The queue chose this recipe for the guest's machine. This one's own jobs
		// get the isolated image, whose Python can differ.
		kind := contract.MachineKind{OS: r.Target.OS, Arch: r.Target.Arch}
		r.Recipe = *contract.Variant{Target: r.Target, Environment: &r.Recipe}.ForInventory(contract.Inventory{
			Kind: kind, IsolatedEnvironmentBuilds: "ready", TargetedIsolatedStaging: true}).Environment
	}
	image := r.Recipe.LockedWheels() || r.Recipe.IsolatedImage()
	imageSidecar := slices.ContainsFunc(r.SidecarRecipes, isImageRecipe)
	if r.ViewRoot != "" && !r.ForceImageCopy && !image && r.Extension == nil {
		if c.public == nil {
			return contract.Activation{}, contract.ErrPublicViewUnavailable
		}
		if reason := publicWheelFinding(r.Recipe); reason != "" {
			return contract.Activation{}, viewUnavailable(reason)
		}
		runner, protects := c.run.(interface{ ProtectsPublicImages() bool })
		if protects && !runner.ProtectsPublicImages() {
			return contract.Activation{}, viewUnavailable("the worker cannot protect the shared wheel image cache")
		}
		view := r
		view.Recipe.Key = publicRecipeKey(r.Recipe)
		// Exact registry pins can acquire their hashes from the wheel broker.
		// The ordinary installer still owns only attempt-private storage.
		canResolve := r.PrivateRoot != "" && protects && c.sweep != nil &&
			r.RecordPublicEnvironment != nil && len(r.Recipe.Files["requirements.txt"]) != 0
		view.CacheOnly = r.CacheOnly || !canResolve
		act, err := c.public.preparePublic(ctx, view)
		if !errors.Is(err, contract.ErrPublicViewUnavailable) || r.CacheOnly || r.PrivateRoot != "" {
			return act, err
		}
		// A cold image can replace a cold shared install after its usual admission.
	}
	if runner, protects := c.run.(interface{ ProtectsPublicImages() bool }); r.Lent && !image && r.Extension == nil && c.public != nil &&
		publicWheelFinding(r.Recipe) == "" && (!protects || runner.ProtectsPublicImages()) {
		// What this machine's own jobs would use: the two may differ in their Python.
		view := r
		view.Recipe.Key, view.CacheOnly = publicRecipeKey(r.Recipe), true
		if act, err := c.public.preparePublic(ctx, view); !errors.Is(err, contract.ErrPublicViewUnavailable) {
			return act, err
		}
	}
	if r.PrivateRoot != "" && !image && !imageSidecar {
		c = c.privateCache(r.PrivateRoot, r.Logs)
		r.PrivateRoot = ""
		r.Recipe.PublicPackages = false
	}
	logs := r.Logs
	if logs == nil {
		logs = io.Discard
	}
	recipe := r.Recipe
	if r.Extension != nil {
		recipe = withExtensionFiles(recipe, r.Extension)
	}
	if err := contract.ValidationErrors(LockFindings(recipe)...); err != nil {
		return contract.Activation{}, invalidRecipe(err)
	}
	act, err := c.prepareRecipe(ctx, recipe, r, logs)
	if err != nil {
		return act, err
	}
	if r.Extension != nil {
		// r6.77's order: the variant's setup once per cache, then its check
		// run as the variant's execution (main env and sidecars, the check
		// command in place of the main one), then the job's command.
		if r.ViewRoot != "" && (image || imageSidecar) {
			r.ExtensionCache = r.ViewRoot + "-extension-cache"
		}
		var viewStartFailed bool
		if err = c.command(ctx, r, &act, logs); err == nil {
			err = c.setup(ctx, r, act, logs)
			// A warm hint can predate an upgrade or describe a sibling.
			// Consult the exact receipt even for a warm CPU launch.
			if err == nil {
				// A launch check's output belongs to its verdict. Capture it
				// until that verdict is known so a refusal can carry it.
				var output installerOutput
				checkLogs := logs
				if !r.Recheck && !r.PrivateOutput {
					checkLogs = struct{ io.Writer }{&output}
				}
				err = c.qualify(ctx, routes, r, act, checkLogs)
				if err != nil && qualificationFailure(err) {
					err = &qualificationError{err: fmt.Errorf("%w: %w", ErrQualification, err), tail: output.tail}
				} else if len(output.tail) > 0 {
					_, _ = logs.Write(output.tail)
				}
			}
			viewStartFailed = (act.Overlay != nil || len(act.SidecarOverlays) > 0) &&
				errors.Is(err, contract.ErrPublicViewUnavailable)
		}
		if err != nil {
			if errors.Is(err, contract.ErrImageCopyUnavailable) && ctx.Err() == nil {
				act.ViewReason = cmp.Or(act.ViewReason, ImageCopyUnavailableReason)
				err = LaunchFallbackFailure(err, ImageCopyUnavailableReason, r.ViewFailed)
			}
			act.CloseViews()
			if viewStartFailed {
				return contract.Activation{View: act.View, ViewReason: act.ViewReason,
					ViewStartFailed: true, Key: act.Key, HeldKeys: act.HeldKeys}, err
			}
			c.Release(act.HeldKeys...)
			return contract.Activation{View: act.View, ViewReason: act.ViewReason}, err
		}
	}
	return act, nil
}

func (c *Cache) prepareRecipe(ctx context.Context, recipe contract.EnvironmentRecipe, r contract.EnvRequest, logs io.Writer) (contract.Activation, error) {
	originalKey := recipe.Key
	if recipe.LockFile == "" && recipe.Binary == "" && len(recipe.Build) == 0 {
		// A native main command can use the host's tools directly. Keep
		// setup, checks and eviction in a cache scoped to this exact bundle
		// and target. Named environments still require an install recipe.
		var v contract.ExtensionVariant
		var ok bool
		if r.Extension != nil && recipe.Key == "" {
			v, ok = requestVariant(r)
		}
		if !ok || v.Execution.Main.Environment != "" {
			return contract.Activation{}, invalidRecipe(invalid("job_environment_invalid", "recipe requires either a lock file or a binary/build"))
		}
		recipe.Key = hash([]string{"native", r.Extension.Digest, contract.VariantKey(contract.Variant{Target: r.Target})})
		r.CacheOnly, r.ViewRoot = false, "" // image requirements still apply to the sidecars
	} else if recipe.Key == "" || recipe.LockedNPM() || ambiguousBundledBinary(recipe) {
		// A saved recipe may carry an old npm key or a key that only
		// identified the bundled binary by its basename. Running attempts
		// keep their original cache holds.
		recipe.Key = RecipeKey(recipe)
	}
	r.Recipe = recipe
	switch {
	case recipe.LockedWheels():
		return c.prepareLockedWheels(ctx, r)
	case recipe.IsolatedImage():
		// A cache-only activation uses a published image and needs no build volume.
		if failure := c.isolatedBuildPrerequisite(!r.CacheOnly); failure != nil {
			return contract.Activation{}, failure
		}
		cache, err := c.isolatedImageCache(recipe)
		if err != nil {
			return contract.Activation{}, invalidRecipe(err)
		}
		return cache.preparePublic(ctx, r)
	default:
		if r.ForceImageCopy {
			r.ViewRoot = "" // ordinary recipes retry through their regular installer
		}
		if r.PrivateRoot != "" {
			private := c.privateCache(r.PrivateRoot, r.Logs)
			r.CacheOnly = false
			r.ViewRoot = ""
			recipe.PublicPackages = false
			return private.acquire(ctx, recipe, r, logs)
		}
		act, err := c.acquire(ctx, recipe, r, logs)
		if err != nil && r.CacheOnly && originalKey != "" && originalKey != recipe.Key && ambiguousBundledBinary(recipe) {
			return c.acquireLegacyBinary(ctx, recipe, originalKey, r, logs)
		}
		return act, err
	}
}

// An older queue can grant a launch using an advertised basename key. Hold
// that cache while checking the installed bytes against the selected bundle.
func (c *Cache) acquireLegacyBinary(ctx context.Context, recipe contract.EnvironmentRecipe, key string, r contract.EnvRequest, logs io.Writer) (contract.Activation, error) {
	if len(recipe.Build) != 0 || recipe.LockFile != "" || key != recipeKey(recipe, "") {
		return contract.Activation{}, cacheMiss(key)
	}
	recipe.Key = key
	act, err := c.acquire(ctx, recipe, r, logs)
	if err != nil {
		return act, err
	}
	binary, err := os.ReadFile(filepath.Join(act.Dir, "bin", filepath.Base(recipe.Binary)))
	if err == nil && bytes.Equal(binary, recipe.Files["extension/"+recipe.Binary]) {
		return act, nil
	}
	c.Release(act.Key)
	return contract.Activation{}, cacheMiss(key)
}

func (c *Cache) isolatedImageCache(recipe contract.EnvironmentRecipe) (*Cache, error) {
	public, err := imageRecipeScope(recipe)
	if err != nil {
		return nil, err
	}
	if public {
		return c.public, nil
	}
	return c.project, nil
}

// command resolves an extension variant's main command and sidecars for
// one launch: placeholders filled from the environments they name (each
// built and held with the main one), the job's arguments appended (only the exact target's variant, never a fallback).
func (c *Cache) command(ctx context.Context, r contract.EnvRequest, act *contract.Activation, logs io.Writer) error {
	x := r.Extension
	v, ok := requestVariant(r)
	if !ok {
		return invalidRecipe(invalid("extension_variant_missing",
			fmt.Sprintf("extension %s@%s has no variant for %s/%s/%s", x.Name, x.Version, r.Target.OS, r.Target.Arch, r.Target.Platform)))
	}
	extDir, err := c.extensionDir(x)
	if err != nil {
		return err
	}
	act.ExtensionRoot = extDir
	main := v.Execution.Main
	if len(main.Command) == 0 {
		main.Command = x.Run // a single-recipe extension
	}
	cache := requestExtensionCache(r, *act)
	envs := map[string]contract.Activation{main.Environment: *act}
	recipes := r.SidecarRecipes
	for _, sc := range v.Execution.Sidecars {
		if _, done := envs[sc.Environment]; done || sc.Environment == "" {
			continue
		}
		recipe, ok := v.Environments[sc.Environment]
		if !ok {
			return invalidRecipe(invalid("job_environment_invalid", fmt.Sprintf("sidecar %s names missing environment %s", sc.Name, sc.Environment)))
		}
		recipe = extensionRecipe(recipe, x, r.Target.Platform)
		if len(recipes) > 0 {
			recipe, recipes = recipes[0], recipes[1:]
		}
		if err := contract.ValidationErrors(LockFindings(recipe)...); err != nil {
			return invalidRecipe(err)
		}
		req := r
		if r.ViewRoot != "" {
			req.ViewRoot = r.ViewRoot + "-sidecar-" + fmt.Sprint(len(act.SidecarRoots))
		}
		sa, err := c.prepareRecipe(ctx, recipe, req, logs)
		if isImageRecipe(recipe) {
			act.ViewReason = cmp.Or(sa.ViewReason, act.ViewReason)
		}
		if err != nil {
			return err
		}
		act.HeldKeys = append(act.HeldKeys, sa.HeldKeys...)
		act.SidecarRoots = append(act.SidecarRoots, sa.Dir)
		act.ImageCopies = append(act.ImageCopies, sa.ImageCopies...)
		if sa.Overlay != nil {
			if act.Overlay != nil && sa.Overlay.Image == act.Overlay.Image ||
				slices.ContainsFunc(act.SidecarOverlays, func(o contract.EnvironmentOverlay) bool { return o.Image == sa.Overlay.Image }) {
				sa.Overlay.Close()
			} else {
				act.SidecarOverlays = append(act.SidecarOverlays, *sa.Overlay)
			}
		}
		envs[sc.Environment] = sa
	}
	act.Command = append(expand(main.Command, extDir, cache, envs), r.Args...)
	act.Env = maps.Clone(act.Env)
	if act.Env == nil {
		act.Env = map[string]string{}
	}
	maps.Copy(act.Env, expandEnv(main.Env, extDir, cache, envs))
	act.Env[contract.EnvExtensionDir] = extDir
	act.Env[contract.EnvExtensionCache] = cache
	for _, sc := range v.Execution.Sidecars {
		sc.Command = expand(sc.Command, extDir, cache, envs)
		env := maps.Clone(envs[sc.Environment].Env)
		if env == nil {
			env = map[string]string{}
		}
		maps.Copy(env, expandEnv(sc.Env, extDir, cache, envs))
		sc.Env = env
		act.Sidecars = append(act.Sidecars, sc)
	}
	return nil
}

// expandEnv fills the argv placeholders in authored env values, as r6.77
// filled {extension} and {cache} in a variant's execution env.
func expandEnv(m map[string]string, extension, cache string, envs map[string]contract.Activation) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = expand([]string{v}, extension, cache, envs)[0]
	}
	return out
}

// extensionCache is {cache} and MYCE_EXTENSION_CACHE: r6.77's per-version
// extension cache. A single-recipe extension's environment is that cache
// (r6.77 built its venv there); a variant's environment is shared by every
// extension version with the same lock, so each version gets its own
// folder inside it, which the sweep removes with the environment.
func extensionCache(x *contract.Extension, act contract.Activation) string {
	if len(x.Variants) == 0 {
		return act.Dir
	}
	return filepath.Join(act.Dir, ".myce-extension", x.Name+"@"+x.Version)
}

func isImageRecipe(r contract.EnvironmentRecipe) bool { return r.IsolatedImage() || r.LockedWheels() }

func requestExtensionCache(r contract.EnvRequest, act contract.Activation) string {
	if r.ExtensionCache != "" {
		return r.ExtensionCache
	}
	return extensionCache(r.Extension, act)
}

// setup runs the variant's setup command once per extension cache, before
// its check or command, as r6.77 prepared an extension: with network, the
// build environment, the main environment's activation and the extension's
// folder and cache. A completed setup is recorded in the cache; a failed one
// leaves no record and runs again on the next launch.
func (c *Cache) setup(ctx context.Context, r contract.EnvRequest, act contract.Activation, logs io.Writer) error {
	x := r.Extension
	v, ok := requestVariant(r)
	if !ok {
		return nil // command reports the missing variant
	}
	argv := v.Setup
	if len(x.Variants) == 0 {
		argv = x.Setup
	}
	if len(argv) == 0 {
		return nil
	}
	extDir, err := c.extensionDir(x)
	if err != nil {
		return err
	}
	cache := requestExtensionCache(r, act)
	argv = expand(argv, extDir, cache, map[string]contract.Activation{v.Execution.Main.Environment: act})
	sum := sha256.Sum256([]byte(x.Digest + "\x00" + strings.Join(argv, "\x00")))
	done := filepath.Join(cache, ".myce-setup-"+hex.EncodeToString(sum[:8])+".json")
	unlock, err := c.lockKeyContext(ctx, act.Key)
	if err != nil {
		return err
	}
	defer unlock()
	if _, err := os.Stat(done); err == nil {
		return nil
	}
	if err := os.MkdirAll(cache, 0700); err != nil {
		return err
	}
	env := buildEnv(c.root, cache)
	maps.Copy(env, act.Env)
	env[contract.EnvExtensionDir], env[contract.EnvExtensionCache] = extDir, cache
	env[contract.EnvExtensionName], env[contract.EnvExtensionVersion] = x.Name, x.Version
	env[contract.EnvPlatform] = r.Target.Platform
	env["PYTHONDONTWRITEBYTECODE"] = "1"
	fmt.Fprintf(logs, "extension setup %s@%s\n", x.Name, x.Version)
	var custody string
	if r.AttemptOnly {
		custody = filepath.Join(c.root, stepFile)
	} else if r.ExtensionCache != "" {
		// The view directory owns both the setup workspace and its receipt.
		custody = filepath.Join(filepath.Dir(r.ViewRoot), stepFile)
	}
	var output installerOutput
	if _, err := c.exec(ctx, argv, cache, env, nil, nil, true, r, 0, &output, custody, &act, r.ViewRoot, contract.OverlaySetup); err != nil {
		if errors.Is(err, contract.ErrImageCopyUnavailable) {
			return err
		}
		return installerFailure(act.Key, err, output, installerLock{}, nil)
	}
	rec, _ := json.Marshal(map[string]any{"argv": argv, "at": time.Now().UTC()})
	return writeFile(done, rec)
}

// Release ends one Prepare's hold on its environments.
func (c *Cache) Release(keys ...string) {
	if c.project != nil {
		c.project.Release(keys...)
	}
	if c.public != nil {
		c.public.Release(keys...)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range keys {
		c.release(k)
	}
}

// release drops one hold with c.mu held.
func (c *Cache) release(key string) {
	switch c.inUse[key] {
	case 0:
		return
	case 1:
		delete(c.inUse, key)
	default:
		c.inUse[key]--
	}
	c.notifyUsersChanged()
}

// notifyUsersChanged wakes waiters with c.mu held.
func (c *Cache) notifyUsersChanged() {
	if c.usersChanged != nil {
		close(c.usersChanged)
		c.usersChanged = nil
	}
}

// waitToReplace includes the caller's own hold. The key lock keeps newer
// builders from replacing the tree while other users release it.
func (c *Cache) waitToReplace(ctx context.Context, key string) error {
	for {
		c.mu.Lock()
		if c.recovered == 0 && c.inUse[key] == 1 {
			c.mu.Unlock()
			return ctx.Err()
		}
		if c.usersChanged == nil {
			c.usersChanged = make(chan struct{})
		}
		changed := c.usersChanged
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

func activation(dir string, m marker) contract.Activation {
	env := m.env(dir)
	if bin := env["PATH"]; bin != "" {
		env["PATH"] = joinPath(bin, os.Getenv("PATH"))
	}
	if host := os.Getenv("LD_LIBRARY_PATH"); runtime.GOOS == "linux" && host != "" {
		// The loader searches LD_LIBRARY_PATH before a library's own RUNPATH,
		// so a GPU toolkit installed on the worker would replace the version
		// this environment locked. The worker's folders stay as a fallback.
		// Without any, nothing can come first, and the environment's folders
		// would only put its libraries under the system's own programs.
		prefix := cmp.Or(env["CONDA_PREFIX"], env["VIRTUAL_ENV"], dir)
		dirs := []string{filepath.Join(prefix, "lib"), filepath.Join(prefix, "lib64")}
		if prefix != dir {
			dirs = append(dirs, filepath.Join(dir, "lib"), filepath.Join(dir, "lib64"))
		}
		env["LD_LIBRARY_PATH"] = joinPath(append(dirs, env["LD_LIBRARY_PATH"], host)...)
	}
	return contract.Activation{Key: m.Key, Dir: dir, Env: env, Build: m.Build}
}

func (m marker) matches(r contract.EnvironmentRecipe) bool {
	return m.Key == r.Key && m.currentBuild()
}

func (m marker) currentBuild() bool {
	return m.installed() && !m.needsGoCache(runtime.GOOS)
}

func (m marker) installed() bool {
	// Before pixi_build_version, a Pixi layer showed as CONDA_PREFIX in Activation.
	pixi := m.Backend == "pixi" || m.Activation["CONDA_PREFIX"] != "" || m.PixiBuildVersion != 0
	return (!strings.HasPrefix(m.Key, npmCachePrefix) || m.NPMBuildVersion == npmBuildVersion) &&
		(!pixi || m.PixiBuildVersion == pixiBuildVersion)
}

// env is the marker's activation for the environment at dir.
func (m marker) env(dir string) map[string]string {
	env := absoluteActivation(dir, m.Activation)
	for k, v := range m.Variables {
		env[k] = strings.ReplaceAll(v, rootPlaceholder, dir)
	}
	return env
}

// CacheMiss identifies the local recipe whose previously advertised
// publication could no longer be acquired.
type CacheMiss struct{ Key string }

func (*CacheMiss) Error() string { return "the environment cache is no longer ready" }

func cacheMiss(key string) error {
	miss := &CacheMiss{Key: key}
	return &contract.CauseError{Cause: contract.Cause{
		Operation: "environment", Class: "host", Code: contract.CauseEnvironmentNotReady,
		DetailCode: contract.EnvironmentCacheMiss, Reason: miss.Error(),
	}, Err: miss}
}

// acquire holds an environment from the start of preparation through Release.
// Claim it under the key lock so the sweep cannot evict it before launch.
func (c *Cache) acquire(ctx context.Context, r contract.EnvironmentRecipe, req contract.EnvRequest, logs io.Writer) (_ contract.Activation, err error) {
	dir := c.envDir(r.Key)
	var viewReason string
	if req.ViewRoot != "" {
		viewReason = "a shared environment is already ready"
	}
	if req.CacheOnly {
		c.mu.Lock()
		defer c.mu.Unlock()
		if m, err := readMarker(dir); err == nil && m.matches(r) && !m.needsWheelCheck() {
			c.inUse[r.Key]++
			files.Read(c.sweep, r.Key, 0, m.Bytes)
			c.touch(r.Key)
			act := activation(dir, m)
			act.ViewReason = viewReason
			return c.withSharedHold(act), nil
		}
		return contract.Activation{}, cacheMiss(r.Key)
	}
	unlock, err := c.lockKeyContext(ctx, r.Key)
	if err != nil {
		return contract.Activation{}, err
	}
	defer unlock()
	m, err := c.readCheckedWheels(ctx, r.Key, logs)
	if err != nil {
		return contract.Activation{}, err
	}
	c.mu.Lock()
	c.inUse[r.Key]++
	c.mu.Unlock()
	defer func() {
		if err != nil {
			c.mu.Lock()
			c.release(r.Key)
			c.mu.Unlock()
		}
	}()

	if m.Key == r.Key && m.installed() {
		// Never take the destructive replacement path for an optional cache.
		if m.needsGoCache(runtime.GOOS) {
			if err := c.upgradeGoCache(ctx, dir, req, &m, logs); err != nil {
				return contract.Activation{}, err
			}
		}
		c.touch(r.Key)
		if req.BackgroundRAM == 0 {
			files.Read(c.sweep, r.Key, 0, m.Bytes) // its build time is its cost (marker)
		}
		act := activation(dir, m)
		act.ViewReason = viewReason
		return c.withSharedHold(act), nil
	}
	// A stale published build is replaced from scratch, so wait like an
	// eviction until no attempt can still be running from it.
	if exists(filepath.Join(dir, markerFile)) || r.LockedNPM() && exists(dir) {
		if err := c.waitToReplace(ctx, r.Key); err != nil {
			return contract.Activation{}, err
		}
	}
	need := c.measuredBytes(r.Key)
	if req.ViewRoot != "" && c.public != nil {
		// A public image may have replaced this recipe's ordinary build,
		// so its last published size counts too.
		need = max(need, c.public.measuredBytes(publicRecipeKey(r)))
	}
	if need == 0 {
		need = r.BuildDisk(nil)
	}
	if req.ViewRoot != "" {
		req.Recipe.Key = publicRecipeKey(r)
		req.Recipe.StagingEstimate = need
		act, viewErr := c.public.preparePublic(ctx, req)
		if viewErr == nil {
			c.mu.Lock()
			c.release(r.Key)
			c.mu.Unlock()
			return act, nil
		}
		viewReason = WheelImageReason(viewErr)
		if viewReason == "" {
			return contract.Activation{}, viewErr
		}
	}
	hold, err := c.reserveBuild(c.buildWrite(ctx, r.Key, req.AttemptOnly), need)
	if err != nil {
		return contract.Activation{}, err
	}
	if hold != nil {
		defer hold.Release()
	}
	m, err = c.build(ctx, r, req, logs, hold)
	if err != nil {
		return contract.Activation{ViewReason: viewReason}, err
	}
	if req.BackgroundRAM == 0 {
		files.Read(c.sweep, r.Key, m.Build, m.Bytes)
	}
	act := activation(dir, m)
	act.ViewReason = viewReason
	return c.withSharedHold(act), nil
}

func (c *Cache) withSharedHold(act contract.Activation) contract.Activation {
	// A scoped cache belongs to the attempt. Its measurements can reach
	// the shared cache, but its own holds never do.
	if c.measurements == nil && act.Key != "" {
		act.HeldKeys = []string{act.Key}
	}
	return act
}

func (c *Cache) hold(key string) {
	c.mu.Lock()
	c.inUse[key]++
	c.mu.Unlock()
	c.touch(key)
}

// Hold holds an environment that is ready here for someone who already uses
// it, and reports whether there is one.
func (c *Cache) Hold(key string) bool {
	for _, c := range []*Cache{c, c.project, c.public} {
		if c == nil {
			continue
		}
		c.mu.Lock()
		m, err := readMarker(c.envDir(key))
		there := err == nil && m.Key == key
		if there {
			c.inUse[key]++
		}
		c.mu.Unlock()
		if there {
			return true
		}
	}
	return false
}

func (c *Cache) touch(key string) {
	now := c.clock.Now()
	_ = os.Chtimes(filepath.Join(c.envDir(key), markerFile), now, now)
}

func (c *Cache) buildWrite(ctx context.Context, key string, attemptOnly bool) context.Context {
	if !attemptOnly && c.measurements == nil {
		return files.WithWriteContent(ctx, "env/"+key)
	}
	return ctx
}

func (c *Cache) reserveBuild(ctx context.Context, bytes uint64) (contract.DiskReservation, error) {
	if c.sweep == nil {
		return nil, nil
	}
	return c.sweep.Need(ctx, c.root, bytes)
}

func (c *Cache) measuredBytes(key string) uint64 {
	if c.measurements != nil {
		return c.measurements.measuredBytes(key)
	}
	return c.measuredSizes()[key]
}

// StagingRevision is local to this cache lifetime. A new process always
// publishes a fresh tree before advertising a complete inventory.
func (c *Cache) StagingRevision() [3]uint64 {
	var rev [3]uint64
	for i, cache := range []*Cache{c, c.public, c.project} {
		if cache != nil {
			rev[i] = cache.stagingRevision.Load()
		}
	}
	return rev
}

// IsolatedStaging reports measured sizes even after eviction. Only the
// planner knows which recipes are needed when it considers a route.
func (c *Cache) IsolatedStaging() map[string]uint64 {
	out, _ := c.StagingSnapshot()
	return out
}

// StagingSnapshot distinguishes an empty cache from a failed read.
// A partial snapshot cannot replace a previously acknowledged inventory.
func (c *Cache) StagingSnapshot() (map[string]uint64, error) {
	out := map[string]uint64{}
	var failed error
	for _, cache := range []*Cache{c, c.public, c.project} {
		if cache == nil {
			continue
		}
		sizes, err := cache.readSizes()
		if err != nil {
			failed = errors.Join(failed, err)
			continue
		}
		maps.Copy(out, sizes)
	}
	return out, failed
}

// Sizes survive eviction. Ordinary builds record installed bytes and
// isolated builds record the per-copy budget observed during preparation.
func (c *Cache) measuredSizes() map[string]uint64 {
	sizes, _ := c.readSizes()
	return sizes
}

// A previous worker looks up the image key directly. Keep target-specific
// retries out of that slot until publication proves the build fits.
const (
	stagingRetryPrefix = "staging-retry/"
	stagingBasePrefix  = "staging-base/"
)

func (c *Cache) readSizes() (map[string]uint64, error) {
	sizes, err := c.readStoredSizes()
	for key, n := range sizes {
		if image, ok := strings.CutPrefix(key, stagingRetryPrefix); ok {
			// An older worker may have published the image after a rollback.
			if sizes[image] == sizes[stagingBasePrefix+image] {
				sizes[image] = n
			}
			delete(sizes, key)
			delete(sizes, stagingBasePrefix+image)
		}
	}
	return sizes, err
}

func (c *Cache) readStoredSizes() (map[string]uint64, error) {
	var sizes map[string]uint64
	b, err := os.ReadFile(filepath.Join(c.root, "sizes.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	err = json.Unmarshal(b, &sizes)
	return sizes, err
}

func (c *Cache) recordBytes(key string, n uint64) error {
	if c.measurements != nil {
		if err := os.MkdirAll(c.measurements.root, 0700); err != nil {
			return err
		}
		return c.measurements.recordBytes(key, n)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	sizes, err := c.readStoredSizes()
	if err != nil {
		return err
	}
	if sizes == nil {
		sizes = map[string]uint64{}
	}
	if image, retry := strings.CutPrefix(key, stagingRetryPrefix); retry {
		// Preserve the last published budget for workers that ignore retries.
		// Bind the correction to that measurement in the same atomic write.
		sizes[stagingBasePrefix+image] = sizes[image]
	} else {
		delete(sizes, stagingRetryPrefix+key)
		delete(sizes, stagingBasePrefix+key)
	}
	sizes[key] = n
	b, err := json.Marshal(sizes)
	if err != nil {
		return err
	}
	if err := writeFile(filepath.Join(c.root, "sizes.json"), b); err != nil {
		return err
	}
	c.stagingRevision.Add(1)
	return nil
}

func writeFile(p string, b []byte) error {
	return localfs.PublishTemp(p, filepath.Base(p)+".tmp-", func(tmp *os.File) error {
		_, err := tmp.Write(b)
		return err
	}, os.Rename)
}

// build installs into the path jobs will run from and publishes only the
// marker. Launchers and package metadata can embed absolute install paths.
// uv can write a wheel's installed metadata before it finishes copying
// the payload. A later sync trusts the metadata, so an unpublished uv
// install must start clean. Shared package downloads survive the reset.
func (c *Cache) build(ctx context.Context, r contract.EnvironmentRecipe, req contract.EnvRequest, logs io.Writer, hold contract.DiskReservation) (_ marker, err error) {
	dir := c.envDir(r.Key)
	custom := len(r.Build) > 0
	npm := r.LockedNPM()
	uv := r.LockFile != "" && (r.Backend == "" || r.Backend == "uv")
	if uv {
		if err := validateUVLock(r.Files["uv.lock"]); err != nil {
			return marker{}, err
		}
	}
	if err := c.settle(ctx, dir, custom, logs); err != nil {
		return marker{}, err
	}
	if req.BackgroundRAM > 0 {
		defer func() {
			if err != nil {
				// A queued job protects its key from retention. Remove an
				// incomplete build so a stopped builder returns its disk room.
				_ = os.RemoveAll(dir)
			}
		}()
	}
	// A stale published tree carries the published ACL on macOS. Files a
	// rebuild creates beneath it inherit entries in an order chmod refuses
	// to extend, so a rebuild starts clean like an unpublished uv install.
	if custom || uv || npm || exists(filepath.Join(dir, markerFile)) {
		if err := os.RemoveAll(dir); err != nil {
			return marker{}, err
		}
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return marker{}, err
	}
	if r.Backend == "pixi" && c.pixiArchives != nil && req.RecordPublicEnvironment != nil && !req.AttemptOnly {
		lock, server, err := c.pixiArchives.servePixi(ctx, r, req.RecordPublicEnvironment, c.pixiFallback)
		if err != nil {
			return marker{}, err
		}
		if server != nil {
			defer server.release()
			r.Files = maps.Clone(r.Files)
			r.Files["pixi.lock"] = lock
		}
	}
	for name, b := range r.Files {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err = os.MkdirAll(filepath.Dir(p), 0700); err == nil {
			err = os.WriteFile(p, b, 0700)
		}
		if err != nil {
			return marker{}, err
		}
	}
	if r.Binary != "" {
		if err = installBinary(r, dir); err != nil {
			return marker{}, err
		}
	}
	start := time.Now()
	m := marker{Key: r.Key, Backend: r.Backend, Activation: map[string]string{}}
	env := buildEnv(c.root, dir)
	if r.Binary != "" || custom && r.LockFile == "" {
		activate(m.Activation, map[string]string{"PATH": "bin"})
	}
	if r.PublicPackages {
		env["UV_CACHE_DIR"] = filepath.Join(c.root, publicUVDownloadsKey)
	}
	if r.Retarget {
		uv, err := c.tool(ctx, "uv", env["PATH"])
		if err != nil {
			return marker{}, installerFailure(r.Key, err, installerOutput{}, installerLock{}, nil)
		}
		if err := retarget(ctx, &r, dir, logs, func(args ...string) error {
			argv := append([]string{uv}, args...)
			_, output, err := runInstaller(ctx, req, true, "", env, func(output *installerOutput, stepEnv map[string]string) (contract.AttemptReading, error) {
				return c.exec(ctx, argv, dir, stepEnv, nil, nil, true, req, req.BackgroundRAM, output, filepath.Join(dir, stepFile), nil, "", contract.OverlayMain)
			})
			if err != nil && noResolution(output.tail) {
				return errNoResolution
			}
			if err != nil {
				return installerFailure(r.Key, err, output, installerLock{}, nil)
			}
			return nil
		}); err != nil {
			if req.BackgroundRAM == 0 && ctx.Err() == nil {
				os.RemoveAll(dir)
			}
			return marker{}, err
		}
		env["UV_INDEX_STRATEGY"], env["UV_PRERELEASE"] = "unsafe-best-match", "allow"
	}
	steps, err := plan(r, dir, c.root)
	if err != nil {
		return marker{}, invalidRecipe(invalid("job_environment_invalid", err.Error()))
	}
	for _, step := range steps {
		argv := step.argv
		tool := argv[0]
		stepEnv := maps.Clone(env)
		activation := m.env(dir)
		maps.Copy(stepEnv, activation)
		stepEnv["PATH"] = joinPath(activation["PATH"], env["PATH"])
		if !filepath.IsAbs(argv[0]) && !strings.ContainsAny(argv[0], "/\\") {
			if argv[0], err = c.tool(ctx, argv[0], stepEnv["PATH"]); err != nil {
				return marker{}, installerFailure(r.Key, err, installerOutput{}, installerLock{}, nil)
			}
		}
		lock := readInstallerLock(r, tool)
		version, err := c.preflightInstaller(ctx, argv[0], dir, stepEnv, req, lock)
		if err != nil {
			return marker{}, err
		}
		fmt.Fprintf(logs, "environment %s: running build step\n", short(r.Key))
		run := func(argv []string, stepEnv map[string]string, lockRoot string) error {
			reading, output, err := runInstaller(ctx, req, tool == "uv", lockRoot, stepEnv, func(output *installerOutput, stepEnv map[string]string) (contract.AttemptReading, error) {
				return c.exec(ctx, argv, dir, stepEnv, nil, nil, true, req, req.BackgroundRAM, output, filepath.Join(dir, stepFile), nil, "", contract.OverlayMain)
			})
			if err != nil {
				return installerFailure(r.Key, err, output, lock, version)
			}
			m.PeakBytes = max(m.PeakBytes, reading.HighWater["ram"])
			m.CPUSeconds += reading.CPUSeconds
			return nil
		}
		var lockRoot string
		if tool == "uv" && !req.AttemptOnly && req.PrivateRoot == "" && c.measurements == nil {
			lockRoot = c.root
		}
		var installed bool
		if step.python != "" {
			installed, err = c.syncPinnedWheels(ctx, req, pinnedInstall{recipe: r, dir: dir, scratch: dir, python: step.python, env: stepEnv,
				unsized: r.BuildDisk(nil), logs: logs,
				// uv would key its own copies by this broker's address. Use a
				// cache that goes away with the step's temporary directory.
				cache: filepath.Join(dir, ".tmp", "uv-wheels"),
				run: func(env map[string]string, args ...string) error {
					return run(append([]string{argv[0]}, args...), env, lockRoot)
				}})
		}
		if err == nil && !installed {
			err = run(argv, stepEnv, lockRoot)
		}
		if err != nil {
			if req.BackgroundRAM == 0 && ctx.Err() == nil { // a failed foreground build starts clean
				os.RemoveAll(dir)
			}
			return marker{}, err
		}
		layer := step.activate
		if step.pixi != "" {
			var vars map[string]string
			if layer, vars, err = c.pixiActivation(ctx, argv[0], step.pixi, dir, stepEnv, req); err != nil {
				return marker{}, err
			}
			if m.Variables == nil {
				m.Variables = map[string]string{}
			}
			maps.Copy(m.Variables, vars)
			m.PixiBuildVersion = pixiBuildVersion
		}
		activate(m.Activation, layer)
	}
	if m.needsGoCache(runtime.GOOS) {
		c.prepareGoCache(ctx, dir, req, &m)
		if err := ctx.Err(); err != nil {
			return marker{}, err
		}
	}
	if npm {
		m.NPMBuildVersion = npmBuildVersion
		// npm ci can leave no directory for a lock with zero packages.
		if err := os.MkdirAll(filepath.Join(dir, "node_modules"), 0o755); err != nil {
			return marker{}, err
		}
	}
	if uv {
		if err := checkWheelRecords(ctx, dir, m); err != nil {
			_ = os.RemoveAll(dir)
			if errors.Is(err, ctx.Err()) {
				return marker{}, err
			}
			return marker{}, buildFailure(contract.CauseEnvironmentBuildFailed, contract.BuildDiagnosticIntegrity, err)
		}
		m.WheelRecordsChecked = true
	}
	if req.BackgroundRAM > 0 {
		if err := ctx.Err(); err != nil {
			return marker{}, err
		}
		if hold != nil {
			// Speculative preparation must leave the floor free after the
			// installer exits. Its writes are now charged as physical space.
			hold.Finish()
			if err := files.CheckHeadroom(ctx, c.sweep, c.root, 0); err != nil {
				return marker{}, err
			}
		}
	}
	m.measure(req, start)
	m.Bytes = treeBytes(dir)
	b, _ := json.Marshal(m)
	if err = c.publishEnvironment(ctx, dir, func() error {
		return writeFile(filepath.Join(dir, markerFile), b)
	}); err != nil {
		return marker{}, err
	}
	c.recordBytes(r.Key, m.Bytes)
	return m, nil
}

// settle makes sure no build step a previous worker process started still
// runs in dir, so two package managers never write one folder. It waits
// for such a step to finish (its progress is the folder's), or kills it
// when the folder is about to start over. A step whose tree is gone needs
// nothing.
func (c *Cache) settle(ctx context.Context, dir string, kill bool, logs io.Writer) error {
	cust, err := readBuildCustody(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if c.priorBootExit(ctx, dir, err) {
		return os.Remove(filepath.Join(dir, stepFile))
	}
	if err != nil {
		return err
	}
	// An older worker may have left raw installer output in its spool.
	if p, err := c.run.Adopt(ctx, cust, nil, 0); err == nil && p != nil {
		fmt.Fprintf(logs, "environment %s: waiting for the build step a previous worker started\n", short(filepath.Base(dir)))
		if kill {
			if _, err := stopBuildStep(ctx, p, p.Done()); err != nil {
				return err
			}
		} else {
			select {
			case <-p.Done():
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	} else if inspect, ok := c.run.(interface{ Exited(contract.Custody) bool }); !ok || !inspect.Exited(cust) {
		return errors.New("environment build may still be running")
	}
	return os.Remove(filepath.Join(dir, stepFile))
}

func short(key string) string { return key[:min(12, len(key))] }

func treeBytes(dir string) uint64 {
	var n uint64
	_ = filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && d.Type().IsRegular() {
			if info, err := d.Info(); err == nil {
				n += uint64(info.Size())
			}
		}
		return nil
	})
	return n
}

// exec runs one command as an owned process tree to its end. With custody
// set, the step's custody is on disk there before the command runs (the
// runtime holds it until then) and while it runs, for settle: a worker that
// dies at any point leaves either a step settle finds or no step at all.
func (c *Cache) exec(ctx context.Context, argv []string, dir string, env map[string]string, devices []contract.Device, sidecars []contract.Sidecar, network bool, req contract.EnvRequest, backgroundRAM uint64, logs io.Writer, custody string, act *contract.Activation, viewRoot string, stage contract.OverlayStage) (contract.AttemptReading, error) {
	tmp := filepath.Join(dir, ".tmp")
	if err := os.MkdirAll(tmp, 0700); err != nil {
		return contract.AttemptReading{}, err
	}
	defer os.RemoveAll(tmp)
	root := dir
	if custody != "" {
		root = filepath.Dir(custody)
	}
	output, installer := logs.(*installerOutput)
	if installer {
		output.private = req.PrivateOutput
	}
	if installer {
		home := dir
		if runtime.GOOS == "windows" {
			home = filepath.Join(tmp, "profile") // the Windows runtime's HOME
		}
		if err := writeBuildConfig(home); err != nil {
			return contract.AttemptReading{}, err
		}
	}
	spec := contract.ProcessSpec{Ref: contract.AttemptRef{Job: "env-" + rand.Text()[:12]},
		Dirs: contract.AttemptDirs{Root: root, Work: dir, Tmp: tmp, Scratch: tmp}, Command: argv, Workdir: dir,
		Env: env, Devices: devices, Sidecars: sidecars, Network: network, OOMScoreAdj: req.OOMScoreAdj, Logs: logs,
		Background: backgroundRAM > 0, MemoryLimit: backgroundRAM, StreamLogsOnly: installer, DiscardOutput: req.PrivateOutput && !installer, Share: req.Share, Check: stage == contract.OverlayQualification}
	if spec.Background {
		spec.Env["ONEAPI_DEVICE_SELECTOR"] = "*:cpu"
		spec.Env["HIP_VISIBLE_DEVICES"] = ""
	}
	spec.GPUServer = !spec.Background && !req.NoGPUServer && slices.ContainsFunc(devices, contract.Device.UnifiedCUDA)
	if act != nil && viewRoot != "" {
		spec.EnvOverlay, spec.SidecarOverlays = act.Overlay, act.SidecarOverlays
		spec.ImageCopies = act.ImageCopies
		spec.OverlayRoot = filepath.Dir(viewRoot)
		spec.OverlayStage = stage
		spec.ReadRoots = append([]string{act.Dir}, act.SidecarRoots...)
	}
	if req.PrepareStep != nil {
		defer req.PrepareStep(&spec)()
	}
	return c.runStep(ctx, spec, custody)
}

func (c *Cache) runStep(ctx context.Context, spec contract.ProcessSpec, custody string) (contract.AttemptReading, error) {
	if custody != "" {
		admit := spec.Record
		spec.Record = func(c contract.Custody) error {
			b, err := json.Marshal(c)
			if err == nil {
				err = localfs.WriteDurable(custody, b)
			}
			if err == nil && admit != nil {
				err = admit(c)
			}
			return err
		}
	}
	p, err := c.run.Start(ctx, spec)
	if err != nil {
		return contract.AttemptReading{}, err
	}
	var exit contract.Exit
	var canceled error
	done := p.Done()
	select {
	case exit = <-done:
	case <-ctx.Done():
		canceled = ctx.Err()
		if spec.IsolatedBuild {
			exit, err = stopBuildStep(context.WithoutCancel(ctx), p, done)
			if err != nil {
				return contract.AttemptReading{}, errors.Join(ctx.Err(), err)
			}
		} else {
			exit = c.stopOrdinaryBuild(context.WithoutCancel(ctx), spec.Ref, p, done)
		}
	}
	if custody != "" {
		_ = os.Remove(custody)
	}
	if spec.IsolatedBuild {
		canceled = ctx.Err()
	}
	// A recorded installer failure can arrive as the builder is yielding.
	if canceled != nil && !completedInstallerFailure(exit) {
		return contract.AttemptReading{}, canceled
	}
	reading, _ := p.Reading()
	if exit.Code != 0 || exit.Signaled || exit.DiskFull || exit.OOM {
		failure := &buildStepExit{exit: exit}
		if output, ok := spec.Logs.(*installerOutput); ok {
			failure.tail = string(output.tail)
		}
		return reading, failure
	}
	return reading, nil
}

const (
	reportBuildStopAfter   = 5 * time.Second
	escalateBuildStopAfter = 5 * time.Minute
)

func (c *Cache) stopOrdinaryBuild(ctx context.Context, ref contract.AttemptRef, p contract.Process, done <-chan contract.Exit) contract.Exit {
	since := c.clock.Now()
	reportBy, cancel := context.WithTimeout(ctx, reportBuildStopAfter)
	exit, err := stopBuildStep(reportBy, p, done)
	cancel()
	if err == nil {
		return exit
	}
	var pending *BuildCleanupPending
	errors.As(err, &pending) // every error from stopBuildStep carries custody
	report := Leftover{Name: ref.Job, Since: since,
		Reason: "the ordinary installer stop has not returned"}
	c.buildStops.set(pending, report)
	defer c.buildStops.set(pending, Leftover{})
	if returned, _ := pending.StopResult(); !returned {
		select {
		case <-pending.KillReturned:
		case <-c.clock.After(escalateBuildStopAfter - c.clock.Now().Sub(since)):
			if returned, _ := pending.StopResult(); !returned {
				report.NeedsOperator = true
				report.Reason = "the ordinary installer stop has not returned after five minutes"
				c.buildStops.set(pending, report)
			}
			<-pending.KillReturned
		}
	}
	report.NeedsOperator = false
	report.Reason = "the ordinary installer has not exited after its stop request"
	switch {
	case pending.Stuck():
		report.Reason = StuckInstaller
	case pending.stopErr != nil:
		report.NeedsOperator = true
		report.Reason = "the ordinary installer stop did not clear the process tree"
		var failure *contract.CauseError
		if errors.As(pending.stopErr, &failure) && failure.Cause.Reason != "" {
			report.Reason = failure.Cause.Reason
		}
	}
	c.buildStops.set(pending, report)
	// The reporting deadline does not release the stack's directories,
	// reservation or build permit. Only a confirmed exit does.
	return <-done
}

var errBuildStepStillRunning = errors.New("isolated build cleanup is still pending")

// BuildCleanupPending preserves custody when a stop fails or its caller leaves.
// Both the kill and the process tree must finish before releasing a grant.
type BuildCleanupPending struct {
	KillReturned <-chan struct{}
	Exited       <-chan contract.Exit
	stopErr      error // published by KillReturned
	cleanup      func(context.Context) error
}

// Stuck reports that the kernel took the kill and every thread left is inside
// a system call it can't leave yet. The installer runs no more of its code and
// asks for no more memory. It still owns its folder and volume.
func (p *BuildCleanupPending) Stuck() bool {
	_, err := p.StopResult()
	return stuckReason(err) != ""
}

func stuckReason(err error) string {
	var failure *contract.CauseError
	if errors.As(err, &failure) && failure.Cause.Code == "custody_unresolved" && failure.Cause.DetailCode == "" {
		return failure.Cause.Reason
	}
	return ""
}

// FinishStage binds cleanup to the worker lifetime, before the pending
// stop is shared with check-in. A late exit keeps the recipe locked until
// detach succeeds. Worker shutdown leaves the journal for startup recovery.
func (p *BuildCleanupPending) FinishStage(ctx context.Context, clock contract.Clock, period time.Duration) {
	if p.cleanup == nil {
		return
	}
	exit := p.Exited
	finished := make(chan contract.Exit, 1)
	p.Exited = finished
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-p.KillReturned:
		}
		var result contract.Exit
		select {
		case <-ctx.Done():
			return
		case result = <-exit:
		}
		for ctx.Err() == nil {
			err := p.cleanup(ctx)
			if err == nil {
				finished <- result
				close(finished)
				return
			}
			log.Printf("worker: isolated environment cleanup pending: %.1024q", err.Error())
			select {
			case <-ctx.Done():
				return
			case <-clock.After(period):
			}
		}
	}()
}

func (*BuildCleanupPending) Error() string { return errBuildStepStillRunning.Error() }
func (*BuildCleanupPending) Unwrap() error { return errBuildStepStillRunning }

// StopResult reports whether the stop request returned and whether it failed.
func (p *BuildCleanupPending) StopResult() (bool, error) {
	select {
	case <-p.KillReturned:
		return true, p.stopErr
	default:
		return false, nil
	}
}

// Settled consumes the exit receipt once. Discard this hold on success.
func (p *BuildCleanupPending) Settled() bool {
	select {
	case <-p.KillReturned:
	default:
		return false
	}
	select {
	case <-p.Exited:
		return true
	default:
		return false
	}
}

func stopBuildStep(ctx context.Context, p contract.Process, done <-chan contract.Exit) (contract.Exit, error) {
	killReturned := make(chan struct{})
	pending := &BuildCleanupPending{KillReturned: killReturned, Exited: done}
	go func() {
		pending.stopErr = p.Kill()
		if pending.stopErr != nil {
			log.Printf("worker: environment step stop: %v", pending.stopErr)
		}
		close(killReturned)
	}()
	select {
	case <-killReturned:
	case <-ctx.Done():
		return contract.Exit{}, errors.Join(ctx.Err(), pending)
	}
	// A recorded exit can arrive while Kill is returning, even when
	// the stop itself failed. Keep that verdict when it is available.
	select {
	case exit := <-done:
		return exit, nil
	default:
	}
	if pending.stopErr != nil {
		return contract.Exit{}, pending
	}
	select {
	case exit := <-done:
		return exit, nil
	case <-ctx.Done():
		return contract.Exit{}, errors.Join(ctx.Err(), pending)
	}
}

type buildStepExit struct {
	exit contract.Exit
	tail string
}

func (e *buildStepExit) Error() string { return fmt.Sprintf("exit %d", e.exit.Code) }

func (e *buildStepExit) Unwrap() error { return e.exit.ResourceError() }

func completedInstallerFailure(exit contract.Exit) bool {
	return exit.Code != 0 && !exit.Signaled && !exit.OOM && !exit.DiskFull && exit.Cause == nil
}

// IsInstallerExit reports a failure recorded from the installer itself.
func IsInstallerExit(err error) bool {
	var exit *buildStepExit
	return errors.As(err, &exit) && completedInstallerFailure(exit.exit)
}

// qualificationFailure says whether err is a verdict on the extension. A check
// that the machine ended is none.
func qualificationFailure(err error) bool {
	var refusal *contract.CauseError
	if errors.As(err, &refusal) && refusal.Cause.Class == "host" {
		return false
	}
	var exit *buildStepExit
	if errors.As(err, &exit) && exit.exit.Cause != nil && exit.exit.Cause.Class == "host" {
		return false
	}
	return !errors.Is(err, contract.ErrPublicViewUnavailable) &&
		!errors.Is(err, contract.ErrImageCopyUnavailable) && preparationHeadroom(err) == nil
}

// qualify runs the variant's check against its bundled baseline on exactly
// req.Devices, unless a passed check already matches their fingerprints.
func (c *Cache) qualify(ctx context.Context, routes *Cache, r contract.EnvRequest, act contract.Activation, logs io.Writer) error {
	x := r.Extension
	v, ok := requestVariant(r)
	if !ok {
		return fmt.Errorf("extension %s@%s has no variant for %s/%s/%s", x.Name, x.Version, r.Target.OS, r.Target.Arch, r.Target.Platform)
	}
	if len(v.Check) == 0 {
		if r.Recheck {
			return errors.New("extension variant has no qualification command")
		}
		return nil
	}
	key := contract.VariantKey(contract.Variant{Target: r.Target, Form: r.Form, Cards: len(r.Devices)})
	devices := map[string]string{}
	for _, d := range r.Devices {
		devices[d.ID] = checkFingerprint(d)
	}
	base := check{Extension: x.Digest, Variant: key, Devices: devices, Host: r.HostFingerprint}
	if r.Form != nil {
		base.Translation = anygpu.Version()
	}
	id := base.id()
	// Activations have separate pass files but share this route's failure.
	// Serialize decisions for the same fingerprint across those activations.
	unlock, err := routes.lockKeyContext(ctx, "check/"+id)
	if err != nil {
		return err
	}
	defer unlock()
	recorded := filepath.Join(act.Dir, ".myce-checks", id+".json")
	var images *Cache
	if r.ExtensionCache != "" {
		switch {
		case r.Recipe.IsolatedImage():
			if images, err = c.isolatedImageCache(r.Recipe); err != nil {
				return err
			}
		case r.Recipe.WheelProject != "":
			images = c.project
		case r.Recipe.LockedWheels():
			images = c.public
		default:
			recorded = filepath.Join(r.ExtensionCache, ".myce-checks", id+".json")
		}
	}
	if images != nil {
		recorded = filepath.Join(images.root, imageChecksDir, act.Key, id+".json")
	}
	failed := filepath.Join(routes.root, failedDir, id+".json")
	if r.Recheck {
		// Keep a prior failure authoritative through cancellation or a
		// resource refusal. Only a completed recheck can replace it.
		if err := os.Remove(recorded); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	} else if r.AttemptOnly {
		if _, failed := routes.attemptFailures.Load(id); failed {
			return errors.New("qualification check failed on this machine")
		}
	} else if b, err := os.ReadFile(failed); err == nil {
		// Decided once: the route stays unqualified until a fingerprint, the
		// digest or an explicit check changes (#2913).
		var ch check
		_ = json.Unmarshal(b, &ch)
		return fmt.Errorf("qualification check failed on this machine: %s", cmp.Or(ch.Failed, "see the earlier check's log"))
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	} else if _, ok := readPass(recorded); ok {
		return nil
	} else if images != nil {
		// Each project has its own image of a recipe, and myce extension
		// check runs under a project of its own. The id covers the
		// extension's locks, this machine and the cards, so a pass on any of
		// those images is this one's too.
		others, _ := filepath.Glob(filepath.Join(images.root, imageChecksDir, "*", id+".json"))
		for _, other := range others {
			if ch, ok := readPass(other); ok {
				rec, _ := json.Marshal(ch)
				if err := os.MkdirAll(filepath.Dir(recorded), 0700); err != nil {
					return err
				}
				return writeFile(recorded, rec)
			}
		}
	}
	fail := func(err error) error {
		if ctx.Err() == nil && qualificationFailure(err) {
			if r.AttemptOnly {
				routes.attemptFailures.Store(id, base)
				return err
			}
			// Private diagnostics can include paths or command output.
			reason := "see the earlier check's log"
			if r.PrivateOutput {
				reason = "the qualification command failed"
			} else if c == routes && r.PrivateRoot == "" {
				reason = err.Error()
			}
			verdict := base
			verdict.At, verdict.Failed = time.Now().UTC(), reason
			rec, _ := json.Marshal(verdict)
			saveErr := os.MkdirAll(filepath.Dir(failed), 0700)
			if saveErr == nil {
				saveErr = writeFile(failed, rec)
			}
			if saveErr != nil {
				fmt.Fprintln(logs, "could not save the failed qualification")
			}
		}
		return err
	}
	if changed := c.changedDevices(act.Dir, x.Digest, key, devices); len(changed) > 0 {
		fmt.Fprintf(logs, "requalifying %s on this machine: fingerprint changed on %s\n", x.Name, strings.Join(changed, ", "))
	}
	b, ok := x.PlatformBaselines[v.Target.Platform]["extension:"+x.Name]
	if !ok {
		b, ok = v.Baselines["extension:"+x.Name]
	}
	if !ok {
		b, ok = x.Baselines["extension:"+x.Name]
	}
	if !ok {
		return fail(fmt.Errorf("extension %s has no baseline for its check", x.Name))
	}
	extDir, err := c.extensionDir(x)
	if err != nil {
		return err
	}
	work := r.QualificationRoot
	var custody string
	if work == "" {
		work, err = os.MkdirTemp(c.root, ".check-")
	} else {
		err = os.Mkdir(work, 0700)
		custody = filepath.Join(work, stepFile)
	}
	if err != nil {
		return err
	}
	defer os.RemoveAll(work)
	if r.JobEnv == nil {
		return errors.New("extension check needs the launching attempt's job environment")
	}
	// The check runs as r6.77 ran it: as the variant's execution with the
	// check command in place of the main one, so with the attempt's own job
	// environment (#2909), the variant's main env and its sidecars. act is
	// command's activation, which carries all three.
	env := r.JobEnv(act)
	env[contract.EnvCheckInput], env[contract.EnvCheckOutput] = filepath.Join(extDir, b.Input), filepath.Join(work, "actual")
	env[contract.EnvCheckWork] = procenv.ExtensionWork(x)
	argv := expand(v.Check, extDir, requestExtensionCache(r, act), map[string]contract.Activation{v.Execution.Main.Environment: act})
	fmt.Fprintf(logs, "qualifying %s: %s\n", x.Name, strings.Join(argv, " "))
	if r.CheckTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.CheckTimeout)
		defer cancel()
	}
	if _, err = c.exec(ctx, argv, work, env, r.Devices, act.Sidecars, false, r, 0, logs, custody, &act, r.ViewRoot, contract.OverlayQualification); err != nil {
		var refusal *contract.CauseError
		if errors.As(err, &refusal) && refusal.Cause.Class == "host" && preparationHeadroom(err) == nil {
			cause := refusal.Cause
			cause.Operation = "qualification"
			return &contract.CauseError{Cause: cause, Err: err}
		}
		var exit *buildStepExit
		if !qualificationFailure(err) && errors.As(err, &exit) && exit.exit.Cause != nil && preparationHeadroom(err) == nil {
			return &contract.CauseError{Cause: contract.Cause{Operation: "qualification", Class: "host", Code: exit.exit.Cause.Code,
				Reason: "this machine ended the extension check before it had a result"}, Err: err}
		}
		return fail(fmt.Errorf("qualification check failed: %w", err))
	}
	actual, err := os.ReadFile(env[contract.EnvCheckOutput])
	if err != nil {
		return fail(fmt.Errorf("qualification check wrote no output: %w", err))
	}
	if err = compareOutput(actual, x.Files[b.Output], b); err != nil {
		return fail(fmt.Errorf("qualification check: %w", err))
	}
	pass := base
	pass.Revision, pass.At = checkRevision, time.Now().UTC()
	rec, _ := json.Marshal(pass)
	if err = os.MkdirAll(filepath.Dir(recorded), 0700); err != nil {
		return err
	}
	if err := writeFile(recorded, rec); err != nil {
		return err
	}
	if r.Recheck && r.AttemptOnly {
		routes.attemptFailures.Delete(id)
	} else if r.Recheck {
		if err := os.Remove(failed); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

// failedDir holds failed checks, outside any environment so an evicted
// environment doesn't reopen a route whose check failed.
const failedDir = "checks-failed-v2"

// Unversioned passes could have compared null as zero. They did not
// record the measure, so refresh them on demand. Failures remain binding.
const checkRevision = 1

func readPass(file string) (check, bool) {
	var ch check
	data, err := os.ReadFile(file)
	if err != nil || json.Unmarshal(data, &ch) != nil || ch.Revision != checkRevision || ch.Failed != "" {
		return check{}, false
	}
	return ch, filepath.Base(file) == ch.id()+".json"
}

// id names what was checked and against what, whatever came of it.
func (ch check) id() string {
	return hash(struct {
		Extension, Variant, Host string
		Devices                  map[string]string
		Translation              string `json:",omitempty"`
	}{ch.Extension, ch.Variant, ch.Host, ch.Devices, ch.Translation})[:32]
}

// changedDevices names the devices whose fingerprint differs from an earlier
// passed check of the same extension variant: status says what changed.
func (c *Cache) changedDevices(dir, digest, variant string, now map[string]string) []string {
	files, _ := filepath.Glob(filepath.Join(dir, ".myce-checks", "*.json"))
	var changed []string
	for _, f := range files {
		old, ok := readPass(f)
		if !ok || old.Extension != digest || old.Variant != variant {
			continue
		}
		for id, fp := range now {
			if was, ok := old.Devices[id]; ok && was != fp && !slices.Contains(changed, id) {
				changed = append(changed, id)
			}
		}
	}
	sort.Strings(changed)
	return changed
}

// compareOutput is the baseline rule: exact bytes, or matching JSON arrays
// within absolute + relative × |expected|.
func compareOutput(actual, expected []byte, b contract.ExtensionBaseline) error {
	if b.Measure == "exact" {
		if !bytes.Equal(actual, expected) {
			return errors.New("output differs from native baseline")
		}
		return nil
	}
	var a, w []json.RawMessage
	if json.Unmarshal(actual, &a) != nil || json.Unmarshal(expected, &w) != nil || len(w) == 0 || len(a) != len(w) {
		return errors.New("numeric outputs must be matching nonempty JSON arrays")
	}
	// Compare the written decimals. Rounding the samples to float64 can
	// merge distinct integers or overflow both sides of the inequality.
	var abs, rel, got, want, limit big.Rat
	abs.SetString(strconv.FormatFloat(b.Absolute, 'g', -1, 64))
	rel.SetString(strconv.FormatFloat(b.Relative, 'g', -1, 64))
	for i := range a {
		if !baselineNumber(&got, a[i]) || !baselineNumber(&want, w[i]) {
			return errors.New("numeric outputs must contain only finite JSON numbers in float64 range")
		}
		got.Sub(&got, &want)
		limit.Mul(&rel, want.Abs(&want))
		if got.Abs(&got).Cmp(limit.Add(&limit, &abs)) > 0 {
			return errors.New("output exceeds declared native variation")
		}
	}
	return nil
}

func baselineNumber(dst *big.Rat, token json.RawMessage) bool {
	// Enforce the existing range before expanding exponents. ParseFloat
	// silently rounds tiny nonzero inputs to zero.
	s := string(token)
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return false
	}
	if f == 0 {
		dst.SetInt64(0)
		if i := strings.IndexAny(s, "eE"); i >= 0 {
			s = s[:i]
		}
		return !strings.ContainsAny(s, "123456789")
	}
	_, ok := dst.SetString(s)
	return ok
}

// extensionDir materializes an extension's files once per digest.
func (c *Cache) extensionDir(x *contract.Extension) (string, error) {
	dir := filepath.Join(c.root, "ext", x.Digest)
	if _, err := os.Stat(dir); err == nil {
		return dir, nil
	}
	tmp, err := os.MkdirTemp(filepath.Join(c.root), ".ext-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmp)
	for name, b := range x.Files {
		p := filepath.Join(tmp, filepath.FromSlash(name))
		if err = os.MkdirAll(filepath.Dir(p), 0700); err == nil {
			err = os.WriteFile(p, b, 0700)
		}
		if err != nil {
			return "", err
		}
	}
	if err = os.MkdirAll(filepath.Dir(dir), 0700); err != nil {
		return "", err
	}
	if err = os.Rename(tmp, dir); err != nil && !errors.Is(err, fs.ErrExist) {
		if _, statErr := os.Stat(dir); statErr != nil {
			return "", err
		}
	}
	return dir, nil
}

// Ready lists present environment keys, qualified variants
// (contract.ReadyKey) and variants whose check failed (contract.FailedKey).
// A check recorded on a device or host whose fingerprint has since changed
// no longer counts, passed or failed.
func (c *Cache) Ready(inv contract.Inventory) []string {
	return c.ReadyWithBuilds(inv, nil)
}

// ReadyWithBuilds recovers receipts during the first inventory after
// rebind. Only the queue knows which offer might still be outstanding.
func (c *Cache) ReadyWithBuilds(inv contract.Inventory, builds map[string]contract.EnvironmentPreparation) []string {
	blocked := map[string]bool{}
	out := c.collectReady(inv, blocked, builds)
	out = slices.DeleteFunc(out, func(key string) bool { return blocked[key] })
	sort.Strings(out)
	return slices.Compact(out)
}

// AttemptFailures reports only the failed routes for the current inventory.
// Attempt-only workers never consult the host cache or reuse a pass.
func (c *Cache) AttemptFailures(inv contract.Inventory) []string {
	var out []string
	c.attemptFailures.Range(func(_, value any) bool {
		ch := value.(check)
		if ch.current(inv) {
			out = append(out, ch.readyKey("check_failed:"))
		}
		return true
	})
	sort.Strings(out)
	return slices.Compact(out)
}

func (c *Cache) collectReady(inv contract.Inventory, blocked map[string]bool, builds map[string]contract.EnvironmentPreparation) []string {
	var out []string
	if c.public != nil {
		out = append(out, c.public.collectReady(inv, blocked, builds)...)
	}
	if c.project != nil {
		out = append(out, c.project.collectReady(inv, blocked, builds)...)
	}
	failures, _ := filepath.Glob(filepath.Join(c.root, failedDir, "*.json"))
	for _, f := range failures {
		var ch check
		if b, err := os.ReadFile(f); err == nil && json.Unmarshal(b, &ch) == nil && ch.current(inv) {
			out = append(out, ch.readyKey("check_failed:"))
			// Also suppress a host-wide warm hint from another cache.
			blocked[ch.readyKey("qualified:")] = true
			blocked["qualified:"+ch.Extension+"/"+ch.Variant] = true
		}
	}
	passes := make(map[string][]string)
	dirs, _ := os.ReadDir(filepath.Join(c.root, envsDir))
	for _, d := range dirs {
		dir := c.envDir(d.Name())
		m, err := readMarker(dir)
		if err != nil || m.Key != d.Name() || m.needsWheelCheck() || !m.currentBuild() {
			continue
		}
		if builds != nil && m.PrepareID != "" && m.Build > 0 {
			elapsed := m.Build
			builds[m.Key] = contract.EnvironmentPreparation{State: contract.EnvironmentReady, PrepareID: m.PrepareID, BuildElapsed: &elapsed}
		}
		out = append(out, d.Name())
		files, _ := filepath.Glob(filepath.Join(dir, ".myce-checks", "*.json"))
		imageChecks, _ := filepath.Glob(filepath.Join(c.root, imageChecksDir, d.Name(), "*.json"))
		files = append(files, imageChecks...)
		for _, f := range files {
			ch, ok := readPass(f)
			if !ok || !ch.current(inv) {
				continue
			}
			out = append(out, ch.readyKey("qualified:"))
			if len(ch.Devices) == 1 {
				base := "qualified:" + ch.Extension + "/" + ch.Variant
				for id := range ch.Devices {
					passes[base] = append(passes[base], id)
				}
			}
		}
	}
	// The estimator uses a host-wide warm hint before picking a card.
	// Publish it only if every sibling has its own current pass.
	for base, ids := range passes {
		parts := strings.Split(base, "/")
		if len(parts) == 5 && !slices.ContainsFunc(inv.Devices, func(d contract.Device) bool {
			return d.Platform == parts[3] && !slices.Contains(ids, d.ID)
		}) {
			out = append(out, base)
		}
	}
	return out
}

const imageChecksDir = "image-checks"

func checkFingerprint(d contract.Device) string {
	if d.Identity == "" {
		return d.Fingerprint
	}
	return hash([]string{d.Identity, d.Fingerprint})
}

// Single-card receipts apply only to the named device. CPU and collective
// checks keep the variant key and cannot qualify an individual card.
func (ch check) readyKey(prefix string) string {
	key := prefix + ch.Extension + "/" + ch.Variant
	if len(ch.Devices) == 1 {
		for id := range ch.Devices {
			return key + "/" + id
		}
	}
	if len(ch.Devices) > 1 && prefix == "check_failed:" {
		return key + "/" + contract.CheckDeviceSet(slices.Collect(maps.Keys(ch.Devices)))
	}
	return key
}

// current reports a check made on this machine as it is now, by this worker's
// translation if the variant is rebuilt.
func (ch check) current(inv contract.Inventory) bool {
	if !contract.WrittenKey(ch.Variant) && ch.Translation != anygpu.Version() {
		return false
	}
	if ch.Host != "" && ch.Host != inv.Fingerprint {
		return false
	}
	for id, fp := range ch.Devices {
		if !slices.ContainsFunc(inv.Devices, func(d contract.Device) bool { return d.ID == id && checkFingerprint(d) == fp }) {
			return false
		}
	}
	return true
}

// Entries lists complete environments, unfinished builds and uv downloads for the sweep.
func (c *Cache) Entries() []contract.CacheEntry {
	var out []contract.CacheEntry
	if c.public == nil {
		out = c.publicWheelEntries()
		uses, _ := os.ReadDir(filepath.Join(c.root, wheelUsesDir))
		for _, entry := range uses {
			key := entry.Name()
			if !entry.IsDir() || !wheelDigest.MatchString(key) || exists(c.envDir(key)) {
				continue
			}
			if wheels, err := retainedWheelDigests(c.root, key); err == nil && len(wheels) == 0 {
				if info, err := entry.Info(); err == nil {
					out = append(out, contract.CacheEntry{Key: key, Volume: c.root, LastUsed: info.ModTime()})
				}
			}
		}
	}
	out = append(out, c.packageDownloads()...)
	dirs, _ := os.ReadDir(filepath.Join(c.root, envsDir))
	for _, d := range dirs {
		if !d.IsDir() || strings.HasPrefix(d.Name(), ".") {
			continue
		}
		dir := c.envDir(d.Name())
		entry := contract.CacheEntry{Key: d.Name(), Volume: c.root}
		if m, err := readMarker(dir); err == nil && m.Key == entry.Key {
			info, err := os.Stat(filepath.Join(dir, markerFile))
			if err != nil {
				continue
			}
			entry.Bytes, entry.LastUsed, entry.Recreate = m.Bytes, info.ModTime(), m.Build
			entry.Environment = c.public != nil && m.currentBuild() && !m.needsWheelCheck() // not an image cache
			if m.IsolatedBuild && m.RecipeKey != "" {
				entry.ProtectionKey = contract.RegisteredImageProtection(m.RecipeKey)
			}
		} else if info, err := d.Info(); err == nil {
			entry.Bytes, entry.LastUsed = treeBytes(dir), info.ModTime()
		}
		out = append(out, entry)
	}
	if dir := filepath.Join(c.root, pythonDir); c.public != nil && exists(dir) && slices.ContainsFunc(out, func(e contract.CacheEntry) bool { return e.Environment }) {
		// Environments run on it, so it goes with the last one (TrimIdlePackages).
		out = append(out, contract.CacheEntry{Key: pythonDir, Volume: c.root, Bytes: c.downloadBytes(dir, false), InUse: true, Environment: true})
	}
	c.mu.Lock()
	for i := range out {
		out[i].InUse = out[i].InUse || c.recovered > 0 || c.inUse[out[i].Key] > 0
	}
	c.mu.Unlock()
	// Recovered commands can read the installed environments. uv copies
	// packages into them, and removeUVDownloads checks the installer's lock.
	for _, key := range []string{uvDownloadsKey, publicUVDownloadsKey, retiredPublicUVDownloadsKey} {
		if downloads, ok := c.uvDownloads(key); ok {
			out = append(out, downloads)
		}
	}
	return append(out, c.evictedDownloadEntries()...)
}

// Remove evicts one environment that nothing holds. An image's card checks
// stay: they cover the extension, this machine and the cards, so the same
// image built again needs no new check.
func (c *Cache) Remove(ctx context.Context, key string) error {
	if key == uvDownloadsKey || key == publicUVDownloadsKey || key == retiredPublicUVDownloadsKey {
		return c.removeUVDownloads(ctx, key)
	}
	if slices.Contains(packageDownloads, key) {
		return c.removePackageDownloads(key)
	}
	if digest, ok := strings.CutPrefix(key, publicWheelDir+"/"); ok && wheelDigest.MatchString(strings.TrimSuffix(digest, partialWheel)) {
		return c.removePublicWheel(key)
	}
	if !filepath.IsLocal(key) || filepath.Base(key) != key || strings.HasPrefix(key, ".") {
		return errors.New("invalid environment cache key")
	}
	// An acquire holds the key lock while asking the sweep for room.
	unlock, ok := c.tryLockKey(key)
	if !ok {
		return fmt.Errorf("environment %s is in use", short(key))
	}
	defer unlock()
	err := c.removeEnvironment(key)
	if c.public == nil && wheelDigest.MatchString(key) && errors.Is(err, fs.ErrNotExist) {
		wheels, err := retainedWheelDigests(c.root, key)
		if err != nil || len(wheels) != 0 {
			return err
		}
		return os.RemoveAll(filepath.Join(c.root, wheelUsesDir, key))
	}
	return err
}

// removeEnvironment requires the key lock. The ready path disappears
// atomically, so neither an acquire nor Ready can see a half-removed tree.
func (c *Cache) removeEnvironment(key string) error {
	dir := c.envDir(key)
	if !c.buildInactive(dir) {
		return fmt.Errorf("environment build %s may still be running", short(key))
	}
	trash := filepath.Join(c.root, envsDir, ".evict-"+rand.Text())
	c.mu.Lock()
	if c.recovered > 0 || c.inUse[key] > 0 {
		c.mu.Unlock()
		return fmt.Errorf("environment %s is in use", short(key))
	}
	err := os.Rename(dir, trash)
	c.mu.Unlock()
	if err != nil {
		return err
	}
	return os.RemoveAll(trash)
}
