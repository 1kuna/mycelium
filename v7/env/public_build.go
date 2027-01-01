package env

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"mycelium/v7/confine"
	"mycelium/v7/contract"

	"github.com/pelletier/go-toml/v2"
)

const publicBuilds = "builds"
const wheelPlanFile = "pylock.toml"

type wheelPlan struct {
	document map[string]any
	packages []map[string]any
	wheels   []plannedWheel
	owners   map[string]string // candidate digest to distribution and version
}

type plannedWheel struct {
	artifact map[string]any
	wheel    directWheel
}

// parseWheelPlan reads a wheel lock. Partial leaves out each package that has no
// wheel instead of refusing the plan.
func parseWheelPlan(data []byte, authored, partial bool) (wheelPlan, error) {
	noWheel := fmt.Errorf("%w: every distribution must have a verified wheel", contract.ErrPublicEnvironment)
	badPlan := fmt.Errorf("%w: invalid wheel plan", contract.ErrPublicEnvironmentBuild)
	var raw struct {
		Version  string           `toml:"lock-version"`
		Creator  string           `toml:"created-by"`
		Python   string           `toml:"requires-python"`
		Envs     []string         `toml:"environments"`
		Packages []map[string]any `toml:"packages"`
	}
	err := toml.Unmarshal(data, &raw)
	if err != nil || raw.Version != "1.0" || raw.Creator == "" {
		return wheelPlan{}, badPlan
	}
	if partial {
		raw.Packages = slices.DeleteFunc(raw.Packages, func(pkg map[string]any) bool { return !hasWheel(pkg) })
	}
	plan := wheelPlan{packages: raw.Packages, owners: make(map[string]string)}
	for _, pkg := range raw.Packages {
		name, _ := pkg["name"].(string)
		version, _ := pkg["version"].(string)
		if name == "" || version == "" {
			return wheelPlan{}, badPlan
		}
		if pkg["directory"] != nil || pkg["vcs"] != nil || authored && pkg["sdist"] != nil {
			return wheelPlan{}, noWheel
		}
		if index := pkg["index"]; index != nil {
			if source, ok := index.(string); !ok || publicPythonURL(source) == nil {
				return wheelPlan{}, noWheel
			}
			delete(pkg, "index")
		}
		wheels, _ := pkg["wheels"].([]any)
		archive := pkg["archive"]
		if len(wheels) == 0 && archive == nil {
			return wheelPlan{}, noWheel
		}
		if len(wheels) != 0 && archive != nil {
			return wheelPlan{}, badPlan
		}
		// An export is portable and can include a source alternative for a
		// wheel package. Give uv only wheels when it selects for this host.
		delete(pkg, "sdist")
		id := normalizedPackage(name) + "==" + version
		for _, candidate := range wheelCandidates(pkg) {
			wheel, err := reportedWheel(candidate)
			if err != nil {
				return wheelPlan{}, err
			}
			if wheel.size > 0 && !authored {
				return wheelPlan{}, noWheel
			}
			// reportedWheel validated the artifact and its digest.
			plan.wheels = append(plan.wheels, plannedWheel{candidate.(map[string]any), wheel})
			plan.owners[wheel.digest] = id
		}
	}
	doc := map[string]any{"lock-version": raw.Version, "created-by": raw.Creator, "packages": raw.Packages}
	if raw.Python != "" {
		doc["requires-python"] = raw.Python
	}
	if len(raw.Envs) != 0 {
		doc["environments"] = raw.Envs
	}
	plan.document = doc
	return plan, nil
}

// uv can report several compatible wheels for a native package. Only
// the archive it installed identifies the image. Bind each digest to its
// distribution so swapping two packages' candidates changes the key.
func (p wheelPlan) imageKey(recipe string, installed []string) string {
	if len(installed) != len(p.packages) {
		return ""
	}
	selected := make(map[string]string, len(installed))
	for _, digest := range installed {
		id := p.owners[digest]
		if id == "" || selected[id] != "" {
			return ""
		}
		selected[id] = digest
	}
	return hash(struct {
		Recipe string
		Wheels map[string]string
	}{recipe, selected})
}

func wheelCandidates(pkg map[string]any) []any {
	if archive := pkg["archive"]; archive != nil {
		return []any{archive}
	}
	wheels, _ := pkg["wheels"].([]any)
	return wheels
}

// hasWheel is false for a package uv must build from its source.
func hasWheel(pkg map[string]any) bool {
	if archive, ok := pkg["archive"].(map[string]any); ok {
		source, _ := archive["url"].(string)
		u, err := url.Parse(source)
		return err == nil && strings.HasSuffix(u.Path, ".whl")
	}
	return len(wheelCandidates(pkg)) != 0
}

// add includes wheels that uv did not plan.
func (p *wheelPlan) add(wheels []namedWheel) {
	for _, b := range wheels {
		artifact := map[string]any{"hashes": map[string]any{"sha256": b.wheel.digest}}
		pkg := map[string]any{"name": b.name, "version": b.version, "wheels": []any{artifact}}
		// A cached source wheel can be a build dependency even when the
		// locked runtime pin does not apply here. uv must keep that choice.
		if b.marker != "" {
			pkg["marker"] = b.marker
		}
		p.packages = append(p.packages, pkg)
		p.wheels = append(p.wheels, plannedWheel{artifact, b.wheel})
	}
	p.document["packages"] = p.packages
}

func (p *wheelPlan) names(pkg string) (n int) {
	for _, planned := range p.packages {
		if name, _ := planned["name"].(string); normalizedPackage(name) == pkg {
			n++
		}
	}
	return n
}

func reportedWheel(candidate any) (directWheel, error) {
	a, _ := candidate.(map[string]any)
	source, _ := a["url"].(string)
	hashes, _ := a["hashes"].(map[string]any)
	digest, _ := hashes["sha256"].(string)
	if a["path"] != nil {
		return directWheel{}, contract.ErrPublicEnvironment
	}
	u, err := url.Parse(source)
	if err == nil && u.Host == projectWheelHost && wheelDigest.MatchString(digest) {
		return projectWheel(u, strings.ToLower(digest))
	}
	return publicWheel(source, digest)
}

func (p wheelPlan) rewrite(add func(directWheel) string) ([]byte, error) {
	for _, item := range p.wheels {
		item.artifact["url"] = add(item.wheel)
		delete(item.artifact, "size")
	}
	return toml.Marshal(p.document)
}

func (c *Cache) preparePublic(ctx context.Context, req contract.EnvRequest) (_ contract.Activation, err error) {
	logs := req.Logs
	if logs == nil {
		logs = io.Discard
	}
	m, ready, err := c.acquirePublic(ctx, req, logs)
	if err != nil {
		return contract.Activation{}, err
	}
	key := m.Key
	dir := c.envDir(key)

	// A private image already lives at its final, attempt-owned path, and a
	// guest that borrows a shared one can't write to it.
	if req.AttemptOnly || req.Lent {
		return c.withSharedHold(activation(dir, m)), nil
	}
	// A published image does not expose the shared activation path.
	act := contract.Activation{Key: key, Build: m.Build}
	if req.ViewRoot != "" {
		if req.ForceImageCopy {
			act, err = c.copyLaunchImage(ctx, dir, req, m)
		} else {
			act, err = c.privateView(ctx, dir, req, m)
			if errors.Is(err, contract.ErrPublicViewUnavailable) && ctx.Err() == nil {
				reason := WheelImageReason(contract.ErrPublicViewUnavailable)
				if req.ViewFailed != nil {
					req.ViewFailed(reason)
				}
				if isImageRecipe(req.Recipe) {
					act, err = c.copyLaunchImage(ctx, dir, req, m)
					act.ViewReason = reason
				}
			}
		}
		if err != nil {
			c.Release(key)
			return act, err
		}
		recordView := req.RecordReusedImageView
		if recordView == nil {
			recordView = req.RecordPublicEnvironment
		}
		if act.View != nil && ready && recordView != nil {
			if err := recordView(key); err != nil {
				act.CloseViews()
				c.Release(key)
				return contract.Activation{}, errors.Join(err, removePartialView(req.ViewRoot))
			}
		}
		if act.View != nil {
			fmt.Fprintf(logs, "environment %s: private view prepared by %s in %s\n", short(key), act.View.Method, act.View.Duration.Round(time.Microsecond))
		} else {
			fmt.Fprintf(logs, "environment %s: copied verified image for the attempt\n", short(key))
		}
	}
	return c.withSharedHold(act), nil
}

// The recipe lock serializes refresh and installation. For an unhashed
// recipe the selected image has its own key, also locked against eviction
// until the attempt has acquired its hold.
func (c *Cache) acquirePublic(ctx context.Context, req contract.EnvRequest, logs io.Writer) (marker, bool, error) {
	recipe := req.Recipe.Key
	var unlock func()
	var err error
	// A required wheel or isolated image has no alternative while its
	// recipe is locked. A cache-only probe for an optional view can move on.
	if req.CacheOnly && !isImageRecipe(req.Recipe) {
		var ok bool
		unlock, ok = c.tryLockKey(recipe)
		if !ok {
			return marker{}, false, viewUnavailable("environment image cache key is busy")
		}
	} else {
		unlock, err = c.lockBuildKey(ctx, recipe, req)
		if err != nil {
			return marker{}, false, err
		}
	}
	defer func() { unlock() }()
	if err := ctx.Err(); err != nil {
		return marker{}, false, err
	}

	var resolved wheelPlan
	if raw := req.Recipe.Files["requirements.txt"]; req.PrivateRoot != "" && !isImageRecipe(req.Recipe) &&
		len(raw) != 0 && !publicRequirements(string(raw)) {
		if req.CacheOnly {
			return marker{}, false, viewUnavailable("cache-only shared requirements builds need SHA-256 pins")
		}
		resolved, err = c.resolveRegistry(ctx, req, logs)
		if err != nil {
			return marker{}, false, publicStep("could not resolve current registry wheels", err, ctx)
		}
	}
	if m, ok, err := c.readyPublic(ctx, req.Recipe, resolved); ok || err != nil {
		if ok && m.Key == req.Recipe.Key {
			c.offerImage(req.Recipe, m)
		}
		return m, ok, err
	}
	if req.CacheOnly {
		if req.PrivateRoot != "" && !isImageRecipe(req.Recipe) && !publicPythonRecipe(req.Recipe) {
			return marker{}, false, viewUnavailable("no verified image is ready. Shared uv.lock builds need verified public registry wheels for every dependency")
		}
		if isImageRecipe(req.Recipe) {
			return marker{}, false, cacheMiss(recipe)
		}
		return marker{}, false, viewUnavailable("environment image is no longer ready")
	}
	if req.ViewRoot != "" && !req.ForceImageCopy && (!isImageRecipe(req.Recipe) || req.ImageCopyRoot == "") {
		if err := c.probeView(ctx, req); err != nil {
			return marker{}, false, err
		}
	}
	if resolved.document == nil {
		if err := c.startPublicImage(ctx, req, recipe); err != nil {
			return marker{}, false, err
		}
	}
	// A hashed recipe names its image before any install, so a machine of
	// the same kind may already have built and published it.
	if resolved.document == nil {
		if m, ok := c.fetchImage(ctx, req, logs); ok {
			c.hold(m.Key)
			return m, false, nil
		}
	}
	if req.Recipe.IsolatedImage() {
		m, err := c.buildIsolated(ctx, req, logs)
		if err != nil {
			return marker{}, false, err
		}
		c.hold(m.Key)
		return m, false, nil
	}
	// Peer images reserve their archive and destination in installImage.
	// Charge a local build only once that is the work we are about to do.
	bytes := cmp.Or(max(c.measuredBytes(recipe), req.Recipe.StagingEstimate), req.Recipe.BuildDisk(nil))
	hold, err := c.reserveBuild(c.buildWrite(ctx, recipe, req.AttemptOnly), bytes)
	if err != nil {
		return marker{}, false, err
	}
	if hold != nil {
		defer hold.Release()
	}
	m, reused, err := c.buildPublic(ctx, req, logs, resolved)
	if err == nil && resolved.document != nil {
		if err := c.saveSelection(recipe, m.WheelDigests); err != nil {
			c.Release(m.Key)
			return marker{}, false, publicStep("could not record selected wheels", err, ctx)
		}
	}
	return m, reused, err
}

func (c *Cache) selectionFile(recipe string) string {
	return filepath.Join(c.root, "wheel-selections", recipe)
}

func (c *Cache) readyPublic(ctx context.Context, r contract.EnvironmentRecipe, resolved wheelPlan) (marker, bool, error) {
	key := r.Key
	var installed []string
	if resolved.document != nil {
		// The last selection is only a lookup hint. Recompute its identity
		// from today's candidates and check the published marker as well.
		b, err := os.ReadFile(c.selectionFile(r.Key))
		if err != nil || json.Unmarshal(b, &installed) != nil {
			return marker{}, false, nil
		}
		key = resolved.imageKey(r.Key, installed)
		if key == "" {
			return marker{}, false, nil
		}
		unlock, err := c.lockKeyContext(ctx, key)
		if err != nil {
			return marker{}, false, err
		}
		defer unlock()
	}
	return c.holdReadyImage(r, key, installed)
}

// The caller holds the image key against eviction.
func (c *Cache) holdReadyImage(r contract.EnvironmentRecipe, key string, installed []string) (marker, bool, error) {
	m, err := readMarker(c.envDir(key))
	ready := err == nil && m.Key == key && m.WheelRecordsChecked &&
		(m.Public && !r.IsolatedImage() || m.IsolatedBuild && r.IsolatedImage())
	if !ready {
		return marker{}, false, nil
	}
	if key != r.Key && !slices.Equal(m.WheelDigests, installed) {
		return marker{}, false, viewUnavailable("the image's wheel digests do not match the registry")
	}
	c.hold(key)
	return m, true, nil
}

func (c *Cache) buildPublic(ctx context.Context, req contract.EnvRequest, logs io.Writer, resolved wheelPlan) (m marker, reused bool, err error) {
	defer foregroundBuildPhase(req, "")
	recipe := req.Recipe.Key
	start := time.Now()
	stage := c.buildStage(recipe)
	if err := c.cleanPublicBuild(ctx, stage); err != nil {
		return marker{}, false, err
	}
	defer func() {
		if cleanup := os.RemoveAll(stage); cleanup != nil {
			if err == nil {
				c.Release(m.Key)
			}
			err = errors.Join(err, cleanup)
		}
	}()
	if err := os.MkdirAll(stage, 0700); err != nil {
		return marker{}, false, publicStep("could not create the wheel build folder", err, ctx)
	}
	// uv writes physical paths into launchers. Install and relocate from the
	// same spelling even if the configured cache lives behind a symlink.
	installRoot, err := filepath.EvalSymlinks(stage)
	if err != nil {
		return marker{}, false, publicStep("could not resolve the wheel build folder", err, ctx)
	}
	image := filepath.Join(installRoot, "image")
	foregroundBuildPhase(req, "install")
	m, err = c.installPublic(ctx, req, logs, resolved, stage, image)
	if err != nil {
		return marker{}, false, publicStep("could not build a verified wheel image", err, ctx)
	}
	foregroundBuildPhase(req, "publish")
	if resolved.document != nil {
		m.Key = resolved.imageKey(recipe, m.WheelDigests)
		if m.Key == "" {
			return marker{}, false, fmt.Errorf("%w: installed wheels differ from the registry plan", contract.ErrPublicEnvironment)
		}
		unlock, err := c.lockKeyContext(ctx, m.Key)
		if err != nil {
			return marker{}, false, err
		}
		defer unlock()
		// A registry can restore a previously withdrawn wheel while the
		// corresponding image is still in use by an earlier attempt.
		if prior, ready, err := c.holdReadyImage(req.Recipe, m.Key, m.WheelDigests); ready || err != nil {
			return prior, ready, err
		}
		if err := c.startPublicImage(ctx, req, m.Key); err != nil {
			return marker{}, false, err
		}
		if err := c.retainSelection(ctx, stage, m); err != nil {
			return marker{}, false, publicStep("could not retain selected wheels", err, ctx)
		}
	}
	if err := normalizeImageLinks(ctx, image); err != nil {
		return marker{}, false, publicStep("could not publish a verified wheel image", err, ctx)
	}
	if err := relocatePython(ctx, image, image, c.envDir(m.Key), overwrite); err != nil {
		return marker{}, false, publicStep("could not publish a verified wheel image", err, ctx)
	}
	m.measure(req, start)
	m.Bytes = treeBytes(image)
	if err := c.publishImageTree(ctx, image, m, logs); err != nil {
		return marker{}, false, publicStep("could not publish a verified wheel image", err, ctx)
	}
	c.recordBytes(recipe, m.Bytes)
	c.hold(m.Key)
	return m, false, nil
}

func (c *Cache) startPublicImage(ctx context.Context, req contract.EnvRequest, key string) error {
	if req.RecordPublicEnvironment != nil {
		if err := req.RecordPublicEnvironment(key); err != nil {
			return err
		}
	}
	if _, err := os.Lstat(c.envDir(key)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	} else if err == nil {
		if err := c.removeEnvironment(key, 0); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (c *Cache) retainSelection(ctx context.Context, stage string, m marker) error {
	if err := os.MkdirAll(filepath.Join(c.root, publicWheelDir), 0700); err != nil {
		return err
	}
	for _, digest := range m.WheelDigests {
		if err := c.recordWheelUse(m.Key, digest); err != nil {
			return err
		}
		key := publicWheelDir + "/" + digest
		unlock, err := c.lockKeyContext(ctx, key)
		if err != nil {
			return err
		}
		// Only cache misses produced a staged file.
		err = os.Rename(filepath.Join(stage, key), filepath.Join(c.root, key))
		unlock()
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return err
		}
	}
	return nil
}

func (c *Cache) saveSelection(recipe string, digests []string) error {
	selection := c.selectionFile(recipe)
	if err := os.MkdirAll(filepath.Dir(selection), 0700); err != nil {
		return err
	}
	b, err := json.Marshal(digests)
	if err != nil {
		return err
	}
	return writeFile(selection, b)
}

// Run the resolver and installer under the same custody, cancellation and
// diagnostic rules. Both use scratch isolated from the job's files.
func (c *Cache) wheelCommand(ctx context.Context, req contract.EnvRequest, stage string, env map[string]string, m *marker) (func(bool, ...string) error, error) {
	r := req.Recipe
	uv, err := c.tool(ctx, "uv", env["PATH"])
	if err != nil {
		return nil, installerFailure(r.Key, err, installerOutput{}, installerLock{}, nil)
	}
	lock := readInstallerLock(r, "uv")
	version, err := c.preflightInstaller(ctx, uv, stage, env, req, lock)
	if err != nil {
		return nil, err
	}
	return func(network bool, args ...string) error {
		argv := append([]string{uv, "--no-config", "--no-progress"}, args...)
		// Resolver and installer diagnostics can include URLs supplied in
		// a rejected lock. Record the step names and typed results instead.
		reading, output, err := runInstaller(ctx, req, true, "", env, func(output *installerOutput, env map[string]string) (contract.AttemptReading, error) {
			return c.exec(ctx, argv, stage, env, nil, nil, network, req, req.BackgroundRAM, output, filepath.Join(stage, stepFile), nil, "", contract.OverlayMain)
		})
		m.CPUSeconds += reading.CPUSeconds
		if ctx.Err() != nil && !IsInstallerExit(err) && !hostRefusal(err) {
			return context.Cause(ctx)
		}
		return installerFailure(r.Key, err, output, lock, version)
	}, nil
}

func readWheelPlan(stage string, authored bool) (wheelPlan, error) {
	data, err := confine.ReadFile(stage, wheelPlanFile, contract.RequestBodyLimit)
	if err != nil {
		return wheelPlan{}, err
	}
	return parseWheelPlan(data, authored, false)
}

func (c *Cache) resolveRegistry(ctx context.Context, req contract.EnvRequest, logs io.Writer) (_ wheelPlan, err error) {
	r := req.Recipe
	stage := c.buildStage(r.Key)
	if err := c.cleanPublicBuild(ctx, stage); err != nil {
		return wheelPlan{}, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(stage)) }()
	if err := os.MkdirAll(stage, 0700); err != nil {
		return wheelPlan{}, err
	}
	if err := os.WriteFile(filepath.Join(stage, "requirements.txt"), r.Files["requirements.txt"], 0600); err != nil {
		return wheelPlan{}, err
	}
	run, err := c.wheelCommand(ctx, req, stage, buildEnv(stage, stage), &marker{})
	if err != nil {
		return wheelPlan{}, err
	}
	fmt.Fprintf(logs, "environment %s: refreshing registry wheel digests with uv\n", short(r.Key))
	if err := run(true, "pip", "compile", "--refresh", "--no-build", "--no-deps", "--no-python-downloads",
		"--python-version", r.Python, "--format", wheelPlanFile, "-o", wheelPlanFile, "requirements.txt"); err != nil {
		return wheelPlan{}, err
	}
	return readWheelPlan(stage, false)
}

func (c *Cache) installPublic(ctx context.Context, req contract.EnvRequest, logs io.Writer, resolved wheelPlan, stage, image string) (marker, error) {
	r := req.Recipe

	// The only directory that will be published. Recipe text, uv's
	// unverified cache, reports and download scratch stay outside it.
	if err := os.Mkdir(image, 0700); err != nil {
		return marker{}, err
	}
	for name, b := range r.Files {
		if err := os.WriteFile(filepath.Join(stage, name), b, 0600); err != nil {
			return marker{}, err
		}
	}
	env := buildEnv(stage, stage)
	env["UV_PYTHON_INSTALL_DIR"] = filepath.Join(image, "python")
	prefix := filepath.Join(image, "venv")
	python := filepath.Join(prefix, "bin", "python")
	m := marker{Key: r.Key, Backend: r.Backend, Public: true, WheelRecordsChecked: true,
		Activation: map[string]string{"PATH": "venv/bin", "VIRTUAL_ENV": "venv"}}
	run, err := c.wheelCommand(ctx, req, stage, env, &m)
	if err != nil {
		return marker{}, err
	}
	if err := run(true, "venv", "--no-project", "--python", r.Python, prefix); err != nil {
		return marker{}, fmt.Errorf("create wheel image Python virtual environment: %w", err)
	}
	authored := r.LockedWheels()
	requirements := len(r.Files["requirements.txt"]) != 0
	var pinPython string
	if requirements {
		// uv inspects its target interpreter before syncing. Keep that
		// probe away from any installed wheel's Python startup hooks.
		pinVenv := filepath.Join(stage, "pin-venv")
		if err := run(true, "venv", "--no-project", "--python", r.Python, pinVenv); err != nil {
			return marker{}, fmt.Errorf("create clean Python for requirement pin check: %w", err)
		}
		pinPython = filepath.Join(pinVenv, "bin", "python")
	}
	plan := resolved
	if plan.document == nil {
		if !authored {
			fmt.Fprintf(logs, "environment %s: resolving wheels with uv\n", short(r.Key))
			if requirements {
				err = run(true, "pip", "compile", "--no-build", "--no-deps", "--python", python, "--format", wheelPlanFile, "-o", wheelPlanFile, "requirements.txt")
			} else {
				err = run(false, "export", "--offline", "--frozen", "--no-dev", "--no-emit-project", "--format", wheelPlanFile, "-o", wheelPlanFile)
			}
			if err != nil {
				return marker{}, publicStep("uv could not resolve a wheel plan", err, ctx)
			}
		}
		plan, err = readWheelPlan(stage, authored)
		if err != nil {
			return marker{}, err
		}
	}
	if resolved.document != nil {
		m.Key = "" // uv has not selected the image's wheels yet
	}
	wheelLock, server, err := c.serveWheels(ctx, stage, m.Key, r.WheelProject, nil, plan, nil, !req.PrivateOutput)
	if err != nil {
		return marker{}, err
	}
	defer server.release()
	if err := os.WriteFile(filepath.Join(stage, wheelPlanFile), wheelLock, 0600); err != nil {
		return marker{}, err
	}
	for _, key := range []string{"NO_PROXY", "no_proxy"} {
		env[key] = strings.Trim(env[key]+",127.0.0.1", ",")
	}
	// Use an empty uv cache for installation. The only package URLs it
	// sees are those in the verified wheel broker's plan.
	env["UV_CACHE_DIR"] = filepath.Join(stage, "install-cache")
	fmt.Fprintf(logs, "environment %s: installing verified wheels\n", short(r.Key))
	err = run(true, "pip", "sync", "--python", python, "--no-build", "--no-index", "--require-hashes", wheelPlanFile)
	if err != nil {
		if wheelErr := server.close(); wheelErr != nil {
			return marker{}, wheelErr
		}
		return marker{}, publicStep("uv could not install the wheel plan", err, ctx)
	}
	if wheelErr := server.downloadFailures(); wheelErr != nil {
		return marker{}, wheelErr
	}
	if requirements {
		// Only the verified broker can answer a network request during
		// the pin check. Its default handler rejects every other origin.
		for _, key := range []string{"HTTP_PROXY", "http_proxy", "HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"} {
			env[key] = server.origin()
		}
		env["NO_PROXY"], env["no_proxy"] = "127.0.0.1", "127.0.0.1"
		if err := verifyRequirementPins(stage, r.Files["requirements.txt"], server, run, pinPython); err != nil {
			return marker{}, publicStep("uv rejected the submitted requirement pins", err, ctx)
		}
	}
	if err := server.close(); err != nil {
		return marker{}, err
	}

	if err := checkWheelRecords(ctx, image, m); err != nil {
		return marker{}, publicStep("wheel RECORD integrity check failed", err, ctx)
	}
	if err := checkArchiveRecords(ctx, prefix, server.wheels); err != nil {
		return marker{}, publicStep("installed RECORD differs from verified wheels", err, ctx)
	}
	for _, entry := range server.wheels {
		if entry.file != nil {
			m.WheelDigests = append(m.WheelDigests, entry.wheel.digest)
		}
	}
	slices.Sort(m.WheelDigests)
	m.WheelDigests = slices.Compact(m.WheelDigests)
	return m, nil
}

// All verified images become visible through the same protected rename.
func (c *Cache) publishImageTree(ctx context.Context, image string, m marker, logs io.Writer) error {
	return c.publishImageTreeWithRename(ctx, image, m, logs, os.Rename)
}

func (c *Cache) publishImageTreeWithRename(ctx context.Context, image string, m marker, logs io.Writer, rename func(string, string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := c.shareFiles(ctx, image, m.Key, logs); err != nil {
		return err
	}
	data, err := json.Marshal(m)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(image, markerFile), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	dst := c.envDir(m.Key)
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return err
	}
	return c.publishEnvironment(ctx, image, func() error { return rename(image, dst) })
}

func publicStep(message string, err error, ctx context.Context) error {
	if hostRefusal(err) {
		return err
	}
	if cause := context.Cause(ctx); cause != nil && !IsInstallerExit(err) {
		return cause
	}
	return fmt.Errorf("%w: %s: %w", contract.ErrPublicEnvironmentBuild, message, err)
}

// uv compile reports the selected artifact but does not enforce the input's
// pins. Check them against the wheelhouse with a clean interpreter. uv 0.9.27
// reads hashes from HTTP URL fragments, but ignores them for file URLs.
func verifyRequirementPins(stage string, raw []byte, server *wheelServer, run func(bool, ...string) error, python string) error {
	wheels := server.completed()
	paths := slices.SortedFunc(maps.Keys(wheels), func(a, b string) int {
		return cmp.Compare(len(wheels[b].wheel.source), len(wheels[a].wheel.source))
	})
	pins := string(raw)
	// The target and uv's unpacked cache are both disposable. Link them
	// so checking the pins doesn't write another copy of the payload.
	args := []string{"pip", "sync", "--python", python, "--no-index", "--no-build", "--require-hashes", "--link-mode", "hardlink"}
	resolved := make(map[string]string)
	for _, path := range paths {
		entry := wheels[path]
		if entry.file == nil {
			continue
		}
		dir := filepath.Join(stage, "wheelhouse", entry.wheel.digest)
		if err := os.MkdirAll(dir, 0700); err != nil {
			return err
		}
		if err := os.Link(entry.file.Name(), filepath.Join(dir, entry.wheel.filename)); err != nil && !errors.Is(err, fs.ErrExist) {
			return err
		}
		pins = strings.ReplaceAll(pins, entry.wheel.source, server.origin()+path)
		args = append(args, "--find-links", dir)
		distribution, _, _ := strings.Cut(entry.wheel.filename, "-")
		resolved[normalizedPackage(distribution)] = entry.wheel.digest
	}
	direct := pins != string(raw)
	if !direct {
		args = append(args, "--offline")
	}
	pins = completeRegistryPins(pins, resolved)
	if err := os.WriteFile(filepath.Join(stage, "pins.txt"), []byte(pins), 0600); err != nil {
		return err
	}
	return run(direct, append(args, "--target", filepath.Join(stage, "pin-check"), "pins.txt")...)
}

func completeRegistryPins(pins string, resolved map[string]string) string {
	// uv merges hashes from duplicate requirements. A synthesized hash must
	// never become an alternative to one the author supplied for that name.
	lines := slices.Collect(requirementLines(pins))
	names := make([]string, len(lines))
	for i, line := range lines {
		match := pinnedRequirement.FindStringSubmatch(line)
		if match == nil {
			continue
		}
		names[i] = normalizedPackage(match[1])
		if strings.Contains(line, "--hash=") {
			delete(resolved, names[i])
		}
	}
	for i, name := range names {
		if digest := resolved[name]; digest != "" {
			lines[i] += " --hash=sha256:" + digest
		}
	}
	return strings.Join(lines, "\n")
}

func normalizedPackage(name string) string {
	return strings.ToLower(pythonPackageSeparators.ReplaceAllString(name, "-"))
}

func (c *Cache) cleanPublicBuild(ctx context.Context, dir string) error {
	if err := c.settle(ctx, dir, true, io.Discard); err != nil {
		return err
	}
	return removeBuildStage(ctx, dir)
}

// SettlePrivateBuilds accounts for supervised installers that outlived the
// worker, including a fallback installer whose attempt will not be replayed.
// Only a pre-start grant recovered under the worker ledger lock has a replay time.
func SettlePrivateBuilds(ctx context.Context, root string, run contract.Runner, logs io.Writer, replayGrant time.Time) error {
	c := Cache{root: root, run: run, replayGrant: replayGrant}
	if err := c.settle(ctx, root, true, logs); err != nil {
		return err
	}
	for _, dir := range []string{filepath.Join(root, publicCacheDir), ProjectWheelCache(root)} {
		cache := Cache{root: dir, run: run, replayGrant: replayGrant}
		for path, clear := range cache.abandonedStages() {
			if err := clear(ctx); err != nil {
				return fmt.Errorf("build folder %s: %w", filepath.Base(path), err)
			}
		}
	}
	parent := filepath.Join(root, envsDir)
	dirs, err := os.ReadDir(parent)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, dir := range dirs {
		if dir.IsDir() && wheelDigest.MatchString(strings.TrimPrefix(dir.Name(), npmCachePrefix)) {
			if err := c.settle(ctx, filepath.Join(parent, dir.Name()), true, logs); err != nil {
				return err
			}
		}
	}
	return nil
}
