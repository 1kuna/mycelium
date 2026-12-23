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
	"path/filepath"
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
}

type plannedWheel struct {
	artifact map[string]any
	wheel    directWheel
}

func parseWheelPlan(data []byte, authored bool) (wheelPlan, error) {
	noWheel := fmt.Errorf("%w: every distribution must have a verified wheel", contract.ErrPublicEnvironment)
	badPlan := fmt.Errorf("%w: uv did not produce a valid wheel plan", contract.ErrPublicEnvironmentBuild)
	var raw struct {
		Version  string           `toml:"lock-version"`
		Creator  string           `toml:"created-by"`
		Python   string           `toml:"requires-python"`
		Envs     []string         `toml:"environments"`
		Packages []map[string]any `toml:"packages"`
	}
	if err := toml.Unmarshal(data, &raw); err != nil || raw.Version != "1.0" || raw.Creator != "uv" {
		return wheelPlan{}, badPlan
	}
	plan := wheelPlan{packages: raw.Packages}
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

func wheelCandidates(pkg map[string]any) []any {
	if archive := pkg["archive"]; archive != nil {
		return []any{archive}
	}
	wheels, _ := pkg["wheels"].([]any)
	return wheels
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

// prepareImage holds a recipe's image and attaches it for one launch.
func (c *Cache) prepareImage(ctx context.Context, req contract.EnvRequest) (_ contract.Activation, err error) {
	logs := req.Logs
	if logs == nil {
		logs = io.Discard
	}
	m, ready, err := c.acquireImage(ctx, req, logs)
	if err != nil {
		return contract.Activation{}, err
	}
	key := m.Key
	dir := c.envDir(key)

	// A private image already lives at its final, attempt-owned path.
	if req.AttemptOnly {
		return activation(dir, m), nil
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
				act, err = c.copyLaunchImage(ctx, dir, req, m)
				act.ViewReason = reason
			}
		}
		if err != nil {
			c.Release(key)
			return act, err
		}
		if act.View != nil && ready && req.RecordReusedImageView != nil {
			if err := req.RecordReusedImageView(key); err != nil {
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
	return act, nil
}

// The recipe lock serializes installation and holds the image against
// eviction until the attempt has acquired it.
func (c *Cache) acquireImage(ctx context.Context, req contract.EnvRequest, logs io.Writer) (marker, bool, error) {
	key := req.Recipe.Key
	unlock, err := c.lockKeyContext(ctx, key)
	if err != nil {
		return marker{}, false, err
	}
	defer func() {
		if unlock != nil {
			unlock()
		}
	}()
	if err := ctx.Err(); err != nil {
		return marker{}, false, err
	}
	cached := func() (marker, bool) {
		m, err := readMarker(c.envDir(key))
		return m, err == nil && m.matches(req.Recipe) && m.IsolatedBuild && m.WheelRecordsChecked
	}
	m, ok := cached()
	if !ok {
		if err := c.adopt(ctx, key); err != nil {
			fmt.Fprintf(logs, "environment %s: prepared image not used: %v\n", short(key), err)
		}
		m, ok = cached()
	}
	if ok {
		c.hold(key)
		c.offerImage(req.Recipe, m)
		return m, true, nil
	}
	if req.CacheOnly {
		return marker{}, false, cacheMiss(key)
	}
	if req.ViewRoot != "" && !req.ForceImageCopy && req.ImageCopyRoot == "" {
		if err := c.probeView(ctx, req); err != nil {
			return marker{}, false, err
		}
	}
	if err := c.startPublicImage(ctx, req, key); err != nil {
		return marker{}, false, err
	}
	// The recipe names its image before any install, so a machine of the
	// same kind may already have built and published it.
	if m, ok := c.fetchImage(ctx, req, logs); ok {
		c.hold(key)
		return m, false, nil
	}
	m, err = c.buildIsolated(ctx, req, logs)
	if err != nil {
		var pending *BuildCleanupPending
		if errors.As(err, &pending) {
			release := unlock
			pending.cleanup = func(ctx context.Context) error {
				if err := removeBuildStage(ctx, filepath.Join(c.root, publicBuilds, key)); err != nil {
					return err
				}
				release()
				return nil
			}
			unlock = nil // the late exit owns the recipe through detach
		}
		return marker{}, false, err
	}
	c.hold(key)
	c.offerImage(req.Recipe, m)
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
		if err := c.removeEnvironment(key); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func readWheelPlan(stage string, authored bool) (wheelPlan, error) {
	data, err := confine.ReadFile(stage, wheelPlanFile, contract.RequestBodyLimit)
	if err != nil {
		return wheelPlan{}, err
	}
	return parseWheelPlan(data, authored)
}

// All verified images become visible through the same protected rename.
func (c *Cache) publishImageTree(ctx context.Context, image string, m marker, logs io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dst := c.envDir(m.Key)
	if err := setImageHome(image, dst); err != nil {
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
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		return err
	}
	return c.publishEnvironment(ctx, image, func() error { return os.Rename(image, dst) })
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

// RecoverBuilds runs before the worker can accept launches or start prewarm.
func (c *Cache) RecoverBuilds(ctx context.Context) error {
	if c.public == nil {
		return nil
	}
	err := errors.Join(c.public.recoverWheelBuilds(ctx), c.public.clearShares())
	if c.project != nil {
		err = errors.Join(err, c.project.recoverWheelBuilds(ctx), c.project.clearShares())
		c.claimPrepared(ctx)
	}
	return err
}

func (c *Cache) recoverWheelBuilds(ctx context.Context) error {
	root := filepath.Join(c.root, publicBuilds)
	entries, err := os.ReadDir(root)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.Name() == buildVolumeProbeKey {
			continue // recovered by the background isolated build probe
		}
		path := filepath.Join(root, entry.Name())
		if entry.IsDir() && wheelDigest.MatchString(entry.Name()) {
			err = errors.Join(err, c.cleanPublicBuild(ctx, path))
		} else if entry.IsDir() && strings.HasPrefix(entry.Name(), ".view-probe-") {
			err = errors.Join(err, os.RemoveAll(path))
		}
	}
	return err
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
		if err := cache.recoverWheelBuilds(ctx); err != nil {
			return err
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
