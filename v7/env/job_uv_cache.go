package env

import (
	"context"
	"io"
	"os"
	"path"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
)

const jobUVSeedPrefix = "uv-seed-v1-"

// JobUVCache gives the job a writable copy-on-write view of a worker-built
// cache. The shared tree is published read-only, like a public wheel image.
func (c *Cache) JobUVCache(ctx context.Context, req contract.EnvRequest, scratch string) string {
	r := req.Recipe
	if c.public == nil || path.Base(r.LockFile) != "uv.lock" || !publicPythonRecipe(r) ||
		len(r.Build) != 0 || len(r.Assets) != 0 || r.Binary != "" || r.Retarget {
		return ""
	}
	protected, ok := c.run.(interface{ ProtectsPublicImages() bool })
	if !ok || !protected.ProtectsPublicImages() {
		return ""
	}
	if err := os.MkdirAll(scratch, 0700); err != nil {
		return ""
	}
	dest, err := os.MkdirTemp(scratch, "uv-cache-")
	if err != nil {
		return ""
	}
	view := filepath.Join(dest, "uv")
	if c.public.cloneJobUVCache(ctx, req, view) {
		return view
	}
	// A failed recursive reflink can leave a partial tree. Only let the
	// command use this path if it can start with an empty cache.
	if err := os.RemoveAll(view); err != nil {
		return ""
	}
	return view
}

func (c *Cache) cloneJobUVCache(ctx context.Context, req contract.EnvRequest, dest string) bool {
	digest := hash(jobUVSeedPrefix + RecipeKey(req.Recipe))
	key := jobUVSeedPrefix + digest
	// Waiting for a seed and warming a cold cache are optional. The ordinary
	// command can still start and use its own cache if either takes too long.
	wait, cancel := context.WithTimeout(ctx, 30*time.Second)
	unlock, err := c.lockKeyContext(wait, key)
	cancel()
	if err != nil {
		return false
	}
	defer unlock()
	source := c.envDir(key)
	if m, _ := readMarker(source); m.Key != key {
		if req.AttemptOnly || req.CacheOnly || !c.canCloneJobUVCache(ctx, dest) {
			return false
		}
		build, cancel := context.WithTimeout(ctx, 2*time.Minute)
		err := c.buildJobUVCache(build, req, key, digest)
		cancel()
		if err != nil {
			return false
		}
	}
	if c.cloneTree(ctx, filepath.Join(source, "uv"), dest) == "" {
		return false
	}
	c.touch(key)
	return true
}

// Clone a data extent before warming a cache. An empty-directory clone can
// succeed on a filesystem without reflink support.
func (c *Cache) canCloneJobUVCache(ctx context.Context, dest string) bool {
	if err := os.MkdirAll(c.root, 0700); err != nil {
		return false
	}
	probe, err := os.CreateTemp(c.root, ".uv-clone-")
	if err != nil {
		return false
	}
	defer os.Remove(probe.Name())
	defer os.RemoveAll(dest)
	_, writeErr := probe.WriteString("uv")
	closeErr := probe.Close()
	return writeErr == nil && closeErr == nil && c.cloneTree(ctx, probe.Name(), dest) != ""
}

func (c *Cache) buildJobUVCache(ctx context.Context, req contract.EnvRequest, key, digest string) error {
	stage := c.buildStage(digest)
	if err := c.cleanPublicBuild(ctx, stage); err != nil {
		return err
	}
	if err := os.MkdirAll(stage, 0700); err != nil {
		return err
	}
	defer os.RemoveAll(stage)
	hold, err := c.reserveBuild(c.buildWrite(ctx, key, false), req.Recipe.BuildDisk(nil))
	if err != nil {
		return err
	}
	if hold != nil {
		defer hold.Release()
	}
	for _, name := range []string{"uv.lock", "pyproject.toml"} {
		if err := os.WriteFile(filepath.Join(stage, name), req.Recipe.Files[name], 0600); err != nil {
			return err
		}
	}
	image := filepath.Join(stage, "image")
	env := buildEnv(filepath.Dir(c.root), stage)
	env["UV_CACHE_DIR"] = filepath.Join(image, "uv")
	env["UV_PYTHON_DOWNLOADS"] = "never"
	env["UV_LINK_MODE"] = "hardlink" // both the cache and temporary venv are in the stage
	uv, err := c.tool(ctx, "uv", env["PATH"])
	if err != nil {
		return err
	}
	argv := []string{uv, "sync", "--frozen", "--no-config", "--no-build", "--no-install-workspace", "--python", req.Recipe.Python}
	var output installerOutput
	if _, err := c.exec(ctx, argv, stage, env, nil, nil, true, req, 0, &output, filepath.Join(stage, stepFile), nil, "", contract.OverlayMain); err != nil {
		return err
	}
	if err := normalizeImageLinks(ctx, image); err != nil {
		return err
	}
	// The lock, manifest, installer home and virtualenv go away with stage.
	return c.publishImageTree(ctx, image, marker{Key: key, Bytes: treeBytes(image)}, io.Discard)
}
