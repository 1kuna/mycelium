package env

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// The queue computes one recipe key before expanding OS targets. Version
// only this worker's publication, leaving the key readable across releases.
func (m marker) needsGoCache(goos string) bool {
	return goos == "darwin" && m.Backend == "pixi" &&
		m.Variables["PIXI_PROJECT_NAME"] == "tools" && m.Variables["GOROOT"] != "" && m.GoCacheVersion < 1
}

func canSeedGo(req contract.EnvRequest) bool {
	return req.Spare() && !req.AttemptOnly && req.PrivateRoot == "" &&
		req.ViewRoot == "" && req.Extension == nil && len(req.Recipe.Build) == 0
}

// An old worker may still have a job using this installation. Keep the
// toolchain in place and publish the new marker after those readers leave.
func (c *Cache) upgradeGoCache(ctx context.Context, dir string, req contract.EnvRequest, m *marker, logs io.Writer) error {
	if err := c.waitToReplace(ctx, m.Key); err != nil {
		return err
	}
	if err := c.settle(ctx, dir, false, logs); err != nil {
		return err
	}
	start := time.Now()
	c.prepareGoCache(ctx, dir, req, m)
	if err := ctx.Err(); err != nil {
		return err
	}
	if canSeedGo(req) {
		m.PrepareID = ""
		m.measure(req, start)
		m.Bytes = treeBytes(dir)
		c.recordBytes(m.Key, m.Bytes)
	}
	data, err := json.Marshal(m)
	if err != nil || writeFile(filepath.Join(dir, markerFile), data) != nil {
		log.Printf("worker: environment %s could not record Go cache preparation", short(m.Key))
	}
	return nil
}

// Prepare only the standard library, before publishing the environment.
// A failed optimization leaves a perfectly usable Go installation.
func (c *Cache) prepareGoCache(ctx context.Context, dir string, req contract.EnvRequest, m *marker) {
	m.GoCacheVersion = 1
	// A skipped build must also be ready, or the queue requests it forever.
	if canSeedGo(req) && !c.buildGoCache(ctx, dir, req, m) && ctx.Err() == nil {
		log.Printf("worker: environment %s has no Go standard library cache, jobs will compile it locally", short(m.Key))
	}
}

func (c *Cache) buildGoCache(ctx context.Context, dir string, req contract.EnvRequest, m *marker) bool {
	// The seed and temporary compiler outputs occupy disk together.
	hold, err := c.reserveBuild(c.buildWrite(ctx, m.Key, false), 512<<20)
	if err != nil {
		return false
	}
	if hold != nil {
		defer hold.Release()
	}
	prefix := filepath.Join(dir, ".pixi", "envs", "default")
	goTool := filepath.Join(prefix, "bin", "go")
	dest := filepath.Join(dir, localfs.GoCacheSeed)
	if !exists(goTool) || exists(dest) || exists(dest+".sum") {
		return false
	}
	// Keep the compiler in the supervised installer lifecycle, with no
	// network, project directory, module lookup or inherited Go settings.
	work, err := os.MkdirTemp(dir, ".stdlib-")
	if err != nil {
		return false
	}
	defer os.RemoveAll(work)
	cache := filepath.Join(work, "cache")
	empty := filepath.Join(work, "empty")
	if os.Mkdir(empty, 0700) != nil {
		return false
	}
	vars := map[string]string{
		"PATH": filepath.Join(prefix, "bin") + ":/usr/bin:/bin", "HOME": work,
		"GOENV": "off", "GOWORK": "off", "GOPROXY": "off", "GO111MODULE": "off",
		"GOTOOLCHAIN": "local", "GOMAXPROCS": "1", "GOCACHE": cache,
	}
	// The supplied Go uses the matching C compiler for runtime/cgo.
	activation := m.env(dir)
	for _, name := range []string{"GOROOT", "CC", "SDKROOT"} {
		if value := activation[name]; value != "" {
			vars[name] = value
		}
	}
	spec := contract.ProcessSpec{
		Ref:  contract.AttemptRef{Job: "env-" + rand.Text()[:12]},
		Dirs: contract.AttemptDirs{Root: dir, Work: work, Tmp: work, Scratch: work}, Workdir: empty,
		Command:   []string{goTool, "build", "-trimpath", "std"},
		Env:       vars,
		Isolation: "sandboxed", ReadRoots: []string{prefix}, ExecRoots: []string{prefix},
		Share: req.Share, Background: req.BackgroundRAM > 0, MemoryLimit: req.BackgroundRAM,
		Logs: io.Discard, DiscardOutput: true,
	}
	if req.PrepareStep != nil {
		defer req.PrepareStep(&spec)()
	}
	if req.BuildRunning != nil {
		req.BuildRunning(true)
		defer req.BuildRunning(false)
	}
	reading, err := c.runStep(ctx, spec, filepath.Join(dir, stepFile))
	m.PeakBytes = max(m.PeakBytes, reading.HighWater["ram"])
	m.CPUSeconds += reading.CPUSeconds
	if err != nil {
		return false
	}
	sum := localfs.GoCacheSum(cache)
	if sum == "" || os.Rename(cache, dest) != nil {
		return false
	}
	if err := writeFile(dest+".sum", []byte(sum)); err != nil {
		os.RemoveAll(dest)
		return false
	}
	return true
}
