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
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/procenv"
)

// Cache is one machine's environment cache under root:
//
//	envs/KEY/            a built environment and its .myce-env.json marker
//	envs/KEY/.myce-checks/ID.json   a passed qualification check
//	envs/.build-KEY/     a build under way, or stopped part way: the next build of KEY carries on in it
//	ext/DIGEST/          an extension's files, for checks and builds
//	downloads/           the package managers' download caches
type Cache struct {
	root  string
	run   contract.Runner
	sweep contract.Sweeper

	mu       sync.Mutex
	inUse    map[string]int
	held     map[string][]string // a Prepare's key -> the sidecar environments it also holds
	keyLock  map[string]*sync.Mutex
	building map[string]bool // keys whose build folder a Prepare is using
	toolMu   sync.Mutex      // one pinned tool download at a time
}

// buildPrefix names a build folder: envs/.build-KEY.
const buildPrefix = ".build-"

// stepFile, in a build folder, holds the custody of the build step under
// way, so a later worker process can find a step that outlived its own.
const stepFile = ".myce-build-step.json"

// marker is written last into a built environment: the build is complete.
type marker struct {
	Key        string            `json:"key"`
	Backend    string            `json:"backend"`
	Activation map[string]string `json:"activation"` // values relative to the environment dir
	Bytes      uint64            `json:"bytes"`
	Build      time.Duration     `json:"build"`
	PeakBytes  uint64            `json:"peak_bytes"`
	CPUSeconds float64           `json:"cpu_seconds"`
}

// check records one passed qualification and what it ran against.
type check struct {
	Extension string            `json:"extension"`      // digest
	Variant   string            `json:"variant"`        // contract.VariantKey
	Devices   map[string]string `json:"devices"`        // device ID -> fingerprint at check time
	Host      string            `json:"host,omitempty"` // host fingerprint at check time
	At        time.Time         `json:"at"`
	Failed    string            `json:"failed,omitempty"` // a failed check's finding (failedDir)
}

var _ contract.Environments = (*Cache)(nil)

// New opens the cache at root and registers it with the machine's sweep.
func New(root string, sweep contract.Sweeper, run contract.Runner) contract.Environments {
	c := &Cache{root: root, run: run, sweep: sweep, inUse: map[string]int{}, held: map[string][]string{}, keyLock: map[string]*sync.Mutex{}, building: map[string]bool{}}
	if sweep != nil {
		sweep.Register(c)
	}
	return c
}

func (c *Cache) envDir(key string) string { return filepath.Join(c.root, "envs", key) }

func (c *Cache) lockKey(key string) func() {
	c.mu.Lock()
	l := c.keyLock[key]
	if l == nil {
		l = &sync.Mutex{}
		c.keyLock[key] = l
	}
	c.mu.Unlock()
	l.Lock()
	return l.Unlock
}

func (c *Cache) tryLockKey(key string) (func(), bool) {
	c.mu.Lock()
	l := c.keyLock[key]
	if l == nil {
		l = &sync.Mutex{}
		c.keyLock[key] = l
	}
	c.mu.Unlock()
	return l.Unlock, l.TryLock()
}

func readMarker(dir string) (marker, error) {
	var m marker
	b, err := os.ReadFile(filepath.Join(dir, ".myce-env.json"))
	if err == nil {
		err = json.Unmarshal(b, &m)
	}
	return m, err
}

// Prepare makes the recipe's environment present (building it from the
// exact lock when missing) and, when asked, qualifies the extension variant
// for req.Target on req.Devices. The environment is held until Release.
func (c *Cache) Prepare(ctx context.Context, r contract.EnvRequest) (contract.Activation, error) {
	if r.PrivateRoot != "" {
		private := New(r.PrivateRoot, nil, c.run)
		r.PrivateRoot = ""
		return private.Prepare(ctx, r)
	}
	logs := r.Logs
	if logs == nil {
		logs = io.Discard
	}
	recipe := r.Recipe
	if r.Extension != nil {
		recipe = withExtensionFiles(recipe, r.Extension)
	}
	if recipe.Key == "" {
		recipe.Key = RecipeKey(recipe)
	}
	act, err := c.present(ctx, recipe, r.Extension, r.OOMScoreAdj, logs)
	if err != nil {
		return contract.Activation{}, err
	}
	c.mu.Lock()
	c.inUse[recipe.Key]++
	c.mu.Unlock()
	if r.Extension != nil {
		// r6.77's order: the variant's setup once per cache, then its check
		// run as the variant's execution (main env and sidecars, the check
		// command in place of the main one), then the job's command.
		err = c.setup(ctx, r, act, logs)
		if err == nil {
			err = c.command(ctx, r, &act, logs)
		}
		if err == nil && r.Check {
			err = c.qualify(ctx, r, act, logs)
		}
		if err != nil {
			c.Release(recipe.Key)
			return contract.Activation{}, err
		}
	}
	return act, nil
}

// command resolves an extension variant's main command and sidecars for
// one launch: placeholders filled from the environments they name (each
// built and held with the main one), the job's arguments appended (MY-12:
// only the exact target's variant, never a fallback).
func (c *Cache) command(ctx context.Context, r contract.EnvRequest, act *contract.Activation, logs io.Writer) error {
	x := r.Extension
	v, ok := variantFor(x, r.Target)
	if !ok {
		return fmt.Errorf("extension %s@%s has no variant for %s/%s/%s", x.Name, x.Version, r.Target.OS, r.Target.Arch, r.Target.Platform)
	}
	extDir, err := c.extensionDir(x)
	if err != nil {
		return err
	}
	main := v.Execution.Main
	if len(main.Command) == 0 {
		main.Command = x.Run // a single-recipe extension
	}
	cache := extensionCache(x, *act)
	envs := map[string]contract.Activation{main.Environment: *act}
	for _, sc := range v.Execution.Sidecars {
		if _, done := envs[sc.Environment]; done || sc.Environment == "" {
			continue
		}
		recipe, ok := v.Environments[sc.Environment]
		if !ok {
			return fmt.Errorf("sidecar %s names environment %s, which its variant does not define", sc.Name, sc.Environment)
		}
		recipe = withExtensionFiles(recipe, x)
		recipe.Platform = r.Target.Platform
		if recipe.Key == "" {
			recipe.Key = RecipeKey(recipe)
		}
		sa, err := c.present(ctx, recipe, x, r.OOMScoreAdj, logs)
		if err != nil {
			return err
		}
		c.mu.Lock()
		c.inUse[recipe.Key]++
		c.held[act.Key] = append(c.held[act.Key], recipe.Key)
		c.mu.Unlock()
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

// setup runs the variant's setup command once per extension cache, before
// its check or command, as r6.77 prepared an extension: with network, the
// build environment, the main environment's activation and the extension's
// folder and cache. A completed setup is recorded in the cache; a failed one
// leaves no record and runs again on the next launch.
func (c *Cache) setup(ctx context.Context, r contract.EnvRequest, act contract.Activation, logs io.Writer) error {
	x := r.Extension
	v, ok := variantFor(x, r.Target)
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
	cache := extensionCache(x, act)
	argv = expand(argv, extDir, cache, map[string]contract.Activation{v.Execution.Main.Environment: act})
	sum := sha256.Sum256([]byte(x.Digest + "\x00" + strings.Join(argv, "\x00")))
	done := filepath.Join(cache, ".myce-setup-"+hex.EncodeToString(sum[:8])+".json")
	unlock := c.lockKey(act.Key)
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
	fmt.Fprintf(logs, "extension setup %s@%s: %s\n", x.Name, x.Version, strings.Join(argv, " "))
	if _, err := c.exec(ctx, argv, cache, env, nil, nil, true, r.OOMScoreAdj, logs, ""); err != nil {
		return fmt.Errorf("extension setup %s: %w", strings.Join(argv, " "), err)
	}
	rec, _ := json.Marshal(map[string]any{"argv": argv, "at": time.Now().UTC()})
	return writeFile(done, rec)
}

// Release ends one Prepare's hold on its environments.
func (c *Cache) Release(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range append(c.held[key], key) {
		if c.inUse[k]--; c.inUse[k] <= 0 {
			delete(c.inUse, k)
		}
	}
	delete(c.held, key)
}

func activation(dir string, m marker) contract.Activation {
	a := contract.Activation{Key: m.Key, Dir: dir, Env: map[string]string{}, Build: m.Build}
	for k, v := range m.Activation {
		a.Env[k] = filepath.Join(dir, v)
	}
	if bin := a.Env["PATH"]; bin != "" {
		a.Env["PATH"] = bin + string(os.PathListSeparator) + os.Getenv("PATH")
	}
	return a
}

// present returns the built environment, building it first when absent.
func (c *Cache) present(ctx context.Context, r contract.EnvironmentRecipe, x *contract.Extension, oomScore int, logs io.Writer) (contract.Activation, error) {
	unlock := c.lockKey(r.Key)
	defer unlock()
	dir := c.envDir(r.Key)
	if m, err := readMarker(dir); err == nil && m.Key == r.Key {
		now := time.Now()
		_ = os.Chtimes(filepath.Join(dir, ".myce-env.json"), now, now) // LastUsed for the sweep
		return activation(dir, m), nil
	}
	// The build folder is in use from here: the sweep must not take it.
	c.mu.Lock()
	c.building[r.Key] = true
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.building, r.Key)
		c.mu.Unlock()
	}()
	if c.sweep != nil {
		if err := c.sweep.Need(ctx, c.root, c.measuredBytes(r.Key)); err != nil {
			return contract.Activation{}, err
		}
	}
	m, err := c.build(ctx, r, x, oomScore, logs)
	if err != nil {
		return contract.Activation{}, err
	}
	return activation(dir, m), nil
}

// measuredBytes is the size this key last built to, kept after eviction so
// the sweep frees enough before a rebuild.
func (c *Cache) measuredBytes(key string) uint64 {
	var sizes map[string]uint64
	if b, err := os.ReadFile(filepath.Join(c.root, "sizes.json")); err == nil {
		_ = json.Unmarshal(b, &sizes)
	}
	return sizes[key]
}

func (c *Cache) recordBytes(key string, n uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	sizes := map[string]uint64{}
	p := filepath.Join(c.root, "sizes.json")
	if b, err := os.ReadFile(p); err == nil {
		_ = json.Unmarshal(b, &sizes)
	}
	sizes[key] = n
	if b, err := json.Marshal(sizes); err == nil {
		_ = writeFile(p, b)
	}
}

func writeFile(p string, b []byte) error {
	tmp := p + ".tmp-" + rand.Text()
	if err := os.WriteFile(tmp, b, 0600); err != nil {
		return err
	}
	return os.Rename(tmp, p)
}

// build installs the recipe into envs/.build-KEY and publishes it with
// one rename after its marker is written. A build stopped part way (a
// worker restart, a cancelled attempt) leaves that folder to the next
// build of the key, which carries on where the package manager allows:
// uv sync, uv pip sync and pixi install keep what is already installed,
// npm ci reinstalls from its download cache, and every download stays in
// downloads/. A recipe's own build commands may not rerun over their own
// partial output, so their folder starts empty. A step that fails removes
// the folder, so the next build starts clean.
func (c *Cache) build(ctx context.Context, r contract.EnvironmentRecipe, x *contract.Extension, oomScore int, logs io.Writer) (marker, error) {
	envs := filepath.Join(c.root, "envs")
	if err := os.MkdirAll(envs, 0700); err != nil {
		return marker{}, err
	}
	partial := filepath.Join(envs, buildPrefix+r.Key)
	resumable := len(r.Build) == 0
	if err := c.settle(ctx, partial, !resumable, logs); err != nil {
		return marker{}, err
	}
	if !resumable {
		if err := os.RemoveAll(partial); err != nil {
			return marker{}, err
		}
	}
	if err := os.MkdirAll(partial, 0700); err != nil {
		return marker{}, err
	}
	steps, act, err := plan(r, partial, c.root)
	if err != nil {
		return marker{}, err
	}
	for name, b := range r.Files {
		p := filepath.Join(partial, filepath.FromSlash(name))
		if err = os.MkdirAll(filepath.Dir(p), 0700); err == nil {
			err = os.WriteFile(p, b, 0700)
		}
		if err != nil {
			return marker{}, err
		}
	}
	if r.Binary != "" {
		if err = installBinary(r, partial); err != nil {
			return marker{}, err
		}
	}
	start := time.Now()
	m := marker{Key: r.Key, Backend: r.Backend, Activation: act}
	env := buildEnv(c.root, partial)
	for _, argv := range steps {
		fmt.Fprintf(logs, "environment %s: %s\n", short(r.Key), strings.Join(argv, " "))
		if !strings.Contains(argv[0], "/") {
			if argv[0], err = c.tool(ctx, argv[0]); err != nil {
				return marker{}, fmt.Errorf("environment build: %w", err)
			}
		}
		reading, err := c.exec(ctx, argv, partial, env, nil, nil, true, oomScore, logs, filepath.Join(partial, stepFile))
		if err != nil {
			if ctx.Err() == nil { // failed, not stopped: start the next build clean
				os.RemoveAll(partial)
			}
			return marker{}, fmt.Errorf("environment build %s: %w", strings.Join(argv, " "), err)
		}
		m.PeakBytes = max(m.PeakBytes, reading.HighWater["ram"])
		m.CPUSeconds += reading.CPUSeconds
	}
	m.Build = time.Since(start)
	m.Bytes = treeBytes(partial)
	b, _ := json.Marshal(m)
	if err = os.WriteFile(filepath.Join(partial, ".myce-env.json"), b, 0600); err != nil {
		return marker{}, err
	}
	if err = os.Rename(partial, c.envDir(r.Key)); err != nil {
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
	path := filepath.Join(dir, stepFile)
	b, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var cust contract.Custody
	if json.Unmarshal(b, &cust) == nil {
		// None of the step's own output reached logs yet; the runtime starts
		// it where that step began in the folder's log, after the earlier steps.
		if p, err := c.run.Adopt(ctx, cust, logs, 0); err == nil && p != nil {
			fmt.Fprintf(logs, "environment %s: waiting for the build step a previous worker started\n", short(strings.TrimPrefix(filepath.Base(dir), buildPrefix)))
			if kill {
				_ = p.Kill()
			}
			select {
			case <-p.Done():
			case <-ctx.Done():
				_ = p.Kill()
				<-p.Done()
				return ctx.Err()
			}
		}
	}
	return os.Remove(path)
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
func (c *Cache) exec(ctx context.Context, argv []string, dir string, env map[string]string, devices []contract.Device, sidecars []contract.Sidecar, network bool, oomScore int, logs io.Writer, custody string) (contract.AttemptReading, error) {
	tmp := filepath.Join(dir, ".tmp")
	if err := os.MkdirAll(tmp, 0700); err != nil {
		return contract.AttemptReading{}, err
	}
	defer os.RemoveAll(tmp)
	spec := contract.ProcessSpec{Ref: contract.AttemptRef{Job: "env-" + rand.Text()[:12]},
		Dirs: contract.AttemptDirs{Root: dir, Work: dir, Tmp: tmp, Scratch: tmp}, Command: argv, Workdir: dir,
		Env: env, Devices: devices, Sidecars: sidecars, Network: network, OOMScoreAdj: oomScore, Logs: logs}
	if custody != "" {
		spec.Record = func(c contract.Custody) error {
			b, err := json.Marshal(c)
			if err == nil {
				err = writeFile(custody, b)
			}
			return err
		}
	}
	p, err := c.run.Start(ctx, spec)
	if err != nil {
		return contract.AttemptReading{}, err
	}
	if custody != "" {
		defer os.Remove(custody) // the tree is gone on every return below
	}
	var exit contract.Exit
	select {
	case exit = <-p.Done():
	case <-ctx.Done():
		_ = p.Kill()
		<-p.Done()
		return contract.AttemptReading{}, ctx.Err()
	}
	reading, _ := p.Reading()
	if exit.Code != 0 || exit.Signaled {
		return reading, fmt.Errorf("exit %d", exit.Code)
	}
	return reading, nil
}

// qualify runs the variant's check against its bundled baseline on exactly
// req.Devices, unless a passed check already matches their fingerprints.
func (c *Cache) qualify(ctx context.Context, r contract.EnvRequest, act contract.Activation, logs io.Writer) error {
	x := r.Extension
	v, ok := variantFor(x, r.Target)
	if !ok {
		return fmt.Errorf("extension %s@%s has no variant for %s/%s/%s", x.Name, x.Version, r.Target.OS, r.Target.Arch, r.Target.Platform)
	}
	if len(v.Check) == 0 {
		return nil // nothing to check: present is qualified
	}
	key := contract.VariantKey(contract.Variant{Target: v.Target, Cards: len(r.Devices)})
	devices := map[string]string{}
	for _, d := range r.Devices {
		devices[d.ID] = d.Fingerprint
	}
	id := checkID(x.Digest, key, devices, r.HostFingerprint)
	recorded := filepath.Join(act.Dir, ".myce-checks", id+".json")
	failed := filepath.Join(c.root, failedDir, id+".json")
	if r.Recheck {
		// An explicit check revokes the recorded pass or failure before it runs.
		for _, f := range []string{recorded, failed} {
			if err := os.Remove(f); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	} else if _, err := os.Stat(recorded); err == nil {
		return nil
	} else if b, err := os.ReadFile(failed); err == nil {
		// Decided once: the route stays unqualified until a fingerprint, the
		// digest or an explicit check changes (#2913).
		var ch check
		_ = json.Unmarshal(b, &ch)
		return fmt.Errorf("qualification check failed on this machine: %s", cmp.Or(ch.Failed, "see the earlier check's log"))
	}
	fail := func(err error) error {
		if ctx.Err() == nil {
			rec, _ := json.Marshal(check{Extension: x.Digest, Variant: key, Devices: devices, Host: r.HostFingerprint, At: time.Now().UTC(), Failed: err.Error()})
			if os.MkdirAll(filepath.Dir(failed), 0700) == nil {
				_ = writeFile(failed, rec)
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
	work, err := os.MkdirTemp(c.root, ".check-")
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
	argv := expand(v.Check, extDir, extensionCache(x, act), map[string]contract.Activation{v.Execution.Main.Environment: act})
	fmt.Fprintf(logs, "qualifying %s: %s\n", x.Name, strings.Join(argv, " "))
	if r.CheckTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, r.CheckTimeout)
		defer cancel()
	}
	if _, err = c.exec(ctx, argv, work, env, r.Devices, act.Sidecars, false, r.OOMScoreAdj, logs, ""); err != nil {
		return fail(fmt.Errorf("qualification check failed: %w", err))
	}
	actual, err := os.ReadFile(env[contract.EnvCheckOutput])
	if err != nil {
		return fail(fmt.Errorf("qualification check wrote no output: %w", err))
	}
	if err = compareOutput(actual, x.Files[b.Output], b); err != nil {
		return fail(fmt.Errorf("qualification check: %w", err))
	}
	rec, _ := json.Marshal(check{Extension: x.Digest, Variant: key, Devices: devices, Host: r.HostFingerprint, At: time.Now().UTC()})
	if err = os.MkdirAll(filepath.Dir(recorded), 0700); err != nil {
		return err
	}
	return writeFile(recorded, rec)
}

// failedDir holds failed checks, outside any environment so an evicted
// environment doesn't reopen a route whose check failed.
const failedDir = "checks-failed"

func checkID(digest, variant string, devices map[string]string, host string) string {
	return hash(struct {
		Extension, Variant, Host string
		Devices                  map[string]string
	}{digest, variant, host, devices})[:32]
}

// changedDevices names the devices whose fingerprint differs from an earlier
// passed check of the same extension variant: status says what changed.
func (c *Cache) changedDevices(dir, digest, variant string, now map[string]string) []string {
	files, _ := filepath.Glob(filepath.Join(dir, ".myce-checks", "*.json"))
	var changed []string
	for _, f := range files {
		var old check
		if b, err := os.ReadFile(f); err != nil || json.Unmarshal(b, &old) != nil || old.Extension != digest || old.Variant != variant {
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
	var a, w []float64
	if json.Unmarshal(actual, &a) != nil || json.Unmarshal(expected, &w) != nil || len(w) == 0 || len(a) != len(w) {
		return errors.New("numeric outputs must be matching nonempty JSON arrays")
	}
	for i, v := range a {
		if math.IsNaN(v) || math.IsInf(v, 0) || math.IsNaN(w[i]) || math.IsInf(w[i], 0) || math.Abs(v-w[i]) > b.Absolute+b.Relative*math.Abs(w[i]) {
			return errors.New("output exceeds declared native variation")
		}
	}
	return nil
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
	var out []string
	failures, _ := filepath.Glob(filepath.Join(c.root, failedDir, "*.json"))
	for _, f := range failures {
		var ch check
		if b, err := os.ReadFile(f); err == nil && json.Unmarshal(b, &ch) == nil && fingerprintsMatch(ch, inv) {
			out = append(out, "check_failed:"+ch.Extension+"/"+ch.Variant)
		}
	}
	dirs, _ := os.ReadDir(filepath.Join(c.root, "envs"))
	for _, d := range dirs {
		dir := c.envDir(d.Name())
		if m, err := readMarker(dir); err != nil || m.Key != d.Name() {
			continue
		}
		out = append(out, d.Name())
		files, _ := filepath.Glob(filepath.Join(dir, ".myce-checks", "*.json"))
		for _, f := range files {
			var ch check
			if b, err := os.ReadFile(f); err != nil || json.Unmarshal(b, &ch) != nil || !fingerprintsMatch(ch, inv) {
				continue
			}
			out = append(out, "qualified:"+ch.Extension+"/"+ch.Variant)
		}
	}
	sort.Strings(out)
	return slices.Compact(out)
}

func fingerprintsMatch(ch check, inv contract.Inventory) bool {
	if ch.Host != "" && ch.Host != inv.Fingerprint {
		return false
	}
	for id, fp := range ch.Devices {
		if !slices.ContainsFunc(inv.Devices, func(d contract.Device) bool { return d.ID == id && d.Fingerprint == fp }) {
			return false
		}
	}
	return true
}

// Entries lists built environments and build folders for the machine's
// one sweep. A build folder no Prepare is using is rebuildable progress.
func (c *Cache) Entries() []contract.CacheEntry {
	var out []contract.CacheEntry
	dirs, _ := os.ReadDir(filepath.Join(c.root, "envs"))
	for _, d := range dirs {
		dir := c.envDir(d.Name())
		if strings.HasPrefix(d.Name(), buildPrefix) {
			if info, err := d.Info(); err == nil && d.IsDir() {
				out = append(out, contract.CacheEntry{Key: d.Name(), Volume: c.root, Bytes: treeBytes(dir), LastUsed: info.ModTime()})
			}
			continue
		}
		m, err := readMarker(dir)
		if err != nil || m.Key != d.Name() {
			continue
		}
		info, err := os.Stat(filepath.Join(dir, ".myce-env.json"))
		if err != nil {
			continue
		}
		out = append(out, contract.CacheEntry{Key: m.Key, Volume: c.root, Bytes: m.Bytes, LastUsed: info.ModTime()})
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, e := range out {
		if key, ok := strings.CutPrefix(e.Key, buildPrefix); ok {
			out[i].InUse = c.building[key]
		} else {
			out[i].InUse = c.inUse[e.Key] > 0
		}
	}
	return out
}

// Remove evicts one environment that nothing holds. Its checks go with it,
// so the next use rebuilds and requalifies.
func (c *Cache) Remove(_ context.Context, key string) error {
	if build, ok := strings.CutPrefix(key, buildPrefix); ok {
		// A build holds its key's lock while it asks the sweep for room:
		// never wait on it from inside the sweep.
		unlock, ok := c.tryLockKey(build)
		if !ok {
			return fmt.Errorf("environment build %s is in use", short(build))
		}
		defer unlock()
		trash := filepath.Join(c.root, "envs", ".evict-"+rand.Text())
		if err := os.Rename(c.envDir(key), trash); err != nil {
			return err
		}
		return os.RemoveAll(trash)
	}
	unlock := c.lockKey(key)
	defer unlock()
	c.mu.Lock()
	held := c.inUse[key] > 0
	c.mu.Unlock()
	if held {
		return fmt.Errorf("environment %s is in use", short(key))
	}
	dir := c.envDir(key)
	trash := filepath.Join(c.root, "envs", ".evict-"+rand.Text())
	if err := os.Rename(dir, trash); err != nil {
		return err
	}
	return os.RemoveAll(trash)
}
