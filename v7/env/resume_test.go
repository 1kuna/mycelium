package env

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
)

// stepRunner stands in for the package managers: each build step marks
// its folder with the command's last word, and the test decides when a
// step ends and how.
type stepRunner struct {
	mu      sync.Mutex
	starts  []string // "COMMAND seen=FILES-ALREADY-THERE"
	blind   []string // steps that ran with no custody of theirs on disk
	adopted []contract.Custody
	block   chan struct{} // set: steps run until it closes
	fail    bool
	orphan  *scriptedProc // what Adopt finds still running
	install func(contract.ProcessSpec) error
	exit    contract.Exit
}

type scriptedProc struct {
	done  chan contract.Exit
	once  sync.Once
	stuck bool // a kill doesn't end it yet: the test does
}

func (p *scriptedProc) end(exit contract.Exit) {
	p.once.Do(func() { p.done <- exit; close(p.done) })
}
func (p *scriptedProc) Ref() contract.AttemptRef  { return contract.AttemptRef{} }
func (p *scriptedProc) Custody() contract.Custody { return contract.Custody{Leader: 42, Birth: "b"} }
func (p *scriptedProc) Done() <-chan contract.Exit {
	return p.done
}
func (p *scriptedProc) Terminate() error { return nil }
func (p *scriptedProc) Kill() error {
	if !p.stuck {
		p.end(contract.Exit{Code: 137, Signaled: true})
	}
	return nil
}
func (p *scriptedProc) Background(bool, float64) error { return nil }
func (p *scriptedProc) Started() (time.Time, bool)     { return time.Time{}, false }
func (p *scriptedProc) Reading() (contract.AttemptReading, error) {
	return contract.AttemptReading{}, nil
}

func (r *stepRunner) Start(_ context.Context, s contract.ProcessSpec) (contract.Process, error) {
	// As the runtime does: the command runs only once Record returned nil.
	if s.Record != nil {
		if err := s.Record(contract.Custody{Ref: s.Ref, Leader: 42, Birth: "b", Dirs: s.Dirs}); err != nil {
			return nil, err
		}
	}
	var on contract.Custody
	if b, err := os.ReadFile(filepath.Join(s.Workdir, stepFile)); err != nil || json.Unmarshal(b, &on) != nil || on.Ref != s.Ref {
		r.mu.Lock()
		r.blind = append(r.blind, s.Command[len(s.Command)-1])
		r.mu.Unlock()
	}
	entries, _ := os.ReadDir(s.Workdir)
	var seen []string
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "step-") {
			seen = append(seen, e.Name())
		}
	}
	name := "step-" + filepath.Base(s.Command[len(s.Command)-1])
	if err := os.WriteFile(filepath.Join(s.Workdir, name), nil, 0o600); err != nil {
		return nil, err
	}
	if filepath.Base(s.Command[0]) == "uv" {
		if err := os.MkdirAll(filepath.Join(s.Workdir, "venv", "lib", "python3.12", "site-packages"), 0700); err != nil {
			return nil, err
		}
		bin := filepath.Join(s.Workdir, "venv", "bin")
		if err := os.MkdirAll(bin, 0700); err != nil {
			return nil, err
		}
		if err := os.WriteFile(filepath.Join(bin, "python"), nil, 0700); err != nil {
			return nil, err
		}
	}
	if r.install != nil && !slices.Contains(s.Command, compileImage) {
		if err := r.install(s); err != nil {
			return nil, err
		}
	}
	r.mu.Lock()
	r.starts = append(r.starts, name+" seen="+strings.Join(seen, ","))
	block, fail := r.block, r.fail
	r.mu.Unlock()
	p := &scriptedProc{done: make(chan contract.Exit, 1)}
	go func() {
		if block != nil {
			<-block
		}
		if fail {
			p.end(contract.Exit{Code: 1})
		}
		p.end(r.exit)
	}()
	return p, nil
}

func (r *stepRunner) Adopt(_ context.Context, c contract.Custody, _ io.Writer, _ int64) (contract.Process, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.adopted = append(r.adopted, c)
	if r.orphan == nil {
		return nil, errors.New("attempt tree is gone with no recorded exit")
	}
	return r.orphan, nil
}

func (r *stepRunner) record() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.starts)
}

// uvRecipe is a requirements.txt recipe: uv creates the venv, plans the pins
// and, as this stand-in writes no plan, installs them directly. The test's PATH holds
// a stand-in uv so no real one is needed or downloaded.
func uvRecipe(t *testing.T) contract.EnvRequest {
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "uv"), []byte("#!/bin/sh\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin)
	return contract.EnvRequest{Recipe: contract.EnvironmentRecipe{LockFile: "requirements.txt", Python: "3.12",
		Files: map[string][]byte{"requirements.txt": []byte("numpy==2.0.0\n")}}}
}

func TestInstallerPublishesOnlyMeasuredRAM(t *testing.T) {
	for _, tc := range []struct {
		name string
		peak uint64
	}{
		{"sampled", 64 << 20},
		{"unknown", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := uvRecipe(t)
			r := &stepRunner{exit: contract.Exit{SampledRAMPeak: tc.peak, RAMPeak: 256 << 20}}
			c := New(t.TempDir(), &sweeper{}, r)
			act, err := c.Prepare(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Release(act.HeldKeys...)
			data, err := os.ReadFile(filepath.Join(act.Dir, markerFile))
			if err != nil {
				t.Fatal(err)
			}
			var published struct {
				PeakBytes *uint64 `json:"peak_bytes"`
			}
			if err := json.Unmarshal(data, &published); err != nil {
				t.Fatal(err)
			}
			if tc.peak > 0 {
				if published.PeakBytes == nil || *published.PeakBytes != tc.peak {
					t.Fatalf("marker %s does not report the sampled peak %d", data, tc.peak)
				}
			} else if published.PeakBytes != nil {
				t.Fatalf("marker contains the unknown peak %d", *published.PeakBytes)
			}
		})
	}
	var legacy marker
	if err := json.Unmarshal([]byte(`{"peak_bytes":0}`), &legacy); err != nil || legacy.PeakBytes != 0 {
		t.Fatalf("legacy marker must read as unknown: %d, %v", legacy.PeakBytes, err)
	}
}

// uv can copy a wheel's metadata before its payload. The next sync sees
// the installed version and skips it unless Mycelium starts with a clean tree.
func TestInterruptedUVInstallRebuildsFromCleanDirectory(t *testing.T) {
	req := uvRecipe(t)
	site := filepath.Join("venv", "lib", "python3.12", "site-packages")
	dist := filepath.Join(site, "example-1.0.dist-info")
	payload := filepath.Join(site, "example.py")
	record := []byte("example.py,sha256=test,9\nexample-1.0.dist-info/RECORD,,\n")
	r := &stepRunner{orphan: &scriptedProc{done: make(chan contract.Exit, 1)}}
	r.install = func(s contract.ProcessSpec) error {
		if s.Command[len(s.Command)-1] != "requirements.txt" {
			return nil
		}
		metadata := filepath.Join(s.Workdir, dist, "RECORD")
		if _, err := os.Stat(metadata); err == nil {
			return nil // uv sync trusts installed metadata
		}
		if err := os.MkdirAll(filepath.Dir(metadata), 0700); err != nil {
			return err
		}
		if err := os.WriteFile(metadata, record, 0600); err != nil {
			return err
		}
		return os.WriteFile(filepath.Join(s.Workdir, payload), []byte("complete\n"), 0600)
	}
	c := New(t.TempDir(), nil, r).(*Cache)
	key := RecipeKey(req.Recipe)
	dir := c.envDir(key)
	if err := os.MkdirAll(filepath.Join(dir, dist), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, dist, "RECORD"), record, 0600); err != nil {
		t.Fatal(err)
	}
	custody, _ := json.Marshal(contract.Custody{Leader: 7, Birth: "interrupted", Dirs: contract.AttemptDirs{Root: dir}})
	if err := os.WriteFile(filepath.Join(dir, stepFile), custody, 0600); err != nil {
		t.Fatal(err)
	}
	if ready := c.Ready(contract.Inventory{}); len(ready) != 0 {
		t.Fatalf("unfinished build advertised ready: %v", ready)
	}
	r.orphan.end(contract.Exit{Code: 137, Signaled: true})
	act, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(act.Dir, payload)); err != nil || string(got) != "complete\n" {
		t.Fatalf("published environment with incomplete wheel: %q, %v", got, err)
	}
	if entries := c.Entries(); len(entries) != 1 || entries[0].Key != act.Key {
		t.Fatalf("entries %+v", entries)
	}
}

func TestCachedWheelEvictionKeepsPathsOutOfJobLogs(t *testing.T) {
	c, _, _ := newCache(t)
	const key = "fixture"
	dir := c.envDir(key)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(marker{Key: key, Activation: map[string]string{"VIRTUAL_ENV": "private-wheel-path"}})
	if err != nil {
		t.Fatal(err)
	}
	if err := writeFile(filepath.Join(dir, markerFile), data); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	if _, err := c.readCheckedWheels(t.Context(), key, &logs); err != nil {
		t.Fatal(err)
	}
	if got := logs.String(); got != "environment fixture: evicted incomplete wheel install\n" {
		t.Fatalf("job log contains private wheel diagnostics: %q", got)
	}
}

func TestDamagedEnvironmentMarkerReportsRebuild(t *testing.T) {
	c, _, _ := newCache(t)
	const key = "fixture"
	dir := c.envDir(key)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	if m, err := c.readCheckedWheels(t.Context(), key, &logs); m.Key != "" || err != nil || logs.Len() != 0 {
		t.Fatalf("unpublished environment: marker=%+v, err=%v, logs=%q", m, err, logs.String())
	}
	if err := os.WriteFile(filepath.Join(dir, markerFile), []byte("{"), 0o600); err != nil {
		t.Fatal(err)
	}
	m, err := c.readCheckedWheels(t.Context(), key, &logs)
	if m.Key != "" || err != nil || logs.String() != "environment fixture: ignoring an invalid build marker\n" {
		t.Fatalf("damaged environment: marker=%+v, err=%v, logs=%q", m, err, logs.String())
	}
}

func TestPublishedUVCacheMigration(t *testing.T) {
	req := uvRecipe(t)
	r := &stepRunner{}
	c := New(t.TempDir(), nil, r).(*Cache)
	key := RecipeKey(req.Recipe)
	valid := strings.Repeat("a", 64)
	for _, id := range []string{key, valid} {
		dir := c.envDir(id)
		dist := filepath.Join(dir, "venv/lib/python3.12/site-packages/example-1.0.dist-info")
		bin := filepath.Join(dir, "venv/bin")
		for _, subdir := range []string{dist, bin} {
			if err := os.MkdirAll(subdir, 0700); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.WriteFile(filepath.Join(bin, "python"), nil, 0700); err != nil {
			t.Fatal(err)
		}
		record := []byte("../../../bin/tool,sha256=test,1\nexample-1.0.dist-info/RECORD,,\nexample/__pycache__/mod.pyc,,\n")
		if err := os.WriteFile(filepath.Join(dist, "RECORD"), record, 0600); err != nil {
			t.Fatal(err)
		}
		if id == valid {
			if err := os.WriteFile(filepath.Join(bin, "tool"), []byte("x"), 0700); err != nil {
				t.Fatal(err)
			}
		}
		data, _ := json.Marshal(marker{Key: id, Activation: map[string]string{"VIRTUAL_ENV": "venv", "PATH": "venv/bin"}})
		if err := writeFile(filepath.Join(dir, markerFile), data); err != nil {
			t.Fatal(err)
		}
	}
	req.CacheOnly = true
	release := c.HoldRecovered()
	if err := c.PruneRetired(t.Context()); err == nil {
		t.Fatal("migration should defer eviction of a potentially held environment")
	}
	if got := c.Ready(contract.Inventory{}); !slices.Equal(got, []string{valid}) {
		t.Fatalf("ready environments = %v, want only verified key", got)
	}
	if _, err := c.Prepare(t.Context(), req); err == nil {
		t.Fatal("cache-only launch acquired an incomplete environment")
	}
	if _, err := os.Stat(c.envDir(key)); err != nil {
		t.Fatal("migration removed the held tree", err)
	}
	release()
	if err := c.PruneRetired(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(c.envDir(key)); !os.IsNotExist(err) {
		t.Fatalf("the incomplete environment survived migration: %v", err)
	}
	req.CacheOnly = false
	if _, err := c.Prepare(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if got := c.Ready(contract.Inventory{}); !slices.Contains(got, key) {
		t.Fatalf("rebuilt environment not ready: %v", got)
	}
}

// A step a previous worker process left running is waited for, never run
// beside a second copy in the same folder. Each step's own custody is on disk
// before it runs, so a worker that dies as it starts leaves one to wait for.
func TestBuildWaitsForAStepAPreviousWorkerLeftRunning(t *testing.T) {
	req := uvRecipe(t)
	orphan := &scriptedProc{done: make(chan contract.Exit, 1)}
	r := &stepRunner{orphan: orphan}
	c := New(t.TempDir(), nil, r).(*Cache)
	key := RecipeKey(req.Recipe)
	partial := c.envDir(key)
	if err := os.MkdirAll(partial, 0o700); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(contract.Custody{Leader: 7, Birth: "earlier", Dirs: contract.AttemptDirs{Root: partial}})
	if err := os.WriteFile(filepath.Join(partial, stepFile), b, 0o600); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := c.Prepare(t.Context(), req); done <- err }()
	eventually(t, "the adoption", func() bool { r.mu.Lock(); defer r.mu.Unlock(); return len(r.adopted) == 1 })
	time.Sleep(20 * time.Millisecond)
	if got := r.record(); len(got) != 0 {
		t.Fatalf("started %q while the earlier step ran", got)
	}
	orphan.end(contract.Exit{})
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if r.adopted[0].Leader != 7 || len(r.record()) != 3 || len(r.blind) != 0 {
		t.Fatalf("adopted %+v, steps %q, without custody on disk %q", r.adopted, r.record(), r.blind)
	}
}

// A failed step starts the next build clean; until then, and for a stopped
// build no one resumes, the sweep sees the folder as rebuildable.
func TestFailedBuildStartsCleanAndLeftoversAreSweepable(t *testing.T) {
	req := uvRecipe(t)
	r := &stepRunner{fail: true}
	c := New(t.TempDir(), nil, r).(*Cache)
	if _, err := c.Prepare(t.Context(), req); err == nil {
		t.Fatal("a failed step built")
	}
	if dirs, _ := os.ReadDir(filepath.Join(c.root, envsDir)); len(dirs) != 0 {
		t.Fatalf("a failed build left %v", dirs)
	}
	r.fail, r.block = false, make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { _, err := c.Prepare(ctx, req); stopped <- err }()
	eventually(t, "the step", func() bool { return len(r.record()) == 2 })
	if e := c.Entries(); len(e) != 1 || !e[0].InUse {
		t.Fatalf("a build under way is offered to the sweep: %+v", e)
	}
	cancel()
	<-stopped
	e := c.Entries()
	if len(e) != 1 || e[0].InUse || e[0].Key != RecipeKey(req.Recipe) {
		t.Fatalf("entries %+v", e)
	}
	if err := c.Remove(t.Context(), e[0].Key); err != nil {
		t.Fatal(err)
	}
	if e := c.Entries(); len(e) != 0 {
		t.Fatalf("after removal %+v", e)
	}
}

func TestRetiredEnvironmentPruningWaitsForCustody(t *testing.T) {
	c := New(t.TempDir(), nil, &stepRunner{}).(*Cache)
	key := RecipeKey(uvRecipe(t).Recipe)
	retired := filepath.Join(c.root, retiredEnvsDir)
	ready := filepath.Join(retired, key)
	partial := filepath.Join(retired, ".build-"+key)
	uncertain := filepath.Join(retired, ".build-"+strings.Repeat("a", 64))
	current := c.envDir(key)
	for _, dir := range []string{ready, partial, uncertain, current} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(uncertain, stepFile), []byte("unreadable custody"), 0o600); err != nil {
		t.Fatal(err)
	}
	release := c.HoldRecovered()
	if err := c.PruneRetired(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(ready); err != nil {
		t.Fatal("retired environment still held by recovered attempt", err)
	}
	if err := c.Remove(t.Context(), key); err == nil {
		t.Fatal("current environment evicted while recovered attempt held it")
	}
	release()
	if err := c.PruneRetired(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, dir := range []string{ready, partial} {
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatalf("retired folder %s remains: %v", dir, err)
		}
	}
	for _, dir := range []string{uncertain, current} {
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("retained folder %s missing: %v", dir, err)
		}
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func TestTrimIdlePackagesWaitsForAllReaders(t *testing.T) {
	c, _, _ := newCache(t)
	for _, root := range []string{"python", "ext", "downloads/npm", "downloads/pixi", "tools"} {
		mustWrite(t, filepath.Join(c.root, root, "marker"), nil, 0600)
	}
	held := c.HoldRecovered()
	if err := c.TrimIdlePackages(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !exists(filepath.Join(c.root, "python", "marker")) {
		t.Fatal("removed interpreter used by adopted command")
	}
	held()
	key := strings.Repeat("a", 64)
	mustWrite(t, filepath.Join(c.envDir(key), "file"), nil, 0600)
	mustWrite(t, filepath.Join(c.envDir(key), markerFile), []byte(`{"key":"`+key+`"}`), 0600)
	mustWrite(t, filepath.Join(c.root, "python", "marker"), make([]byte, 5000), 0600)
	if err := c.TrimIdlePackages(t.Context()); err != nil || !exists(filepath.Join(c.root, "python")) {
		t.Fatalf("interpreter must outlive referencing environment: %v", err)
	}
	if !slices.ContainsFunc(c.Entries(), func(e contract.CacheEntry) bool {
		return e.Key == "python" && e.Bytes >= 5000 && e.InUse && e.Environment
	}) {
		t.Fatalf("the interpreter is not counted beside its environments: %+v", c.Entries())
	}
	if err := c.Remove(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	partial := filepath.Join(c.root, envsDir, ".evict-interrupted")
	mustWrite(t, filepath.Join(partial, "partial"), nil, 0600)
	if err := c.TrimIdlePackages(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, root := range []string{"python", "ext", "downloads/npm", "downloads/pixi"} {
		if exists(filepath.Join(c.root, root)) {
			t.Fatalf("retained %s", root)
		}
	}
	if exists(partial) || !exists(filepath.Join(c.root, "tools", "marker")) {
		t.Fatal("interrupted eviction or worker tools handled incorrectly")
	}
}

func TestSweepReclaimsInactiveUVDownloads(t *testing.T) {
	c, _, sweep := newCache(t)
	cache := filepath.Join(c.root, "downloads", "uv")
	packageData := filepath.Join(cache, "archive-v0", "wheel")
	if err := os.MkdirAll(filepath.Dir(packageData), 0700); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{packageData, filepath.Join(cache, ".lock"), filepath.Join(cache, "CACHEDIR.TAG")} {
		if err := os.WriteFile(path, []byte("package cache fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	installed := filepath.Join(c.root, "python", "installed")
	if err := os.MkdirAll(installed, 0700); err != nil {
		t.Fatal(err)
	}

	owner := sweep.registered[0]
	entries := owner.Entries()
	if len(entries) != 1 {
		t.Fatalf("sweep candidates = %v, want the uv download cache", entries)
	}
	lock, err := os.Open(filepath.Join(cache, ".lock"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lock.Close() })
	if err := localfs.TrySharedLock(lock); err != nil {
		t.Fatal(err)
	}
	if err := owner.Remove(t.Context(), entries[0].Key); err == nil {
		t.Fatal("sweep removed downloads while uv held a shared lock")
	}
	if _, err := os.Stat(packageData); err != nil {
		t.Fatal(err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	if err := owner.Remove(t.Context(), entries[0].Key); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(packageData); !os.IsNotExist(err) {
		t.Fatalf("download still present: %v", err)
	}
	for _, path := range []string{installed, cache, filepath.Join(cache, ".lock"), filepath.Join(cache, "CACHEDIR.TAG")} {
		if _, err := os.Stat(path); err != nil {
			t.Fatal(err)
		}
	}
	if entries := owner.Entries(); len(entries) != 0 {
		t.Fatalf("empty download cache still offered to sweep: %v", entries)
	}
}

// On a small disk, gigabytes of package downloads that nothing counted pushed
// out a model that several jobs an hour still read.
func TestPackageDownloadsGoBeforeWhatJobsRead(t *testing.T) {
	root, gb := t.TempDir(), uint64(1<<30)
	sweep := files.NewSweeper(0)
	c := New(root, sweep, &execRunner{}).(*Cache)
	model := &shelf{entry: contract.CacheEntry{Key: "model", Volume: root, Bytes: 1 << 20}}
	sweep.Register(model)
	files.Ran(sweep)
	files.Read(sweep, "model", time.Minute, 1<<20)
	downloads := []string{filepath.Join(c.root, "downloads/pixi/pkgs/rust/lib"), filepath.Join(c.root, "downloads/npm/_cacache/content-v2/x")}
	for _, path := range downloads {
		mustWrite(t, path, make([]byte, 1<<20), 0600)
	}
	files.SetDisk(sweep, func(string) (uint64, uint64, error) {
		free := files.Floor(1000 * gb)
		for _, path := range downloads {
			if !exists(path) {
				free += 1 << 20
			}
		}
		if model.gone {
			free += 1 << 20
		}
		return free, 1000 * gb, nil
	})

	c.packages.RLock() // an install reads the downloads
	if err := files.CheckHeadroom(t.Context(), sweep, root, 2<<20); err == nil || !exists(downloads[0]) || model.gone {
		t.Fatalf("a write took downloads from under an installer, or gained nothing: %v, model gone %v", err, model.gone)
	}
	c.packages.RUnlock()

	step := filepath.Join(c.envDir("old"), stepFile)
	mustWrite(t, step, []byte("{}"), 0600) // nobody can say whether this installer ended
	if err := c.Remove(t.Context(), "downloads/pixi"); err == nil {
		t.Fatal("removed downloads an earlier worker's installer may read")
	}
	if err := os.RemoveAll(c.envDir("old")); err != nil {
		t.Fatal(err)
	}

	if err := files.CheckHeadroom(t.Context(), sweep, root, 2<<20); err != nil || model.gone {
		t.Fatalf("the downloads had room for this write: %v, model gone %v", err, model.gone)
	}
	if exists(downloads[0]) || exists(downloads[1]) {
		t.Fatal("the downloads are still there")
	}
}

type shelf struct {
	entry contract.CacheEntry
	gone  bool
}

func TestInstallerCustodyWithLiteralCacheRoot(t *testing.T) {
	c, _, _ := newCache(t)
	c.root = filepath.Join(c.root, "cache[1]")
	step := filepath.Join(c.envDir("old"), stepFile)
	mustWrite(t, step, []byte("{}"), 0600)
	idle, busy := c.installing()
	if !busy {
		idle()
		t.Fatal("failed to find an outstanding installer in a literal cache path")
	}
}

func (s *shelf) Entries() []contract.CacheEntry {
	if s.gone {
		return nil
	}
	return []contract.CacheEntry{s.entry}
}

func (s *shelf) Remove(context.Context, string) error { s.gone = true; return nil }

func TestQualificationReportsFailureReceiptWrite(t *testing.T) {
	x := fixtureExtension(t, "true")
	x.Variants[0].Baselines = nil
	x.Baselines = nil
	x.PlatformBaselines = nil
	c, _, _ := newCache(t)
	if err := os.WriteFile(filepath.Join(c.root, failedDir), []byte("blocked"), 0600); err != nil {
		t.Fatal("could not block verdict publication")
	}
	req := contract.EnvRequest{Extension: x, Target: x.Variants[0].Target, Recheck: true}
	var logs bytes.Buffer
	err := c.qualify(t.Context(), c, req, contract.Activation{Dir: t.TempDir()}, &logs)
	if err == nil || !strings.Contains(err.Error(), "has no baseline") {
		t.Fatal("qualification lost the original verdict")
	}
	if !strings.Contains(logs.String(), "could not save the failed qualification") || strings.Contains(logs.String(), c.root) {
		t.Fatal("qualification should report the receipt failure without publishing its path")
	}
}

func TestNonDirectorySymlinkDoesNotHoldInstallerCustody(t *testing.T) {
	c, _, _ := newCache(t)
	target := filepath.Join(c.root, "regular-file")
	mustWrite(t, target, []byte("no installer"), 0600)
	link := c.envDir("old")
	if err := os.MkdirAll(filepath.Dir(link), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Skipf("cannot create test symlink: %v", err)
	}
	idle, busy := c.installing()
	if busy {
		t.Fatal("a symlink to a regular file held installer custody")
	}
	idle()
}
