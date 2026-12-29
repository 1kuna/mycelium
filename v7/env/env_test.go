package env

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/procenv"
)

// execRunner is a contract.Runner that runs real commands with os/exec and
// records every ProcessSpec it was given.
type execRunner struct {
	mu    sync.Mutex
	specs []contract.ProcessSpec
}

type execProcess struct {
	ref  contract.AttemptRef
	cmd  *exec.Cmd
	done chan contract.Exit
}

func (r *execRunner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	r.mu.Lock()
	r.specs = append(r.specs, s)
	r.mu.Unlock()
	c := exec.CommandContext(ctx, s.Command[0], s.Command[1:]...)
	c.Dir, c.Stdout, c.Stderr = s.Workdir, s.Logs, s.Logs
	for k, v := range s.Env {
		if k != "MYCE_TOKEN" {
			c.Env = append(c.Env, k+"="+v)
		}
	}
	if s.Record != nil {
		if err := s.Record(contract.Custody{Ref: s.Ref, Dirs: s.Dirs}); err != nil {
			return nil, err
		}
	}
	if err := c.Start(); err != nil {
		return nil, err
	}
	p := &execProcess{ref: s.Ref, cmd: c, done: make(chan contract.Exit, 1)}
	go func() {
		_ = c.Wait()
		code := c.ProcessState.ExitCode()
		p.done <- contract.Exit{Code: code, Signaled: code < 0, At: time.Now()}
	}()
	return p, nil
}

func (r *execRunner) Adopt(context.Context, contract.Custody, io.Writer, int64) (contract.Process, error) {
	return nil, nil
}

func (r *execRunner) started() []contract.ProcessSpec {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.specs)
}

func (p *execProcess) Ref() contract.AttemptRef       { return p.ref }
func (p *execProcess) Custody() contract.Custody      { return contract.Custody{} }
func (p *execProcess) Done() <-chan contract.Exit     { return p.done }
func (p *execProcess) Terminate() error               { return p.cmd.Process.Signal(os.Interrupt) }
func (p *execProcess) Kill() error                    { return p.cmd.Process.Kill() }
func (p *execProcess) Background(bool, float64) error { return nil }
func (p *execProcess) Started() (time.Time, bool)     { return time.Time{}, false }
func (p *execProcess) Reading() (contract.AttemptReading, error) {
	return contract.AttemptReading{}, nil
}

type sweeper struct {
	registered []contract.Evictable
	needs      []uint64
}

func (s *sweeper) Register(e contract.Evictable)            { s.registered = append(s.registered, e) }
func (s *sweeper) SetNeeded(map[string]string)              {}
func (s *sweeper) Trim(context.Context, string, bool) error { return nil }
func (s *sweeper) Need(_ context.Context, _ string, b uint64) (contract.DiskReservation, error) {
	s.needs = append(s.needs, b)
	return fakeDiskReservation{}, nil
}
func (s *sweeper) Reserve(ctx context.Context, writes ...contract.DiskWrite) (contract.DiskReservation, error) {
	var bytes uint64
	for _, write := range writes {
		bytes += write.Bytes
	}
	return s.Need(ctx, writes[0].Path, bytes)
}
func newCache(t *testing.T) (*Cache, *execRunner, *sweeper) {
	r, sw := &execRunner{}, &sweeper{}
	c := New(t.TempDir(), sw, r).(*Cache)
	if len(sw.registered) != 2 || !slices.Contains(sw.registered, contract.Evictable(c)) ||
		!slices.Contains(sw.registered, contract.Evictable(c.public)) {
		t.Fatal("ordinary and verified wheel caches must both register with the sweep")
	}
	return c, r, sw
}

func need(t *testing.T, tool string) {
	if _, err := exec.LookPath(tool); err != nil {
		t.Skip(tool + " is not installed")
	}
}

func run(t *testing.T, dir string, argv ...string) string {
	t.Helper()
	c := exec.Command(argv[0], argv[1:]...)
	c.Dir = dir
	out, err := c.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %v\n%s", argv, err, out)
	}
	return strings.TrimSpace(string(out))
}

func TestRequirementsCacheUpgrade(t *testing.T) {
	r := pythonRequirements("pytest==8.4.2\n")
	r.Key = RecipeKey(r)
	spec := contract.Spec{Environment: contract.Environment{LockFile: r.LockFile, Python: r.Python, Files: r.Files}}
	variants, err := Variants(spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	current := *variants[0].Environment
	if current.Key == r.Key || !resolveRequirements(current) {
		t.Fatal("plain jobs need a separate cache key for dependency resolution")
	}
	x := &contract.Extension{Digest: "fixture", Variants: []contract.ExtensionVariant{{
		Target: contract.ExecutionTarget{Platform: "cpu"}, Environments: map[string]contract.EnvironmentRecipe{"test": r},
		Execution: contract.ExecutionSpec{Main: contract.ExecutionMember{Environment: "test"}},
	}}}
	extension, err := Variants(spec, x)
	if err != nil {
		t.Fatal(err)
	}
	if got := extension[0].Environment; got.Key != r.Key || resolveRequirements(*got) {
		t.Fatal("extension recipes must keep the old key and installer")
	}
	cache := New(t.TempDir(), nil, &stepRunner{}).(*Cache)
	dir := cache.envDir(r.Key)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeFile(filepath.Join(dir, markerFile), []byte(`{"key":"`+r.Key+`","backend":"uv"}`)); err != nil {
		t.Fatal(err)
	}
	act, err := cache.Prepare(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true})
	if err != nil || act.Key != r.Key {
		t.Fatalf("an older launch must still find its installed environment: %v", err)
	}
	cache.Release(act.Key)
	_, err = cache.Prepare(t.Context(), contract.EnvRequest{Recipe: current, CacheOnly: true})
	var miss *CacheMiss
	if !errors.As(err, &miss) || miss.Key != current.Key {
		t.Fatalf("cache-only setup must miss the old installed environment: %v", err)
	}
	r.Files["requirements.txt"] = []byte("pytest==8.4.2 --hash=sha256:" + strings.Repeat("a", 64))
	hashed, err := Variants(spec, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := hashed[0].Environment; resolveRequirements(*got) {
		t.Fatal("an authored hash must preserve the old installer")
	}
}

func TestInstallRequirementsFallsBackOnlyAfterResolutionFailure(t *testing.T) {
	conflict := &unsolvable{why: "incompatible pins", err: errors.New("uv exited with status 1")}
	host := errors.New("worker ran out of disk")
	for _, tc := range []struct {
		err  error
		want []string
	}{
		{nil, []string{"install"}},
		{conflict, []string{"install", "sync"}},
		{host, []string{"install"}},
	} {
		var calls []string
		err := installRequirements(t.Context(), func(args ...string) error {
			calls = append(calls, args[1])
			if len(calls) == 1 {
				return tc.err
			}
			return nil
		}, "--python", "fixture")
		if !slices.Equal(calls, tc.want) || (err != nil) != (tc.err == host) {
			t.Fatalf("installer calls %v, error %v, initial error %v", calls, err, tc.err)
		}
	}
}

// A uv lock builds once from its exact bytes, offline-capable, and is reused
// until evicted; eviction makes the next use a rebuild.
func TestStaleEnvironmentWaitsForRecoveredUsers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := newCacheWithClock(t.TempDir(), nil, &stepRunner{}, contract.SystemClock{})
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		recipe := contract.EnvironmentRecipe{Key: "shared", Build: []string{exe}}
		old := filepath.Join(cache.envDir(recipe.Key), markerFile)
		mustWrite(t, old, []byte(`{"key":"shared","backend":"pixi"}`), 0600)
		first := sync.OnceFunc(cache.HoldRecovered())
		last := sync.OnceFunc(cache.HoldRecovered())
		defer first()
		defer last()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		prepared := make(chan error, 1)
		go func() {
			act, err := cache.acquire(ctx, recipe, contract.EnvRequest{Recipe: recipe, BackgroundRAM: 1}, io.Discard)
			if err == nil {
				cache.Release(act.Key)
			}
			prepared <- err
		}()
		first()
		synctest.Wait()
		select {
		case err := <-prepared:
			t.Fatalf("preparation returned before the last holder released custody: %v", err)
		default:
		}
		if m, err := readMarker(filepath.Dir(old)); err != nil || m.Backend != "pixi" {
			t.Fatalf("replaced the in-use marker: %+v, %v", m, err)
		}
		last()
		if err := <-prepared; err != nil {
			t.Fatalf("preparation did not continue after release: %v", err)
		}
		if m, err := readMarker(filepath.Dir(old)); err != nil || !m.matches(recipe) {
			t.Fatalf("replacement marker did not match the recipe: %+v, %v", m, err)
		}
	})
}

func TestUVBuildCachesAndRebuildsAfterEviction(t *testing.T) {
	need(t, "uv")
	need(t, "python3")
	t.Setenv("LD_LIBRARY_PATH", "/worker/gpu/lib")
	src := t.TempDir()
	version := run(t, src, "python3", "-c", "import sys; print(f'{sys.version_info[0]}.{sys.version_info[1]}')")
	os.WriteFile(filepath.Join(src, "pyproject.toml"), []byte("[project]\nname = \"fixture\"\nversion = \"0\"\nrequires-python = \">="+version+"\"\ndependencies = []\n"), 0644)
	run(t, src, "uv", "lock", "--offline", "--quiet")
	files := map[string][]byte{}
	for _, n := range []string{"uv.lock", "pyproject.toml"} {
		files[n], _ = os.ReadFile(filepath.Join(src, n))
	}
	c, r, _ := newCache(t)
	req := contract.EnvRequest{Recipe: contract.EnvironmentRecipe{
		LockFile: "uv.lock", Python: version, Files: files,
		Build: []string{"/bin/sh", "-c", `printf '#!/bin/sh\nexec "%s" -c "print(42)"\n' "$PWD/venv/bin/python" > venv/bin/fixture && chmod +x venv/bin/fixture`},
	}, Logs: &bytes.Buffer{}}
	key := RecipeKey(req.Recipe)
	warm := req
	warm.BackgroundRAM = 2 << 30
	warm.BuildReceipt = func() string { return "prewarm" }
	launch := req
	launch.CacheOnly = true
	if _, err := c.Prepare(t.Context(), launch); err == nil || len(r.started()) != 0 {
		t.Fatalf("cold GPU grant built an environment: %v", err)
	}
	legacy := filepath.Join(c.root, "envs", key)
	if err := os.MkdirAll(legacy, 0700); err != nil {
		t.Fatal(err)
	}
	old, _ := json.Marshal(marker{Key: key})
	if err := os.WriteFile(filepath.Join(legacy, markerFile), old, 0600); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(c.Ready(contract.Inventory{}), key) {
		t.Fatal("relocated cache was advertised ready")
	}
	// Hold the prewarm at the installer so the foreground can ask for
	// the same recipe while its cache key is owned.
	installing, resume := make(chan struct{}), make(chan struct{})
	resumeBuild := sync.OnceFunc(func() { close(resume) })
	defer resumeBuild()
	firstStep := sync.OnceFunc(func() {
		close(installing)
		<-resume
	})
	warm.BuildRunning = func(running bool) {
		if running {
			firstStep()
		}
	}
	type prepared struct {
		act contract.Activation
		err error
	}
	prewarmed, launched := make(chan prepared, 1), make(chan prepared, 1)
	go func() {
		act, err := c.Prepare(t.Context(), warm)
		prewarmed <- prepared{act, err}
	}()
	select {
	case <-installing:
	case result := <-prewarmed:
		t.Fatalf("prewarm stopped before installing: %v", result.err)
	}
	waitCtx, stopWait := context.WithCancel(t.Context())
	stopWait()
	if _, err := c.Prepare(waitCtx, req); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled consumer of a busy recipe: %v", err)
	}
	go func() {
		act, err := c.Prepare(t.Context(), req)
		launched <- prepared{act, err}
	}()
	resumeBuild()
	cold, foreground := <-prewarmed, <-launched
	act := cold.act
	if cold.err != nil || foreground.err != nil || foreground.act.Dir != act.Dir {
		t.Fatalf("prewarm and launch did not share an install: %v, %v", cold.err, foreground.err)
	}
	if _, err := os.Stat(filepath.Join(act.Dir, "venv", "bin", "python")); err != nil || !strings.HasPrefix(act.Env["PATH"], filepath.Join(act.Dir, "venv", "bin")) {
		t.Fatalf("activation %+v: %v", act, err)
	}
	// A GPU toolkit on the worker must not replace a library the lock pinned.
	if libs := act.Env["LD_LIBRARY_PATH"]; runtime.GOOS == "linux" &&
		(!strings.HasPrefix(libs, filepath.Join(act.Dir, "venv", "lib")+":") || !strings.HasSuffix(libs, ":/worker/gpu/lib")) {
		t.Fatalf("library folders %q: want the environment's before the worker's", libs)
	}
	if got := run(t, src, filepath.Join(act.Dir, "venv", "bin", "fixture")); got != "42" {
		t.Fatalf("wrapper output %q, want 42", got)
	}
	for _, s := range r.started() {
		if _, ok := s.Env["MYCE_TOKEN"]; ok || len(s.Devices) > 0 {
			t.Fatalf("a build saw the token or a device: %+v", s)
		}
		if !s.Background || s.MemoryLimit != warm.BackgroundRAM {
			t.Fatal("preparation must use background CPU priority and a host RAM limit")
		}
	}
	builds := len(r.started())
	c.Release(act.Key)
	if err := c.Remove(t.Context(), act.Key); err == nil {
		t.Fatal("released the foreground consumer's hold with the prewarm")
	}
	c.Release(foreground.act.Key)

	restarted := newCacheWithClock(c.root, nil, r, contract.SystemClock{})
	receipts := map[string]contract.EnvironmentPreparation{}
	restarted.ReadyWithBuilds(contract.Inventory{}, receipts)
	if got := receipts[act.Key]; len(receipts) != 1 || got.PrepareID != "prewarm" || got.BuildElapsed == nil || *got.BuildElapsed != act.Build {
		t.Fatalf("lost the original install duration after restart: %+v", got)
	}
	again, err := restarted.Prepare(t.Context(), launch)
	if err != nil || again.Dir != act.Dir || len(r.started()) != builds {
		t.Fatalf("published environment rebuilt after restart: %v", err)
	}
	if got := run(t, src, filepath.Join(again.Dir, "venv", "bin", "fixture")); got != "42" {
		t.Fatalf("warm entry point after restart = %q, want 42", got)
	}
	restarted.Release(again.Key)
	if !slices.Contains(c.Ready(contract.Inventory{}), act.Key) {
		t.Fatal("built environment not ready")
	}
	entries := c.Entries()
	i := slices.IndexFunc(entries, func(e contract.CacheEntry) bool { return e.Key == act.Key })
	if i < 0 || entries[i].Bytes == 0 || entries[i].InUse {
		t.Fatalf("entries %+v", entries)
	}
	if err := c.Remove(t.Context(), uvDownloadsKey); err != nil {
		t.Fatal(err)
	}
	if got := run(t, src, filepath.Join(act.Dir, "venv", "bin", "fixture")); got != "42" {
		t.Fatalf("wrapper output after reclaiming downloads = %q, want 42", got)
	}
	if err := c.Remove(t.Context(), act.Key); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(legacy, markerFile)); err != nil {
		t.Fatalf("legacy environment was touched: %v", err)
	}
	clear(receipts)
	if slices.Contains(c.ReadyWithBuilds(contract.Inventory{}, receipts), act.Key) || len(receipts) != 0 {
		t.Fatal("evicted environment still ready")
	}
	if _, err := c.Prepare(t.Context(), launch); err == nil || len(r.started()) != builds {
		t.Fatalf("eviction caused the GPU grant to run a build: %v", err)
	}
	if _, err := c.Prepare(t.Context(), req); err != nil || len(r.started()) == builds {
		t.Fatalf("evicted environment did not rebuild: %v", err)
	}
	if _, err := c.Prepare(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	if err := c.Remove(t.Context(), act.Key); err == nil {
		t.Fatal("removed an environment a live attempt holds")
	}
}

func TestNPMBuild(t *testing.T) {
	need(t, "npm")
	recipe := contract.EnvironmentRecipe{Backend: "npm", LockFile: "package-lock.json", Files: map[string][]byte{
		"package.json":      []byte(`{}`),
		"package-lock.json": []byte(`{"lockfileVersion":3,"requires":true,"packages":{}}`),
	}}
	recipe.Key = RecipeKey(recipe)
	c, runner, _ := newCache(t)
	dir := c.envDir(recipe.Key)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	oldMarker, _ := json.Marshal(marker{Key: recipe.Key, Backend: "npm"})
	if err := os.WriteFile(filepath.Join(dir, markerFile), oldMarker, 0o600); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(c.Ready(contract.Inventory{}), recipe.Key) {
		t.Fatal("a previous worker's marker advertised a current npm cache")
	}
	req := contract.EnvRequest{Recipe: recipe, CacheOnly: true}
	if _, err := c.Prepare(t.Context(), req); err == nil {
		t.Fatal("cache-only acquired a previous worker's build")
	}
	const legacyKey = "legacy-npm"
	legacyDir := c.envDir(legacyKey)
	if err := os.MkdirAll(legacyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	legacyMarker, _ := json.Marshal(marker{Key: legacyKey, Backend: "npm"})
	if err := os.WriteFile(filepath.Join(legacyDir, markerFile), legacyMarker, 0o600); err != nil {
		t.Fatal(err)
	}
	req.Recipe.Key = legacyKey
	if _, err := c.Prepare(t.Context(), req); err == nil {
		t.Fatal("a recovered launch acquired an unstamped legacy npm cache")
	}
	req.CacheOnly = false
	logs := &bytes.Buffer{}
	req.Logs = logs
	act, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err, logs)
	}
	modules := filepath.Join(act.Dir, "node_modules")
	if info, err := os.Stat(modules); err != nil || !info.IsDir() || act.Env["NODE_PATH"] != modules {
		t.Fatalf("empty npm lock did not produce a usable directory: %v", err)
	}
	steps := runner.started()
	if act.Key != recipe.Key || len(steps) != 2 || !slices.Equal(steps[0].Command[1:], []string{"--version"}) ||
		steps[1].Command[1] != "ci" || !slices.Contains(c.Ready(contract.Inventory{}), recipe.Key) {
		t.Fatal("previous worker's build was not replaced by a current npm build")
	}
	if saved, err := os.ReadFile(filepath.Join(legacyDir, markerFile)); err != nil || !bytes.Equal(saved, legacyMarker) {
		t.Fatalf("the old cache used by running attempts changed: %v", err)
	}
}

func TestLockedNPMExtensionDerivesCurrentKey(t *testing.T) {
	old := contract.EnvironmentRecipe{Key: "legacy-key", Backend: "npm", LockFile: "package-lock.json"}
	ext := &contract.Extension{Files: map[string][]byte{
		"package.json":      []byte(`{}`),
		"package-lock.json": []byte(`{"lockfileVersion":3,"packages":{}}`),
	}}
	got := extensionRecipe(old, ext, "cpu")
	if got.Key == old.Key || got.Key != RecipeKey(got) || !strings.HasPrefix(got.Key, npmCachePrefix) {
		t.Fatalf("new launch did not derive the current npm cache key: %q", got.Key)
	}
}

func TestLocklessNPMBuildRemainsReady(t *testing.T) {
	c, _, _ := newCache(t)
	recipe := contract.EnvironmentRecipe{Backend: "npm", Build: []string{"echo", "fixture"}}
	recipe.Key = RecipeKey(recipe)
	dir := c.envDir(recipe.Key)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	oldMarker, _ := json.Marshal(marker{Key: recipe.Key, Backend: "npm"})
	if err := os.WriteFile(filepath.Join(dir, markerFile), oldMarker, 0o600); err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(c.Ready(contract.Inventory{}), recipe.Key) {
		t.Fatal("lockless custom build lost its ready marker")
	}
	if _, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe, CacheOnly: true}); err != nil {
		t.Fatal(err)
	}
}

func TestNPMBuildUsesPixiTools(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fixture uses shell executables")
	}
	bin := t.TempDir()
	t.Setenv("PATH", bin)
	tools := map[string]string{
		"pixi": `#!/bin/sh
set -eu
if [ "$1" = shell-hook ]; then
  printf '{"environment_variables":{"CONDA_PREFIX":"%s","PATH":"%s:%s"}}\n' "$PWD/.pixi/envs/default" "$PWD/.pixi/envs/default/bin" "$PATH"
  exit 0
fi
/bin/mkdir -p .pixi/envs/default/bin
/bin/cp "$0" .pixi/envs/default/bin/npm
/bin/cp "$0" .pixi/envs/default/bin/node
`,
		"npm": "#!/bin/sh\nexit 99\n",
	}
	for name, script := range tools {
		if name == "pixi" {
			script = "#!/bin/sh\n" + `case "${0##*/}" in
node) exit 0 ;;
npm)
  set -eu
  test "$(command -v node)" = "${0%/*}/node"
  node
  /bin/mkdir -p node_modules/.bin
  /bin/cp "$0" node_modules/.bin/node
  /bin/cp "$0" node_modules/.bin/package-tool
  exit 0 ;;
package-tool)
  set -eu
  test "$(command -v node)" = "${0%/node_modules/.bin/package-tool}/.pixi/envs/default/bin/node"
  node
  exit 0 ;;
esac
` + strings.TrimPrefix(script, "#!/bin/sh\n")
		}
		if err := os.WriteFile(filepath.Join(bin, name), []byte(script), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("LD_LIBRARY_PATH", "")
	c, runner, _ := newCache(t)
	req := contract.EnvRequest{Recipe: contract.EnvironmentRecipe{Backend: "npm", LockFile: "app/package-lock.json",
		Files: map[string][]byte{
			"package.json":      []byte(`{}`),
			"package-lock.json": []byte(`{"lockfileVersion":3,"packages":{"":{}}}`),
			"pixi.toml":         []byte("[workspace]"),
			"pixi.lock":         []byte("version: 7\nenvironments: {default: {}}\npackages: []"),
		},
		Build: []string{"package-tool"},
	}}
	act, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	prefix := filepath.Join(act.Dir, ".pixi", "envs", "default")
	steps := runner.started()
	if !slices.ContainsFunc(steps, func(s contract.ProcessSpec) bool { return s.Command[0] == filepath.Join(prefix, "bin", "npm") }) ||
		!slices.Contains(filepath.SplitList(act.Env["PATH"]), filepath.Join(prefix, "bin")) ||
		act.Env["CONDA_PREFIX"] != prefix {
		t.Fatalf("build and job did not use the same Node layer: %+v", act.Env)
	}
	if libs := act.Env["LD_LIBRARY_PATH"]; libs != "" {
		t.Fatalf("a worker without library folders gave the job %q", libs)
	}
}

// A Pixi package may install its tool outside bin/ and put it on PATH with
// an activation script (conda-forge's dotnet-sdk does). Jobs get the
// activation Pixi reports, and an environment built before that was
// recorded is rebuilt rather than reused.
func TestPixiEnvironmentUsesPixiActivation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fixture uses shell executables")
	}
	bin := t.TempDir()
	t.Setenv("PATH", bin+string(os.PathListSeparator)+"/bin")
	pixi := `#!/bin/sh
set -eu
prefix="$(pwd -P)/.pixi/envs/default"
case "$1" in
install)
  /bin/mkdir -p "$prefix/bin" "$prefix/lib/tool"
  printf '#!/bin/sh\necho "tool $TOOL_HOME"\n' > "$prefix/lib/tool/tool"
  /bin/chmod +x "$prefix/lib/tool/tool" ;;
shell-hook)
  echo "WARN activation notice" >&2
  printf '{"environment_variables":{"CONDA_PREFIX":"%s","TOOL_HOME":"%s","TOOL_NOLOGO":"1","PATH":"%s:%s:%s"},"activation_scripts":[]}\n' \
    "$prefix" "$prefix/lib/tool" "$prefix/lib/tool" "$prefix/bin" "$PATH" ;;
*) exit 2 ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "pixi"), []byte(pixi), 0o700); err != nil {
		t.Fatal(err)
	}
	c, _, _ := newCache(t)
	recipe := contract.EnvironmentRecipe{Backend: "pixi", LockFile: "env/pixi.lock", Files: map[string][]byte{
		"pixi.toml": []byte("[workspace]"),
		"pixi.lock": []byte("version: 7\nenvironments: {default: {}}\npackages: []"),
	}}
	recipe.Key = RecipeKey(recipe)
	dir := c.envDir(recipe.Key)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	stale, _ := json.Marshal(marker{Key: recipe.Key, Backend: "pixi",
		Activation: map[string]string{"PATH": ".pixi/envs/default/bin", "CONDA_PREFIX": ".pixi/envs/default"}})
	if err := os.WriteFile(filepath.Join(dir, markerFile), stale, 0o600); err != nil {
		t.Fatal(err)
	}
	// The published tree carries its read-only ACL on macOS, and files
	// created beneath it inherit entries chmod refuses to extend.
	leftover := filepath.Join(dir, ".myce-exit.json")
	if err := os.WriteFile(leftover, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(c.Ready(contract.Inventory{}), recipe.Key) {
		t.Fatal("an environment without Pixi's activation was offered as ready")
	}
	act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe})
	if err != nil {
		t.Fatal(err)
	}
	tool, err := lookPath("tool", act.Env["PATH"])
	if err != nil {
		t.Fatalf("job PATH does not reach the activated tool: %v (%s)", err, act.Env["PATH"])
	}
	cmd := exec.Command(tool)
	for k, v := range act.Env {
		cmd.Env = append(cmd.Env, k+"="+v)
	}
	out, err := cmd.Output()
	if err != nil || strings.TrimSpace(string(out)) != "tool "+filepath.Join(act.Dir, ".pixi", "envs", "default", "lib", "tool") ||
		act.Env["TOOL_NOLOGO"] != "1" || !slices.Contains(c.Ready(contract.Inventory{}), recipe.Key) {
		t.Fatalf("job did not get Pixi's activation: %v %q %+v", err, out, act.Env)
	}
	if exists(leftover) {
		t.Fatal("a stale published environment was rebuilt in place")
	}
}

func TestPixiRejectsPartiallyDecodedActivation(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fixture uses shell executables")
	}
	bin := t.TempDir()
	t.Setenv("PATH", bin+string(os.PathListSeparator)+"/bin")
	pixi := `#!/bin/sh
case "$1" in
install) /bin/mkdir -p .pixi/envs/default/bin ;;
shell-hook) echo '{"environment_variables":{"TOOL_HOME":"valid","PATH":42}}' ;;
*) exit 2 ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "pixi"), []byte(pixi), 0o700); err != nil {
		t.Fatal(err)
	}
	c, _, _ := newCache(t)
	recipe := contract.EnvironmentRecipe{Backend: "pixi", LockFile: "env/pixi.lock", Files: map[string][]byte{
		"pixi.toml": []byte("[workspace]"),
		"pixi.lock": []byte("version: 7\nenvironments: {default: {}}\npackages: []"),
	}}
	recipe.Key = RecipeKey(recipe)
	_, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe})
	if err == nil || !strings.Contains(err.Error(), "pixi shell-hook printed no activation") {
		t.Fatalf("invalid activation should fail the build, got %v", err)
	}
	if slices.Contains(c.Ready(contract.Inventory{}), recipe.Key) {
		t.Fatal("published an environment with an invalid activation")
	}
}

func lookPath(name, path string) (string, error) {
	for _, d := range filepath.SplitList(path) {
		if p := filepath.Join(d, name); exists(p) {
			return p, nil
		}
	}
	return "", exec.ErrNotFound
}

func TestInvalidNPMRecipeReportsAllFindingsBeforeBuild(t *testing.T) {
	c, runner, _ := newCache(t)
	recipe := contract.EnvironmentRecipe{Backend: "npm", LockFile: "app/package-lock.json", Files: map[string][]byte{
		"package.json":      []byte(`{"dependencies":}`),
		"package-lock.json": []byte(`{"lockfileVersion":0,"packages":{"node_modules/fake":null}}`),
		"pixi.lock":         []byte("invalid"),
		"pixi.toml":         []byte("[workspace"),
	}}
	_, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe})
	var typed *contract.CauseError
	if !errors.As(err, &typed) || typed.Cause.LaunchFaultCode() != "job_environment_invalid" || len(runner.started()) != 0 {
		t.Fatalf("build ran or the refusal was not actionable: %v", err)
	}
	for _, finding := range []string{"package.json", "lockfileVersion", "packages entries", "pixi.lock", "pixi.toml"} {
		if !strings.Contains(typed.Cause.Reason, finding) {
			t.Fatalf("missing %s in %s", finding, typed.Cause.Reason)
		}
	}
	recipe.Files["package.json"] = []byte(`{}`)
	recipe.Files["package-lock.json"] = []byte(`{"lockfileVersion":3,"packages":{}}`)
	recipe.Files["pixi.toml"] = []byte("[workspace]")
	for _, lock := range []string{"{}", "version: '7'", "version: 7", "version: 7\nenvironments: []\npackages: {}"} {
		recipe.Files["pixi.lock"] = []byte(lock)
		_, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe})
		if !errors.As(err, &typed) || typed.Cause.LaunchFaultCode() != "job_environment_invalid" ||
			!strings.Contains(typed.Cause.Reason, "pixi.lock") || len(runner.started()) != 0 {
			t.Fatalf("malformed Pixi lock %q reached build or gave an opaque error: %v", lock, err)
		}
	}
	delete(recipe.Files, "pixi.lock")
	delete(recipe.Files, "pixi.toml")
	recipe.Files["package-lock.json"] = []byte(`{"lockfileVersion":4,"packages":{}}`)
	err = contract.ValidationErrors(LockFindings(recipe)...)
	var api *contract.APIError
	if !errors.As(err, &api) || api.Code != contract.BuildDiagnosticLockVersion ||
		!strings.Contains(api.Message, "lockfileVersion 4") || !strings.Contains(api.Message, "up to 3") {
		t.Fatalf("submission did not report the npm lock version: %v", err)
	}
}

func TestPixiBuild(t *testing.T) {
	need(t, "pixi")
	src := t.TempDir()
	platform := map[string]string{"darwin/arm64": "osx-arm64", "darwin/amd64": "osx-64", "linux/amd64": "linux-64", "linux/arm64": "linux-aarch64"}[runtime.GOOS+"/"+runtime.GOARCH]
	os.WriteFile(filepath.Join(src, "pixi.toml"), []byte("[workspace]\nname = \"fixture\"\nchannels = [\"conda-forge\"]\nplatforms = [\""+platform+"\"]\n"+
		"[activation.env]\nFIXTURE_HOME = \"$CONDA_PREFIX/share/fixture\"\n"), 0644)
	run(t, src, "pixi", "lock")
	files := map[string][]byte{}
	for _, n := range []string{"pixi.lock", "pixi.toml"} {
		files[n], _ = os.ReadFile(filepath.Join(src, n))
	}
	c, _, _ := newCache(t)
	logs := &bytes.Buffer{}
	act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: contract.EnvironmentRecipe{Backend: "pixi", LockFile: "pixi.lock", Files: files}, Logs: logs})
	prefix := filepath.Join(act.Dir, ".pixi", "envs", "default")
	if err != nil || act.Env["CONDA_PREFIX"] != prefix || act.Env["FIXTURE_HOME"] != filepath.Join(prefix, "share", "fixture") {
		t.Fatal(err, act.Env, logs)
	}
}

// The fixture extension: a build-only environment and a check that copies
// its input to its output, compared exactly with the bundled baseline.
// attemptEnv is the launching attempt's environment the worker hands a check.
func attemptEnv(t *testing.T, x *contract.Extension) func(contract.Activation) map[string]string {
	root := t.TempDir()
	d := contract.AttemptDirs{Root: root, Work: root, Tmp: root, Checkpoint: root, Scratch: root}
	l := &contract.Launch{Ref: contract.AttemptRef{Job: "job-1", Attempt: 1}, Extension: x, Variant: contract.Variant{Target: x.Variants[0].Target}}
	return func(a contract.Activation) map[string]string {
		return procenv.Attempt(os.Environ(), l, d, a, nil, nil, "m")
	}
}

func fixtureExtension(t *testing.T, check string) *contract.Extension {
	target := contract.ExecutionTarget{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: "fake"}
	x := contract.Extension{Name: "fixture", Version: "1", Purpose: "test", Variants: []contract.ExtensionVariant{{
		Target:       target,
		Environments: map[string]contract.EnvironmentRecipe{"tools": {Build: []string{"sh", "-c", "mkdir -p {root}/bin"}}},
		Execution:    contract.ExecutionSpec{Main: contract.ExecutionMember{Command: []string{"true"}, Environment: "tools"}},
		Check:        []string{"sh", "{extension}/check.sh"},
		Baselines:    map[string]contract.ExtensionBaseline{"extension:fixture": {Input: "in.txt", Output: "out.txt", Measure: "exact", Native: "n", Variation: "v"}},
	}}}
	yamlDoc := "name: fixture\nversion: \"1\"\npurpose: test\nvariants:\n  - target: {os: " + runtime.GOOS + ", arch: " + runtime.GOARCH + ", platform: fake}\n" +
		"    environments: {tools: {build: [sh, -c, 'mkdir -p {root}/bin']}}\n    needs: {memory_gb: 0}\n" +
		"    execution: {main: {command: [\"true\"], environment: tools}}\n    check: [sh, '{extension}/check.sh']\n" +
		"    baselines: {'extension:fixture': {input: in.txt, output: out.txt, measure: exact, native: n, variation: v}}\n"
	x.Files = map[string][]byte{"extension.yaml": []byte(yamlDoc), "check.sh": []byte(check), "in.txt": []byte("same\n"), "out.txt": []byte("same\n")}
	registered, err := Register(x)
	if err != nil {
		t.Fatal(err)
	}
	return &registered
}

// #2832: qualification is derived. A passed check counts only on devices
// whose fingerprints match; a driver change or an eviction turns it back
// into preparation, which the next Prepare does by itself. The check holds
// only its own card.
func TestQualificationIsDerivedAndRequalifies(t *testing.T) {
	t.Setenv("MYCE_TOKEN", "fleet-secret")
	x := fixtureExtension(t, `test -z "${MYCE_TOKEN:-}" && test "$MYCE_JOB_ID" = job-1 && cp "$MYCE_CHECK_INPUT" "$MYCE_CHECK_OUTPUT"`)
	v := x.Variants[0]
	c, r, _ := newCache(t)
	card := contract.Device{ID: "fake:1", Identity: "pci-b", Platform: "fake", Fingerprint: "driver-a"}
	inv := contract.Inventory{Devices: []contract.Device{{ID: "fake:0", Platform: "fake", Fingerprint: "driver-a"}, card}}
	req := contract.EnvRequest{Recipe: v.Environments["tools"], Target: v.Target, Extension: x, Check: true, Devices: []contract.Device{card},
		JobEnv: attemptEnv(t, x), QualificationRoot: filepath.Join(t.TempDir(), "qualification")}
	checks := func() int {
		n := 0
		for _, s := range r.started() {
			check := s.Command[0] == "sh" && strings.HasSuffix(s.Command[len(s.Command)-1], "check.sh")
			if s.Check != check {
				t.Fatalf("%q is a check: %t", s.Command, s.Check) // only a check is watched for hanging
			}
			if check {
				if s.Record == nil || s.Dirs.Root != req.QualificationRoot {
					t.Fatal("check omitted its attempt-local custody journal")
				}
				if len(s.Devices) != 1 || s.Devices[0].ID != "fake:1" {
					t.Fatalf("check bound %v, want only its card", s.Devices)
				}
				n++
			}
		}
		return n
	}
	base := contract.ReadyKey(contract.Variant{Target: v.Target, Cards: 1, Extension: x.Digest})
	qualified := base + "/fake:1"
	req.Check = false // A stale host-wide warm hint must never skip the card check.
	if _, err := c.Prepare(t.Context(), req); err != nil || checks() != 1 {
		t.Fatalf("first prepare: %v, %d checks", err, checks())
	}
	if !slices.Contains(c.Ready(inv), qualified) {
		t.Fatalf("not qualified: %v", c.Ready(inv))
	}
	if slices.Contains(c.Ready(inv), base) {
		t.Fatal("one card qualified the entire host")
	}
	inv.Devices[1].Identity = "pci-c"
	if slices.Contains(c.Ready(inv), qualified) || QualifiedExtensions(c.root, "fake", card.ID, inv)[x.Digest] {
		t.Fatal("another physical card inherited a check at the same ordinal")
	}
	inv.Devices[1] = card
	if _, err := c.Prepare(t.Context(), req); err != nil || checks() != 1 {
		t.Fatalf("a qualified variant was checked again: %v", err)
	}
	withoutCheck := req
	withoutCheck.Recheck = true
	missing := *x
	missing.Variants = slices.Clone(x.Variants)
	missing.Variants[0].Check = nil
	withoutCheck.Extension = &missing
	if err := c.qualify(t.Context(), c, withoutCheck, contract.Activation{}, io.Discard); err == nil {
		t.Fatal("explicit check passed without a qualification command")
	}
	// An extension check job (Recheck) runs the check again all the same.
	recheck := req
	recheck.Recheck = true
	if _, err := c.Prepare(t.Context(), recheck); err != nil || checks() != 2 {
		t.Fatalf("an explicit check did not run again: %v %d", err, checks())
	}
	// The driver changes: the old check no longer counts; Prepare rechecks.
	inv.Devices[1].Fingerprint = "driver-b"
	if slices.Contains(c.Ready(inv), qualified) {
		t.Fatal("qualification survived a fingerprint change")
	}
	logs := &bytes.Buffer{}
	req.Devices, req.Logs = []contract.Device{inv.Devices[1]}, logs
	if _, err := c.Prepare(t.Context(), req); err != nil || checks() != 3 || !strings.Contains(logs.String(), "fingerprint changed on fake:1") {
		t.Fatalf("no automatic requalification: %v %d %q", err, checks(), logs)
	}
	if !slices.Contains(c.Ready(inv), qualified) {
		t.Fatal("requalified variant not ready")
	}
	// Eviction takes the check with the environment.
	key := RecipeKey(withExtensionFiles(v.Environments["tools"], x))
	for range 4 {
		c.Release(key)
	}
	if err := c.Remove(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if ready := c.Ready(inv); slices.Contains(ready, qualified) || slices.Contains(ready, key) {
		t.Fatalf("evicted environment still ready: %v", ready)
	}
	if _, err := c.Prepare(t.Context(), req); err != nil || checks() != 4 {
		t.Fatalf("eviction did not lead to rebuild and recheck: %v", err)
	}
}

func TestExtensionSetupStopsWaitingOnCancellation(t *testing.T) {
	c, _, _ := newCache(t)
	target := contract.ExecutionTarget{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: "fake"}
	x := contract.Extension{Digest: "fixture", Variants: []contract.ExtensionVariant{{Target: target, Setup: []string{"true"}}}}
	act := contract.Activation{Key: "fixture", Dir: t.TempDir()}
	synctest.Test(t, func(t *testing.T) {
		unlock := c.lockKey(act.Key)
		defer unlock()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- c.setup(ctx, contract.EnvRequest{Target: target, Extension: &x}, act, io.Discard) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("setup returned %v, want cancellation", err)
			}
		default:
			t.Error("setup still waits for the first holder")
		}
	})
}

// Found live at the v7 re-cutover: r6.77 ran a variant's setup once per
// extension cache and ran its check as the variant's execution, with the
// main env ({cache} and {extension} filled) and the sidecars. A renderer's
// check needs the font root its setup fills; a naming check needs its sidecar.
func TestCheckRunsAsTheVariantsExecutionAfterSetup(t *testing.T) {
	target := contract.ExecutionTarget{OS: runtime.GOOS, Arch: runtime.GOARCH, Platform: "fake"}
	yamlDoc := "name: fixture\nversion: \"1\"\npurpose: test\nvariants:\n  - target: {os: " + runtime.GOOS + ", arch: " + runtime.GOARCH + ", platform: fake}\n" +
		"    environments: {tools: {build: [sh, -c, 'mkdir -p {root}/bin']}, support: {build: [sh, -c, 'mkdir -p {root}/support']}}\n    needs: {memory_gb: 0}\n" +
		"    setup: [sh, '{extension}/setup.sh', '{cache}']\n" +
		"    execution:\n      main: {command: [\"true\"], environment: tools, env: {FONT_ROOT: '{cache}/fonts', HELPER: '{sidecars.helper.url}'}}\n" +
		"      sidecars: [{name: helper, environment: support, command: [sleep, '1'], port: 0}]\n" +
		"    check: [sh, '{extension}/check.sh']\n" +
		"    baselines: {'extension:fixture': {input: in.txt, output: out.txt, measure: exact, native: n, variation: v}}\n"
	x, err := Register(contract.Extension{Files: map[string][]byte{"extension.yaml": []byte(yamlDoc),
		"setup.sh": []byte(`mkdir -p "$1/fonts" && echo run >> "$1/setup-runs"`),
		"check.sh": []byte(`test -d "$FONT_ROOT" && test "$FONT_ROOT" = "$MYCE_EXTENSION_CACHE/fonts" && test "$HELPER" = "{sidecars.helper.url}" && cp "$MYCE_CHECK_INPUT" "$MYCE_CHECK_OUTPUT"`),
		"in.txt":   []byte("same\n"), "out.txt": []byte("same\n")}})
	if err != nil {
		t.Fatal(err)
	}
	v := x.Variants[0]
	c, r, _ := newCache(t)
	req := contract.EnvRequest{Recipe: v.Environments["tools"], Target: target, Extension: &x, Check: true, Recheck: true, JobEnv: attemptEnv(t, &x)}
	logs := &bytes.Buffer{}
	req.Logs = logs
	act, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err, logs)
	}
	second, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err, logs)
	}
	if len(act.HeldKeys) != 2 || act.HeldKeys[0] != act.Key || !slices.Equal(act.HeldKeys, second.HeldKeys) {
		t.Fatalf("main and sidecar cache holds: %v and %v", act.HeldKeys, second.HeldKeys)
	}
	sidecar := act.HeldKeys[1]
	c.Release(act.HeldKeys...)
	if err := c.Remove(t.Context(), sidecar); err == nil {
		t.Fatal("evicted the sidecar environment still held by the second launch")
	}
	c.Release(second.HeldKeys...)
	if err := c.Remove(t.Context(), sidecar); err != nil {
		t.Fatal(err)
	}
	cache := act.Env[contract.EnvExtensionCache]
	if b, _ := os.ReadFile(filepath.Join(cache, "setup-runs")); string(b) != "run\n" || !strings.HasPrefix(cache, act.Dir) {
		t.Fatalf("setup runs %q in cache %s", b, cache)
	}
	checks := 0
	for _, s := range r.started() {
		if strings.HasSuffix(s.Command[len(s.Command)-1], "check.sh") {
			checks++
			if len(s.Sidecars) != 1 || s.Sidecars[0].Name != "helper" {
				t.Fatalf("check started without the variant's sidecars: %v", s.Sidecars)
			}
		}
	}
	if checks != 2 {
		t.Fatalf("%d checks, want 2", checks)
	}
}

func TestNativeToolsWithoutInstallation(t *testing.T) {
	x := fixtureExtension(t, `cp "$MYCE_CHECK_INPUT" "$MYCE_CHECK_OUTPUT"`)
	c, runner, _ := newCache(t)
	v := x.Variants[0]
	req := contract.EnvRequest{Target: v.Target, Extension: x, JobEnv: attemptEnv(t, x)}
	if _, err := c.Prepare(t.Context(), req); err == nil {
		t.Fatal("missing named environment treated as native tools")
	}
	// An installed tool or a bundled script needs no package manager.
	x.Variants[0].Execution.Main.Environment = ""
	x.Variants[0].Environments = nil
	var first string
	for i := range 3 {
		if i == 2 {
			x.Digest = "changed"
		}
		act, err := c.Prepare(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		c.Release(act.Key)
		if i == 0 {
			first = act.Key
		}
		if act.Key == "" || (act.Key == first) != (i < 2) || act.Env[contract.EnvExtensionCache] == "" {
			t.Fatalf("extension cache lost its identity: %+v", act)
		}
	}
	if cmd := runner.started(); len(cmd) != 2 || len(cmd[0].Command) != 2 || !strings.HasSuffix(cmd[0].Command[1], "check.sh") {
		t.Fatalf("expected one check per digest and no install: %v", cmd)
	}
}

func TestNumericBaseline(t *testing.T) {
	for _, c := range []struct {
		actual, expected string
		abs, rel         float64
		pass             bool
	}{
		{"[null]", "[0]", 0, 0, false},
		{"[0]", "[null]", 0, 0, false},
		{`["0"]`, "[0]", 1, 1, false},
		{"[1,2]", "[1]", 0, 0, false},
		{"[]", "[]", 0, 0, false},
		{"[0] []", "[0]", 0, 0, false},
		{"[1e-999999999]", "[0]", 0, 0, false},
		{"[9007199254740993]", "[9007199254740992]", 0, 0, false},
		{"[1.7e308]", "[-1.7e308]", 0, 1.5, false},
		{"[1.7e308]", "[-1.7e308]", 0, 2, true},
		{"[1,-0,3e-1]", "[1.0,0,0.3]", 0, 0, true},
		{"[-100.11]", "[-100]", 0.01, 0.001, true},
		{"[-100.110000000000001]", "[-100]", 0.01, 0.001, false},
	} {
		b := contract.ExtensionBaseline{Measure: "numeric", Absolute: c.abs, Relative: c.rel}
		if err := compareOutput([]byte(c.actual), []byte(c.expected), b); (err == nil) != c.pass {
			t.Errorf("compare %+v: %v", c, err)
		}
	}
}

func TestQualificationRechecksOldPass(t *testing.T) {
	x := fixtureExtension(t, `echo "$NUMBERS" > "$MYCE_CHECK_OUTPUT"`)
	yaml := bytes.Replace(x.Files["extension.yaml"], []byte("platform: fake"), []byte("platform: cpu"), 1)
	x.Files["extension.yaml"] = bytes.Replace(yaml, []byte("measure: exact"), []byte("measure: numeric"), 1)
	x.Files["out.txt"] = []byte("[0]")
	ext, err := Register(*x)
	if err != nil {
		t.Fatal(err)
	}
	v := ext.Variants[0]
	c, _, _ := newCache(t)
	env := attemptEnv(t, &ext)
	numbers := "[0.0]"
	req := contract.EnvRequest{Recipe: v.Environments["tools"], Target: v.Target, Extension: &ext, Check: true,
		JobEnv: func(a contract.Activation) map[string]string {
			e := env(a)
			e["NUMBERS"] = numbers
			return e
		}}
	pass, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	c.Release(pass.Key)
	ready := func() bool { return QualifiedExtensions(c.root, "cpu", "", contract.Inventory{})[ext.Digest] }
	numbers, req.Check = "[null]", false // a warm launch must verify its own receipt
	if _, err = c.Prepare(t.Context(), req); err != nil || !ready() {
		t.Fatalf("current pass not reused: %v", err)
	}
	c.Release(pass.Key)
	// Old receipts did not record the comparison revision.
	key := contract.VariantKey(contract.Variant{Target: v.Target})
	devices := map[string]string{}
	earlier := check{Extension: ext.Digest, Variant: key, Devices: devices, At: time.Now()}
	old, _ := json.Marshal(earlier)
	file := filepath.Join(pass.Dir, ".myce-checks", earlier.id()+".json")
	if err = os.WriteFile(file, old, 0600); err != nil {
		t.Fatal(err)
	}
	if ready() {
		t.Error("old pass advertised as qualified")
	}
	if _, err = c.Prepare(t.Context(), req); !errors.Is(err, ErrQualification) || ready() {
		t.Fatalf("accepted null as zero after upgrade: %v", err)
	}
}

func TestFailedCheckDoesNotQualify(t *testing.T) {
	x := fixtureExtension(t, `echo different > "$MYCE_CHECK_OUTPUT"`)
	v := x.Variants[0]
	c, _, _ := newCache(t)
	req := contract.EnvRequest{Recipe: v.Environments["tools"], Target: v.Target, Extension: x, Check: true, JobEnv: attemptEnv(t, x)}
	_, err := c.Prepare(t.Context(), req)
	if !errors.Is(err, ErrQualification) || !strings.Contains(err.Error(), "differs from native baseline") {
		t.Fatalf("failed check: %v", err)
	}
	if _, err := c.Prepare(t.Context(), req); !errors.Is(err, ErrQualification) || !strings.Contains(err.Error(), "failed on this machine") {
		t.Fatalf("genuine failure was not cached: %v", err)
	}
	if slices.ContainsFunc(c.Ready(contract.Inventory{}), func(k string) bool { return strings.HasPrefix(k, "qualified:") }) {
		t.Fatal("failed check qualified")
	}
}

// An extension check runs under its own project, so its pass was kept with an
// image the live project never uses, and the first live job checked again.
func TestPassCountsForEveryProjectsImage(t *testing.T) {
	x := fixtureExtension(t, `cp "$MYCE_CHECK_INPUT" "$MYCE_CHECK_OUTPUT"`)
	c, runner, _ := newCache(t)
	c.project = newCacheAt(ProjectWheelCache(c.root), nil, c.run, c.clock)
	card := contract.Device{ID: "fake:0", Identity: "left", Platform: "fake"}
	qualify := func(project string, change func(*contract.EnvRequest)) (string, int) {
		t.Helper()
		recipe := contract.EnvironmentRecipe{Platform: "fake", LockFile: "requirements.txt", Python: "3.12", Files: map[string][]byte{
			"requirements.txt": []byte("docopt @ git+https://github.com/docopt/docopt@" + strings.Repeat("a", 40) + "\n")}}
		selectIsolatedRecipe(&recipe, project)
		recipe = recipe.SelectImage()
		if !recipe.IsolatedImage() {
			t.Fatal("the recipe has no image")
		}
		req := contract.EnvRequest{Recipe: recipe, Target: x.Variants[0].Target, Extension: x, Devices: []contract.Device{card},
			JobEnv: attemptEnv(t, x), ExtensionCache: t.TempDir()}
		if change != nil {
			change(&req)
		}
		before := len(runner.started())
		act := contract.Activation{Key: recipe.ImageKey, Dir: t.TempDir(), Env: map[string]string{}}
		if err := c.qualify(t.Context(), c, req, act, io.Discard); err != nil {
			t.Fatal(err)
		}
		return filepath.Join(c.project.root, imageChecksDir, recipe.ImageKey), len(runner.started()) - before
	}
	checked, runs := qualify(contract.ExtensionCheckProject, nil)
	if runs != 1 {
		t.Fatalf("first check ran %d times", runs)
	}
	live, runs := qualify("live", nil)
	if live == checked || runs != 0 {
		t.Fatalf("the live project checked %d times after a pass", runs)
	}
	for _, checks := range []string{checked, live} {
		image := filepath.Base(checks)
		if err := os.MkdirAll(c.project.envDir(image), 0700); err != nil {
			t.Fatal(err)
		}
		if err := c.project.Remove(t.Context(), image); err != nil {
			t.Fatal(err)
		}
	}
	if _, runs = qualify("live", nil); runs != 0 {
		t.Fatal("the pass went with the evicted images")
	}
	if _, runs = qualify("live", func(r *contract.EnvRequest) { r.Recheck = true }); runs != 1 {
		t.Fatal("an explicit check reused a pass")
	}
	other := card
	other.Identity = "right"
	if _, runs = qualify("live", func(r *contract.EnvRequest) { r.Devices = []contract.Device{other} }); runs != 1 {
		t.Fatal("another card inherited the pass")
	}
}

// A second activation can fail the automatic check while the explicit
// check's original environment still has its own pass.
func TestQualificationAcrossActivations(t *testing.T) {
	x := fixtureExtension(t, `test -z "$FAIL_CHECK" && cp "$MYCE_CHECK_INPUT" "$MYCE_CHECK_OUTPUT"`)
	v := x.Variants[0]
	c, runner, _ := newCache(t)
	card := contract.Device{ID: "fake:0", Identity: "left", Platform: "fake"}
	peer := contract.Device{ID: "fake:1", Identity: "right", Platform: "fake"}
	inv := contract.Inventory{Devices: []contract.Device{card, peer}}
	req := contract.EnvRequest{Recipe: v.Environments["tools"], Target: v.Target, Extension: x, JobEnv: attemptEnv(t, x)}
	for _, d := range []contract.Device{peer, card} {
		req.Devices = []contract.Device{d}
		act, err := c.Prepare(t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		c.Release(act.Key)
	}
	other := req
	other.JobEnv = func(act contract.Activation) map[string]string {
		env := req.JobEnv(act)
		env["FAIL_CHECK"] = "1"
		return env
	}
	other.PrivateRoot = t.TempDir()
	if _, err := c.Prepare(t.Context(), other); !errors.Is(err, ErrQualification) {
		t.Fatalf("private check: %v", err)
	}
	variant := contract.Variant{Extension: x.Digest, Target: v.Target, Cards: 1}
	base := contract.ReadyKey(variant)
	verify := func(pass bool) {
		t.Helper()
		ready := c.Ready(inv)
		if slices.Contains(ready, base) != pass || slices.Contains(ready, base+"/"+card.ID) != pass ||
			slices.Contains(ready, contract.FailedKey(variant)+"/"+card.ID) == pass ||
			!slices.Contains(ready, base+"/"+peer.ID) || QualifiedExtensions(c.root, "fake", card.ID, inv)[x.Digest] != pass {
			t.Fatalf("want first card pass=%t and healthy sibling, got %v", pass, ready)
		}
	}
	verify(false)
	// A fresh cache object must reach the same decision after restart.
	c = New(c.root, nil, runner).(*Cache)
	verify(false)
	if _, err := c.Prepare(t.Context(), req); !errors.Is(err, ErrQualification) {
		t.Fatalf("old cache bypassed failed check: %v", err)
	}
	private := req
	private.PrivateRoot = t.TempDir()
	if _, err := c.Prepare(t.Context(), private); !errors.Is(err, ErrQualification) {
		t.Fatalf("private cache bypassed failed check: %v", err)
	}
	recheck := req
	recheck.Recheck = true
	c.run = refusedCheck{Runner: runner, err: contract.ErrLaunchRAM}
	if _, err := c.Prepare(t.Context(), recheck); !errors.Is(err, contract.ErrLaunchRAM) {
		t.Fatalf("expected RAM refusal: %v", err)
	}
	verify(false)
	c.run = runner
	recheck.PrivateRoot = t.TempDir()
	if _, err := c.Prepare(t.Context(), recheck); err != nil {
		t.Fatal(err)
	}
	// The private pass clears the failure. The refused host recheck
	// removed its own pass, so that activation must check again.
	ready := c.Ready(inv)
	if slices.Contains(ready, contract.FailedKey(variant)+"/"+card.ID) || slices.Contains(ready, base+"/"+card.ID) {
		t.Fatalf("private pass should leave host unchecked: %v", ready)
	}
	act, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	c.Release(act.Key)
	verify(true)
	other.AttemptOnly = true
	other.PrivateRoot = t.TempDir()
	if _, err := c.Prepare(t.Context(), other); !errors.Is(err, ErrQualification) {
		t.Fatalf("attempt-only check: %v", err)
	}
	verify(true)

	if err := os.RemoveAll(other.PrivateRoot); err != nil {
		t.Fatal(err)
	}
	wantFailure := contract.FailedKey(variant) + "/" + card.ID
	if got := c.AttemptFailures(inv); !slices.Equal(got, []string{wantFailure}) {
		t.Fatalf("after attempt cleanup: %v", got)
	}
	replacement := card
	replacement.Identity = "replacement"
	if got := c.AttemptFailures(contract.Inventory{Devices: []contract.Device{replacement}}); len(got) != 0 {
		t.Fatalf("replacement inherited a failure: %v", got)
	}
	if got := New(c.root, nil, runner).AttemptFailures(inv); len(got) != 0 {
		t.Fatalf("attempt-only failure survived worker restart: %v", got)
	}
	retry := req
	retry.AttemptOnly, retry.PrivateRoot = true, t.TempDir()
	if _, err := c.Prepare(t.Context(), retry); !errors.Is(err, ErrQualification) {
		t.Fatalf("stale offer bypassed failure: %v", err)
	}
	retry.Recheck, retry.PrivateRoot = true, t.TempDir()
	if _, err := c.Prepare(t.Context(), retry); err != nil {
		t.Fatal(err)
	}
	if got := c.AttemptFailures(inv); len(got) != 0 {
		t.Fatalf("successful recheck left a failure: %v", got)
	}
	// A successful explicit check allows the next job to check for itself.
	other.PrivateRoot = t.TempDir()
	if _, err := c.Prepare(t.Context(), other); !errors.Is(err, ErrQualification) {
		t.Fatalf("attempt reused another attempt's pass: %v", err)
	}
	verify(true)

	other.Devices, other.PrivateRoot = []contract.Device{peer, card}, t.TempDir()
	if _, err := c.Prepare(t.Context(), other); !errors.Is(err, ErrQualification) {
		t.Fatalf("collective check: %v", err)
	}
	collective := variant
	collective.Cards = 2
	wantPair := contract.FailedKey(collective) + `/["fake:0","fake:1"]`
	if got := c.AttemptFailures(inv); !slices.Equal(got, []string{wantFailure, wantPair}) {
		t.Fatalf("single and collective failures: %v", got)
	}

	// Concurrent first uses of another activation share a single verdict.
	before := len(runner.started())
	activation := contract.Activation{Dir: t.TempDir()}
	done := make(chan error, 2)
	for range 2 {
		go func() { done <- c.qualify(t.Context(), c, req, activation, io.Discard) }()
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	if calls := len(runner.started()) - before; calls != 1 {
		t.Fatalf("ran %d checks for one activation", calls)
	}
}

type refusedCheck struct {
	contract.Runner
	err  error
	exit *contract.Exit // the check starts and ends like this instead
}

func (r refusedCheck) Start(ctx context.Context, spec contract.ProcessSpec) (contract.Process, error) {
	if spec.Env[contract.EnvCheckOutput] != "" {
		if r.exit == nil {
			return nil, r.err
		}
		p := &execProcess{ref: spec.Ref, done: make(chan contract.Exit, 1)}
		p.done <- *r.exit
		return p, nil
	}
	return r.Runner.Start(ctx, spec)
}

// A check the machine refused or ended says nothing about the extension there.
func TestQualificationRecoversAfterHostFailure(t *testing.T) {
	cause := func(code string) contract.Cause { return contract.Cause{Class: "host", Code: code} }
	refused := func(code string) refusedCheck { return refusedCheck{err: &contract.CauseError{Cause: cause(code)}} }
	ended := func(code string) refusedCheck {
		c := cause(code)
		return refusedCheck{exit: &contract.Exit{Code: -1, Signaled: true, Cause: &c}}
	}
	for code, fail := range map[string]refusedCheck{
		contract.CauseDiskHeadroom:    refused(contract.CauseDiskHeadroom),
		contract.CauseMemoryHeadroom:  refused(contract.CauseMemoryHeadroom),
		contract.CauseContactLost:     refused(contract.CauseContactLost),
		contract.CauseProcessCapacity: refused(contract.CauseProcessCapacity),
		contract.CauseGPUServerLost:   ended(contract.CauseGPUServerLost),
		contract.CauseExitUnknown:     ended(contract.CauseExitUnknown),
		"":                            {err: contract.ErrPublicViewUnavailable},
	} {
		t.Run(code, func(t *testing.T) {
			x := fixtureExtension(t, `cp "$MYCE_CHECK_INPUT" "$MYCE_CHECK_OUTPUT"`)
			v := x.Variants[0]
			c, runner, _ := newCache(t)
			req := contract.EnvRequest{Recipe: v.Environments["tools"], Target: v.Target, Extension: x, Check: true, JobEnv: attemptEnv(t, x)}
			fail.Runner = runner
			c.run = fail
			_, err := c.Prepare(t.Context(), req)
			var host *contract.CauseError
			if known := errors.As(err, &host) && host.Cause.Class == "host" && host.Cause.Code == code; errors.Is(err, ErrQualification) ||
				!known && (code != "" || !errors.Is(err, fail.err)) {
				t.Errorf("the check's failure became a verdict or lost its cause: %v", err)
			}
			if host != nil && preparationHeadroom(err) == nil && host.Cause.Operation != "qualification" {
				t.Errorf("qualification refusal was reported as %q", host.Cause.Operation)
			}
			c.run = runner
			act, err := c.Prepare(t.Context(), req)
			if err != nil {
				t.Fatalf("the failure kept the extension off this machine: %v", err)
			}
			c.Release(act.HeldKeys...)
		})
	}
}

// r6.77 extension digests are the SHA-256 of the files' JSON: an extension
// registered before the cutover keeps its digest.
func TestRegisterKeepsR677Digest(t *testing.T) {
	var golden map[string]struct {
		Digest string `json:"extension_digest"`
	}
	b, err := os.ReadFile("../author/testdata/golden/r677.json")
	if err == nil {
		err = json.Unmarshal(b, &golden)
	}
	if err != nil {
		t.Fatal(err)
	}
	dir := "../author/testdata/golden/projects/http-stage/examples/extensions/http-stage"
	files := map[string][]byte{}
	entries, _ := os.ReadDir(dir)
	for _, e := range entries {
		files[e.Name()], _ = os.ReadFile(filepath.Join(dir, e.Name()))
	}
	x, err := Register(contract.Extension{Files: files})
	if err != nil {
		t.Fatal(err)
	}
	if want := golden["extension/http-stage"].Digest; x.Digest != want || want == "" {
		t.Fatalf("digest %s, r6.77 %s", x.Digest, want)
	}
	if r := x.Variants[0].Environments["app"]; r.Key == "" || r.Files["requirements.txt"] == nil || r.Platform != "fake" {
		t.Fatalf("recipe not snapshotted: %+v", r)
	}
	delete(files, "output.json")
	if _, err := Register(contract.Extension{Files: files}); err == nil {
		t.Fatal("registered an extension whose native output is not bundled")
	}
}

// The lock was generated by uv 0.9.27. Earlier uv releases decode each
// exclude-newer-package value as a timestamp string, not a table.
func TestOrdinaryBuildReportsNewerUVLock(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fake installer uses sh")
	}
	files := map[string][]byte{}
	for _, name := range []string{"uv.lock", "pyproject.toml"} {
		data, err := os.ReadFile(filepath.Join("testdata", "uv-locks", "rolling", name))
		if err != nil {
			t.Fatal(err)
		}
		files[name] = data
	}
	for _, tc := range []struct {
		distribution string
		steps        int
		background   uint64
	}{
		{distribution: "uv", steps: 1},
		{distribution: "uv-fixture", steps: 2, background: 1 << 30},
	} {
		t.Run(tc.distribution, func(t *testing.T) {
			bin := t.TempDir()
			uv := filepath.Join(bin, "uv")
			script := "#!/bin/sh\n" +
				"if [ \"$1\" = --version ]; then echo '" + tc.distribution + " 0.9.14'; exit; fi\n" +
				"printf '%s\\n' 'error: Failed to parse `uv.lock`' 'invalid type: map, expected a timestamp string' 'private-installer-text' >&2\n" +
				"exit 2\n"
			if err := os.WriteFile(uv, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			cache, runner, _ := newCache(t)
			var logs bytes.Buffer
			_, err := cache.Prepare(t.Context(), contract.EnvRequest{Logs: &logs, BackgroundRAM: tc.background, Recipe: contract.EnvironmentRecipe{
				Backend: "uv", LockFile: "uv.lock", Python: "3.12", Files: files,
			}})
			var cause *contract.CauseError
			if !errors.As(err, &cause) || cause.Cause.DetailCode != contract.BuildDiagnosticLockVersion ||
				!strings.Contains(cause.Cause.Reason, "0.9.14") || !strings.Contains(cause.Cause.Reason, "0.9.17") ||
				strings.Contains(logs.String(), "private-installer-text") {
				t.Fatalf("preparation error %v, cause %+v, logs %q", err, cause, logs.String())
			}
			if steps := runner.started(); len(steps) != tc.steps || !slices.Equal(steps[0].Command, []string{uv, "--version"}) {
				t.Fatalf("unexpected preflight steps: %v", steps)
			} else if tc.background == 0 && steps[0].Env["UV_LOCK_TIMEOUT"] != "" {
				t.Fatal("foreground installer inherited the prewarm lock timeout")
			}
		})
	}
}

func TestSlowInstallerVersionPreservesLockFinding(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		runner := &stepRunner{install: func(spec contract.ProcessSpec) error {
			time.Sleep(5 * time.Second)
			_, err := io.WriteString(spec.Logs, "uv 0.9.14\n")
			return err
		}}
		cache := newCacheAt(dir, nil, runner, contract.SystemClock{})
		lock := installerLock{tool: "uv", filename: "uv.lock", format: 1, rollingCutoffs: true}
		_, err := cache.preflightInstaller(t.Context(), "uv", dir, nil, contract.EnvRequest{}, lock)
		var finding *contract.CauseError
		if !errors.As(err, &finding) || finding.Cause.DetailCode != contract.BuildDiagnosticLockVersion ||
			!strings.Contains(finding.Cause.Reason, "0.9.14") {
			t.Fatalf("slow installer version lost the lock finding: %v", err)
		}
	})
}

func TestPackageManagerLockPreflight(t *testing.T) {
	for _, tc := range []struct {
		tool, version, lock, data, want string
	}{
		{"pixi", pinnedPixiVersion, "pixi.lock", "version: 99", "pixi.lock format 99"},
		{"npm", "6.14.18", "package-lock.json", `{"lockfileVersion":3,"packages":{"":{},"node_modules/fixture":{}}}`, "format 3 requires npm 7"},
		{"npm", "6.14.18", "package-lock.json", `{"lockfileVersion":3,"packages":{"node_modules/fixture-dependency":{"version":"1.0.0"}}}`, "format 3 requires npm 7"},
		{"npm", "7.0.0", "package-lock.json", `{"lockfileVersion":3,"packages":{"node_modules/fixture-dependency":{"version":"1.0.0"}}}`, ""},
		{"npm", "6.14.18", "package-lock.json", `{"lockfileVersion":2,"packages":{"":{},"node_modules/fixture":{}},"dependencies":{"fixture":{}}}`, ""},
	} {
		t.Run(tc.tool+"/"+tc.lock+"/"+tc.want, func(t *testing.T) {
			recipe := contract.EnvironmentRecipe{Files: map[string][]byte{tc.lock: []byte(tc.data)}}
			lock := readInstallerLock(recipe, tc.tool)
			err := lock.preflight(tc.version)
			if tc.want == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			var failure *contract.CauseError
			if !errors.As(err, &failure) || failure.Cause.DetailCode != contract.BuildDiagnosticLockVersion ||
				!strings.Contains(failure.Cause.Reason, tc.want) || !strings.Contains(failure.Cause.Reason, tc.version) {
				t.Fatalf("preflight failed to report the lock version: %+v, %v", failure, err)
			}
		})
	}
}

func TestOrdinaryBuildReportsSemanticUVLockRejection(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("fake installer uses sh")
	}
	const output = "error: Failed to parse `uv.lock`\n  Caused by: TOML parse error at line 4, column 11\n  |\n4 | package = true\n  |           ^^^^\ninvalid type: boolean `true`, expected a sequence\n"
	bin := t.TempDir()
	mustWrite(t, filepath.Join(bin, "uv"), []byte("#!/bin/sh\ncat >&2 <<'EOF'\n"+output+"EOF\nexit 2\n"), 0700)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	cache, runner, _ := newCache(t)
	recipe := contract.EnvironmentRecipe{Backend: "uv", LockFile: "uv.lock", Python: "3.12", Files: map[string][]byte{
		"uv.lock":        []byte("version = 1\nrevision = 3\nrequires-python = \">=3.9\"\npackage = true\n"),
		"pyproject.toml": []byte("[project]\nname = \"fixture\"\nversion = \"1.0\"\nrequires-python = \">=3.9\"\n"),
	}}
	_, err := cache.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe, BackgroundRAM: 1 << 30})
	var typed *contract.CauseError
	if !errors.As(err, &typed) || typed.Cause.LaunchFaultCode() != "job_environment_invalid" ||
		typed.Cause.Reason != "uv rejected the contents of uv.lock at line 4, column 11; regenerate the lock" ||
		len(runner.started()) != 1 {
		t.Fatalf("semantic rejection did not settle the install once: %v (%+v)", err, typed)
	}
	if _, tail := InstallerEvidence(err); tail != output {
		t.Fatalf("lost private installer evidence: %q", tail)
	}
}

func TestNPM6LockRejectionDiagnostic(t *testing.T) {
	lock := readInstallerLock(contract.EnvironmentRecipe{Files: map[string][]byte{
		"package-lock.json": []byte(`{"lockfileVersion":3,"packages":{"node_modules/fixture-dependency":{"version":"1.0.0"}}}`),
	}}, "npm")
	for _, output := range []string{
		"npm ERR! Cannot read properties of undefined (reading 'fixture-dependency')\n",
		"npm ERR! Cannot read property 'fixture-dependency' of undefined\n",
	} {
		if got := installerDiagnostic([]byte(output), lock, func() string { return "6.14.18" }); got != contract.BuildDiagnosticLockVersion {
			t.Errorf("npm 6 output %q classified as %s", output, got)
		}
		if got := installerDiagnostic([]byte(output), lock, func() string { return "7.0.0" }); got != contract.BuildDiagnosticInstaller {
			t.Errorf("npm 7 output %q classified as %s", output, got)
		}
	}
}

type fakeDiskReservation struct{}

func (fakeDiskReservation) Finish() {}

func (fakeDiskReservation) Allocate(_ string, _ uint64, allocate func() (bool, error)) (bool, error) {
	return allocate()
}
func (fakeDiskReservation) Release() {}

type privateWrites struct {
	sweeper
	fakeDiskReservation
	root     string
	bytes    uint64
	releases int
	mode     string
	cancel   context.CancelFunc
}

func (s *privateWrites) Release() { s.releases++ }

func (s *privateWrites) Need(_ context.Context, root string, bytes uint64) (contract.DiskReservation, error) {
	s.root, s.bytes = root, bytes
	switch s.mode {
	case "refused":
		return nil, os.ErrPermission
	case "cancelled":
		s.cancel()
	}
	return s, nil
}

func TestPrivateInstallerUsesWorkerSweep(t *testing.T) {
	for _, mode := range []string{"refused", "installed", "mixed image extension", "broken", "cancelled"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sw := &privateWrites{mode: mode, cancel: cancel}
			c := New(t.TempDir(), sw, &execRunner{})
			root := t.TempDir()
			r := contract.EnvironmentRecipe{Key: "private", StagingEstimate: 1 << 30, Binary: "fixture", Files: map[string][]byte{"extension/fixture": []byte("tool")}}
			if mode == "broken" {
				r.Files = nil
			}
			req := contract.EnvRequest{Recipe: r, PrivateRoot: root}
			if mode == "mixed image extension" {
				req.SidecarRecipes = []contract.EnvironmentRecipe{{ImageKey: "isolated-sidecar"}}
			}
			if mode == "cancelled" {
				req.BackgroundRAM = 1
			}
			act, err := c.Prepare(ctx, req)
			want := 1
			switch mode {
			case "refused":
				want = 0
				if !errors.Is(err, os.ErrPermission) {
					t.Fatalf("refusal: %v", err)
				}
			case "installed", "mixed image extension":
				if err != nil || act.Key != r.Key {
					t.Fatalf("install: %v %v", act.Key, err)
				}
			case "cancelled":
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("cancel: %v", err)
				}
			case "broken":
				if err == nil {
					t.Fatal("missing binary installed")
				}
			}
			if sw.root != root || sw.bytes != r.StagingEstimate || len(sw.registered) != 2 || sw.releases != want {
				t.Fatalf("root matched=%t bytes=%d registered=%d releases=%d", sw.root == root, sw.bytes, len(sw.registered), sw.releases)
			}
		})
	}
}

func TestBackgroundPreparationWaitsForCacheKeyRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{})
		recipe := contract.EnvironmentRecipe{Key: "shared"}
		dir := cache.envDir(recipe.Key)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, markerFile), []byte(`{"key":"shared"}`), 0600); err != nil {
			t.Fatal(err)
		}
		unlock := sync.OnceFunc(cache.lockKey(recipe.Key))
		defer unlock()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		prepared := make(chan error, 1)
		go func() {
			req := contract.EnvRequest{Recipe: recipe, BackgroundRAM: 1, BuildRunning: func(running bool) {
				if running {
					t.Error("reported installer progress while waiting for the cache")
				}
			}}
			act, err := cache.acquire(ctx, recipe, req, io.Discard)
			if err == nil {
				cache.Release(act.Key)
			}
			prepared <- err
		}()
		synctest.Wait()
		select {
		case err := <-prepared:
			t.Fatalf("preparation returned before the cache lock was released: %v", err)
		default:
		}
		unlock()
		if err := <-prepared; err != nil {
			t.Fatalf("preparation did not continue after the cache lock was released: %v", err)
		}
	})
}

func TestGoCacheScope(t *testing.T) {
	m := marker{Backend: "pixi", Variables: map[string]string{"GOROOT": "go", "PIXI_PROJECT_NAME": "tools"}}
	if !m.needsGoCache("darwin") || m.needsGoCache("linux") || m.needsGoCache("windows") {
		t.Fatal("unexpected platform for Go seed")
	}
	m.Variables["PIXI_PROJECT_NAME"] = "custom"
	if m.needsGoCache("darwin") {
		t.Fatal("changed project environment")
	}
	m.Variables["PIXI_PROJECT_NAME"] = "tools"
	delete(m.Variables, "GOROOT")
	if m.needsGoCache("darwin") {
		t.Fatal("changed non-Go environment")
	}
	for _, req := range []contract.EnvRequest{{AttemptOnly: true}, {Share: contract.Share("production", "low")}, {ViewRoot: "private"}, {PrivateRoot: "private"}} {
		if canSeedGo(req) {
			t.Fatal("enabled cache for an excluded job")
		}
	}
}
