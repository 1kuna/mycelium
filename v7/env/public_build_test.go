package env

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestPublicRequirementsDoNotContactPrivateIndex(t *testing.T) {
	need(t, "uv")
	need(t, "python3")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	python := run(t, home, "python3", "-c", "import sys; print('.'.join(map(str, sys.version_info[:3])))")
	var hits atomic.Int32
	index := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		http.NotFound(w, r)
	}))
	t.Cleanup(index.Close)
	r := &execRunner{}
	cache := New(t.TempDir(), nil, r, contract.SystemClock{})
	for _, option := range []string{"--index-url=", "--extra-index-url ", " --find-links ", "-i", "-f ", "--index ", "-r ", "-c "} {
		t.Run(option, func(t *testing.T) {
			req := contract.EnvRequest{Recipe: contract.EnvironmentRecipe{Backend: "uv", Python: python,
				LockFile: "requirements.txt", PublicWheelViews: true,
				Files: map[string][]byte{"requirements.txt": []byte(option + index.URL + "/simple/\nfixture==1.0\n")}}}
			if _, err := cache.Prepare(t.Context(), req); !errors.Is(err, contract.ErrPublicEnvironment) {
				t.Fatalf("requirements with an index or include directive: %v", err)
			}
			if hits.Load() != 0 || len(r.started()) != 0 {
				t.Fatalf("public resolver ran before admission: %d requests, %d starts", hits.Load(), len(r.started()))
			}
		})
	}
	if !publicRequirements("fixture==1.0 \\\n --hash=sha256:" + strings.Repeat("a", 64) + "\n") {
		t.Fatal("ordinary multiline hash pin was rejected")
	}
}

func TestPublicWheelPlanRefusesLocalAndSourceDistributions(t *testing.T) {
	if _, err := readWheelPlan([]byte("incomplete output")); !errors.Is(err, contract.ErrPublicEnvironmentBuild) || errors.Is(err, contract.ErrPublicEnvironment) {
		t.Fatalf("malformed tool output should allow retry: %v", err)
	}
	const header = "lock-version = '1.0'\ncreated-by = 'uv'\n[[packages]]\nname = 'fixture'\nversion = '1.0'\n"
	digest := strings.Repeat("a", 64)
	for _, tt := range []struct {
		name, artifact string
		allowed        bool
	}{
		{"local directory", "directory = {path = '/a/local/project'}", false},
		{"local wheel", "archive = {path = '/a/local/project/fixture.whl', hashes = {sha256 = '" + digest + "'}}", false},
		{"file URL", "archive = {url = 'file:///a/local/project/fixture.whl', hashes = {sha256 = '" + digest + "'}}", false},
		{"sdist", "sdist = {url = 'https://files.pythonhosted.org/fixture.tar.gz', hashes = {sha256 = '" + digest + "'}}", false},
		{"direct sdist", "archive = {url = 'https://files.pythonhosted.org/fixture.tar.gz', hashes = {sha256 = '" + digest + "'}}", false},
		{"public wheel", "archive = {url = 'https://files.pythonhosted.org/fixture.whl', hashes = {sha256 = '" + digest + "'}}", true},
		{"unhashed wheel", "archive = {url = 'https://files.pythonhosted.org/fixture.whl'}", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := readWheelPlan([]byte(header + tt.artifact))
			if (err == nil) != tt.allowed || !tt.allowed && !errors.Is(err, contract.ErrPublicEnvironment) {
				t.Fatalf("wheel admission: %v", err)
			}
		})
	}
}

func TestPublicBuildRecoveryAndCancellation(t *testing.T) {
	req := uvRecipe(t)
	req.Recipe.PublicWheelViews = true
	req.Recipe.Key = RecipeKey(req.Recipe)
	entered := make(chan contract.ProcessSpec, 1)
	block := make(chan struct{})
	run := &stepRunner{block: block, install: func(s contract.ProcessSpec) error { entered <- s; return nil }}
	t.Cleanup(func() { close(block) })
	cache := New(t.TempDir(), nil, run, contract.SystemClock{}).(*Cache)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := cache.Prepare(ctx, req)
		done <- err
	}()
	step := <-entered
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled build: %v", err)
	}
	stage := step.Workdir
	if _, err := os.Stat(stage); !os.IsNotExist(err) {
		t.Fatalf("build after cancellation: %v", err)
	}

	// Model a dead worker whose supervised uv step is still alive.
	mustWrite(t, filepath.Join(stage, "partial"), []byte("unverified"), 0600)
	rec := contract.Custody{Dirs: step.Dirs}
	b, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(stage, stepFile), b, 0600)
	run.orphan = &scriptedProc{done: make(chan contract.Exit, 1)}
	reopened := New(cache.root, nil, run, contract.SystemClock{}).(*Cache)
	if err := reopened.RecoverBuilds(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stage); !os.IsNotExist(err) || len(run.adopted) != 1 {
		t.Fatalf("startup left build state: stat=%v adopted=%d", err, len(run.adopted))
	}
}

func TestPrivatePublicEnvironmentWithUV(t *testing.T) {
	if runtime.GOOS != "darwin" && runtime.GOOS != "linux" {
		t.Skip("public views are available on Linux and macOS")
	}
	need(t, "uv")
	need(t, "python3")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	pythonVersion := strings.TrimSpace(run(t, home, "python3", "-c", "import sys; print('.'.join(map(str, sys.version_info[:3])))"))
	const wheelName = "fixture-1.0-py3-none-any.whl"
	const source = "https://files.pythonhosted.org/packages/" + wheelName
	wheel := fixtureWheel(t, "fixture")
	privateWheel := filepath.Join(home, "private_pkg-1.0-py3-none-any.whl")
	mustWrite(t, privateWheel, fixtureWheel(t, "private_pkg"), 0600)

	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != source {
			return nil, fmt.Errorf("unexpected artifact URL %s", r.URL)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(wheel)), ContentLength: int64(len(wheel))}, nil
	})
	req := contract.EnvRequest{Recipe: fixturePublicLock(pythonVersion, source, wheel), Logs: &bytes.Buffer{}}
	runner := &execRunner{}
	clock := contract.NewFakeClock(time.Unix(1_000_000, 0))
	cache := New(filepath.Join(home, "cache-root"), nil, runner, clock).(*Cache)
	req.Recipe.Key = RecipeKey(req.Recipe)

	prewarm, err := cache.Prepare(t.Context(), req)
	if err != nil {
		t.Fatalf("uv prewarm: %v\n%s", err, req.Logs)
	}
	if prewarm.Dir != "" || len(prewarm.Env) != 0 {
		t.Fatalf("prewarm returned an executable shared activation: %+v", prewarm)
	}
	cache.Release(prewarm.Key)
	builds := len(runner.started())
	shared := cache.public.envDir(req.Recipe.Key)
	before := testTreeDigest(t, shared)
	req.CacheOnly = true
	for _, name := range []string{"first", "repeat"} {
		req.ViewRoot = filepath.Join(home, name, "environment")
		view, err := cache.Prepare(t.Context(), req)
		if err != nil {
			t.Fatalf("prepare %s: %v\n%s", name, err, req.Logs)
		}
		prefix := filepath.Join(req.ViewRoot, "venv")
		if view.View == nil || view.Env["VIRTUAL_ENV"] != prefix || view.Dir != req.ViewRoot {
			t.Fatalf("private view = %+v", view)
		}
		if view.View.Duration != 0 {
			t.Fatalf("view timing advanced beyond its injected clock: %v", view.View.Duration)
		}
		t.Logf("%s: %s in %s", name, view.View.Method, view.View.Duration)
		if runtime.GOOS == "darwin" && view.View.Method != "apfs_clonefile" {
			t.Log("the temporary volume did not support clonefile")
		}
		python := filepath.Join(prefix, "bin", "python")
		script := filepath.Join(prefix, "bin", "fixture")
		if got := strings.TrimSpace(run(t, home, script)); got != "1.0" {
			t.Fatalf("relocated entry point returned %q", got)
		}
		run(t, home, python, "-c", "from importlib.util import find_spec; assert find_spec('private_pkg') is None")
		run(t, home, python, "-m", "ensurepip", "--default-pip")
		run(t, home, python, "-m", "pip", "--disable-pip-version-check", "install", "--no-index", privateWheel)
		run(t, home, python, "-c", "import fixture, private_pkg; assert fixture.__version__ == private_pkg.__version__")
		if err := os.RemoveAll(filepath.Dir(req.ViewRoot)); err != nil {
			t.Fatal(err)
		}
		cache.Release(view.Key)
		if got := testTreeDigest(t, shared); got != before {
			t.Fatalf("%s changed the shared environment: got %s, want %s", name, got, before)
		}
	}
	if got := len(runner.started()); got != builds {
		t.Fatalf("warm attempts launched %d install steps", got-builds)
	}
	_, artifacts, err := PublicRetention(cache.root, req.Recipe.Key)
	if err != nil || len(artifacts) != 2 {
		t.Fatalf("cache retention = %v, %v", artifacts, err)
	}

	glob := filepath.Join(shared, "venv", "lib", "python*", "site-packages", "fixture", "__init__.py")
	files, err := filepath.Glob(glob)
	if err != nil || len(files) != 1 {
		t.Fatalf("installed module = %v, %v", files, err)
	}
	t.Run("unlisted file", func(t *testing.T) {
		extra := filepath.Join(filepath.Dir(files[0]), "extra.py")
		mustWrite(t, extra, []byte("unexpected payload"), 0600)
		defer os.Remove(extra)
		digest := fmt.Sprintf("%x", sha256.Sum256(wheel))
		f, err := os.Open(filepath.Join(cache.public.root, publicWheelDir, digest))
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		w := &servedWheel{wheel: directWheel{digest: digest, filename: wheelName}, file: f}
		if err := checkArchiveRecords(t.Context(), filepath.Join(shared, "venv"), map[string]*servedWheel{digest: w}); err == nil ||
			!strings.Contains(err.Error(), "extra.py") {
			t.Fatalf("unlisted installed file passed verification: %v", err)
		}
	})
	contents, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	contents[0] ^= 1
	mustWrite(t, files[0], contents, 0600)
	m, err := readMarker(shared)
	if err != nil {
		t.Fatal(err)
	}
	if err := checkWheelRecords(t.Context(), shared, m); err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("altered wheel passed RECORD verification: %v", err)
	}
}

func fixturePublicLock(python, source string, wheel []byte) contract.EnvironmentRecipe {
	return contract.EnvironmentRecipe{Backend: "uv", LockFile: "uv.lock", Python: python, PublicWheelViews: true,
		Files: map[string][]byte{
			"pyproject.toml": []byte(fmt.Sprintf("[project]\nname='job'\nversion='1.0'\nrequires-python='>=3.8'\ndependencies=['fixture @ %s']\n", source)),
			"uv.lock": []byte(fmt.Sprintf(`version = 1
revision = 1
requires-python = ">=3.8"

[[package]]
name = "fixture"
version = "1.0"
source = {url = %q}
wheels = [{url = %q, hash = "sha256:%x", size = %d}]

[[package]]
name = "job"
version = "1.0"
source = {virtual = "."}
dependencies = [{name = "fixture"}]
`, source, source, sha256.Sum256(wheel), len(wheel))),
		}}
}

func fixtureWheel(t *testing.T, name string) []byte {
	t.Helper()
	var data bytes.Buffer
	z := zip.NewWriter(&data)
	dist := name + "-1.0.dist-info/"
	files := map[string]string{
		name + "/__init__.py":     "__version__ = '1.0'\ndef main():\n    print(__version__)\n",
		dist + "METADATA":         fmt.Sprintf("Metadata-Version: 2.1\nName: %s\nVersion: 1.0\n", name),
		dist + "WHEEL":            "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
		dist + "entry_points.txt": "[console_scripts]\n" + name + " = " + name + ":main\n",
	}
	var records []string
	for path, contents := range files {
		sum := sha256.Sum256([]byte(contents))
		records = append(records, fmt.Sprintf("%s,sha256=%s,%d\n", path, base64.RawURLEncoding.EncodeToString(sum[:]), len(contents)))
	}
	sort.Strings(records)
	files[dist+"RECORD"] = strings.Join(records, "") + dist + "RECORD,,\n"
	for _, path := range slices.Sorted(maps.Keys(files)) {
		f, err := z.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(f, files[path]); err != nil {
			t.Fatal(err)
		}
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return data.Bytes()
}

func mustWrite(t *testing.T, path string, contents []byte, mode os.FileMode) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, contents, mode); err != nil {
		t.Fatal(err)
	}
}

func testTreeDigest(t *testing.T, path string) string {
	t.Helper()
	h := sha256.New()
	if err := filepath.WalkDir(path, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(path, p)
		if err != nil {
			return err
		}
		fmt.Fprintf(h, "%s %s\n", rel, d.Type())
		if d.Type()&os.ModeSymlink != 0 {
			link, err := os.Readlink(p)
			if err != nil {
				return err
			}
			io.WriteString(h, link)
		} else if d.Type().IsRegular() {
			b, err := os.ReadFile(p)
			if err != nil {
				return err
			}
			h.Write(b)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func TestPublicRequirementPinsUseUV(t *testing.T) {
	need(t, "uv")
	need(t, "python3")
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, "config"))
	uv, err := exec.LookPath("uv")
	if err != nil {
		t.Fatal(err)
	}
	python := strings.TrimSpace(run(t, home, "python3", "-c", "import sys; print(sys.executable)"))
	const name = "fixture-1.0-py3-none-any.whl"
	const source = "https://files.pythonhosted.org/packages/" + name
	payload := fixtureWheel(t, "fixture")
	digest := fmt.Sprintf("%x", sha256.Sum256(payload))
	cached := filepath.Join(home, digest)
	mustWrite(t, cached, payload, 0400)
	file, err := os.Open(cached)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeFile(w, r, cached)
	}))
	t.Cleanup(fixture.Close)
	server := &wheelServer{listener: fixture.Listener, wheels: map[string]*servedWheel{
		"/" + name: {wheel: directWheel{source: source, filename: name, digest: digest}, file: file},
	}}
	for _, tt := range []struct {
		name, line string
		valid      bool
	}{
		{"direct pin", "fixture @ " + source + "#sha256=" + digest, true},
		{"registry pin", "fixture==1.0 --hash=sha256:" + digest, true},
		{"different hash", "fixture @ " + source + " --hash=sha256:" + strings.Repeat("0", 64), false},
		{"unpinned registry", "fixture==1.0", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stage := t.TempDir()
			uvRun := func(_ bool, args ...string) error {
				cmd := exec.CommandContext(t.Context(), uv, append([]string{"--no-config"}, args...)...)
				cmd.Dir = stage
				cmd.Env = []string{"HOME=" + home, "PATH=" + os.Getenv("PATH"), "UV_CACHE_DIR=" + filepath.Join(stage, "uv-cache")}
				if out, err := cmd.CombinedOutput(); err != nil {
					return fmt.Errorf("%w: %s", err, out)
				}
				return nil
			}
			if err := verifyRequirementPins(stage, []byte(tt.line), server, uvRun, python); (err == nil) != tt.valid {
				t.Fatalf("uv pin validation: %v", err)
			}
		})
	}
}

func TestPublicCopyConsumesItsMeasuredBudget(t *testing.T) {
	src := t.TempDir()
	const block = 4096
	payload := bytes.Repeat([]byte("x"), 64<<10+17)
	mustWrite(t, filepath.Join(src, "nested", "payload"), payload, 0600)
	mustWrite(t, filepath.Join(src, "empty"), nil, 0600)
	budget, err := copyBudget(t.Context(), src, block)
	if err != nil {
		t.Fatal(err)
	}
	charge := &copyCharge{}
	dest := filepath.Join(t.TempDir(), "view")
	if err := copyPublicTree(t.Context(), src, dest, block, charge); err != nil {
		t.Fatal(err)
	}
	if want := uint64(21 * block); budget != want || charge.consumed != want {
		t.Fatalf("reserved %d bytes, consumed %d, want %d", budget, charge.consumed, want)
	}
	got, err := os.ReadFile(filepath.Join(dest, "nested", "payload"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("copied payload: length %d, error %v", len(got), err)
	}
}

func TestWarmPublicImageRefreshesLastUsed(t *testing.T) {
	req := uvRecipe(t)
	req.Recipe.PublicWheelViews = true
	req.Recipe.Key = RecipeKey(req.Recipe)
	clock := contract.NewFakeClock(time.Unix(1_000_000, 0))
	cache := New(t.TempDir(), nil, nil, clock).(*Cache)
	dir := cache.public.envDir(req.Recipe.Key)
	b, err := json.Marshal(marker{Key: req.Recipe.Key, Public: true, WheelRecordsChecked: true})
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(dir, markerFile), b, 0600)
	mustWrite(t, filepath.Join(dir, "venv", "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
	mustWrite(t, filepath.Join(dir, "venv", "bin", "python"), nil, 0700)
	stamp := filepath.Join(dir, markerFile)
	if err := os.Chtimes(stamp, clock.Now(), clock.Now()); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"prewarm", "private view"} {
		t.Run(name, func(t *testing.T) {
			clock.Advance(time.Hour)
			if name == "private view" {
				req.ViewRoot = filepath.Join(t.TempDir(), "view")
				req.CacheOnly = true
			} else {
				req.BackgroundRAM = 1 << 30
			}
			act, err := cache.Prepare(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			cache.Release(act.Key)
			entries := cache.public.Entries()
			if len(entries) != 1 || !entries[0].LastUsed.Equal(clock.Now()) {
				t.Fatalf("sweep entries = %+v, want LastUsed %s", entries, clock.Now())
			}
		})
	}
}

func TestPublicBuildRetriesUVFailuresWithCleanPinInterpreter(t *testing.T) {
	for _, fail := range []string{"compile", "install", "pins.txt"} {
		t.Run(fail, func(t *testing.T) {
			req := uvRecipe(t)
			req.Recipe.PublicWheelViews = true
			req.BackgroundRAM = 1 << 30
			temporary := errors.New("temporary package tool failure")
			failed, checkedPins := false, false
			failOnce := func(step string) error {
				if fail == step && !failed {
					failed = true
					return temporary
				}
				return nil
			}
			runner := &stepRunner{install: func(s contract.ProcessSpec) error {
				switch {
				case slices.Contains(s.Command, "venv"):
					prefix := s.Command[len(s.Command)-1]
					mustWrite(t, filepath.Join(prefix, "bin", "python"), nil, 0700)
					mustWrite(t, filepath.Join(prefix, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
					return os.MkdirAll(filepath.Join(prefix, "lib", "python3.12", "site-packages"), 0700)
				case slices.Contains(s.Command, "compile"):
					if err := failOnce("compile"); err != nil {
						return err
					}
					return os.WriteFile(filepath.Join(s.Workdir, wheelPlanFile),
						[]byte("lock-version = '1.0'\ncreated-by = 'uv'\npackages = []\n"), 0600)
				case slices.Contains(s.Command, "pins.txt"):
					checkedPins = true
					i := slices.Index(s.Command, "--python")
					if i < 0 || s.Command[i+1] != filepath.Join(s.Workdir, "pin-venv", "bin", "python") {
						return errors.New("pin validation probed the built image")
					}
					return failOnce("pins.txt")
				case slices.Contains(s.Command, "sync"):
					return failOnce("install")
				}
				return nil
			}}
			cache := New(t.TempDir(), nil, runner, contract.SystemClock{})
			if _, err := cache.Prepare(t.Context(), req); !errors.Is(err, temporary) || errors.Is(err, contract.ErrPublicEnvironment) {
				t.Fatalf("temporary failure must allow prewarm to retry: %v", err)
			}
			act, err := cache.Prepare(t.Context(), req)
			if err != nil || !checkedPins {
				t.Fatalf("retried requirements build: checked pins=%v, err=%v", checkedPins, err)
			}
			cache.Release(act.Key)
		})
	}
}
