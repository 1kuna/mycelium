package env

import (
	"archive/zip"
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
)

func TestPublicWheelPlanRefusesLocalAndSourceDistributions(t *testing.T) {
	if _, err := parseWheelPlan([]byte("incomplete output"), false); !errors.Is(err, contract.ErrPublicEnvironmentBuild) || errors.Is(err, contract.ErrPublicEnvironment) {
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
			_, err := parseWheelPlan([]byte(header+tt.artifact), false)
			if (err == nil) != tt.allowed || !tt.allowed && !errors.Is(err, contract.ErrPublicEnvironment) {
				t.Fatalf("wheel admission: %v", err)
			}
		})
	}
}

func TestImageBuildRecoveryStopsAnOrphanedInstaller(t *testing.T) {
	run := &stepRunner{orphan: &scriptedProc{done: make(chan contract.Exit, 1)}}
	cache := newCacheWithClock(t.TempDir(), nil, run, contract.SystemClock{})
	stage := filepath.Join(cache.public.root, publicBuilds, strings.Repeat("a", 64))
	mustWrite(t, filepath.Join(stage, "partial"), []byte("unverified"), 0600)
	b, err := json.Marshal(contract.Custody{Dirs: contract.AttemptDirs{Root: stage}})
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(stage, stepFile), b, 0600)
	if err := cache.RecoverBuilds(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stage); !os.IsNotExist(err) || len(run.adopted) != 1 {
		t.Fatalf("startup left build state: stat=%v adopted=%d", err, len(run.adopted))
	}
}

// testImageRecipe selects a recipe's image as a capable worker's grant does.
func testImageRecipe(r contract.EnvironmentRecipe) contract.EnvironmentRecipe {
	selectIsolatedRecipe(&r, "fixture")
	return r.SelectImage()
}

func emptyWheelLock() contract.EnvironmentRecipe {
	return contract.EnvironmentRecipe{Platform: "cpu", LockFile: wheelPlanFile, Python: "3.12",
		Files: map[string][]byte{wheelPlanFile: []byte("lock-version = '1.0'\ncreated-by = 'uv'\npackages = []\n")}}
}

func writeTestImage(t *testing.T, c *Cache, key string) string {
	t.Helper()
	dir := c.envDir(key)
	mustWrite(t, filepath.Join(dir, "venv", "pyvenv.cfg"), []byte("home = "+c.finalDir(key)+"/python/cpython-3.12/bin\n"), 0600)
	// A build can run under a wider umask than the worker's.
	if err := os.Chmod(filepath.Join(dir, "venv", "pyvenv.cfg"), 0666); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(dir, "venv", "bin", "python"), []byte("fixture"), 0700)
	mustWrite(t, filepath.Join(dir, "venv", "lib", "python3.12", "site-packages", "fixture.py"), []byte("value = 1\n"), 0600)
	tree, err := imageTree(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(marker{Key: key, IsolatedBuild: true, ImageBuildVersion: imageBuildVersion, WheelRecordsChecked: true, Tree: tree,
		Activation: map[string]string{"VIRTUAL_ENV": "venv"}})
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(dir, markerFile), b, 0600)
	return dir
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
	recipe := testImageRecipe(contract.EnvironmentRecipe{Backend: "uv", LockFile: wheelPlanFile, Python: pythonVersion,
		Files: map[string][]byte{wheelPlanFile: fmt.Appendf(nil, `lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "fixture"
version = "1.0"
wheels = [{url = %q, hashes = {sha256 = "%x"}}]
`, source, sha256.Sum256(wheel))}})
	req := contract.EnvRequest{Recipe: recipe, Logs: &bytes.Buffer{}, CacheOnly: true}
	runner := &execRunner{}
	clock := contract.NewFakeClock(time.Unix(1_000_000, 0))
	cache := NewWithProjectWheels(filepath.Join(home, "cache-root"), nil, &isolatingExecRunner{execRunner: runner}, nil, nil).(*Cache)
	cache.public.clock = clock
	cache.public.cloneTree = testCopyView(t)
	// The sandboxed volume needs a real worker. Install the same way in
	// place, then publish the result as the image.
	m, err := cache.public.installInAttempt(t.Context(), req, req.Logs)
	if err != nil {
		t.Fatalf("install: %v\n%s", err, req.Logs)
	}
	shared := cache.public.envDir(req.Recipe.Key)
	m.IsolatedBuild = true
	stamp, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(shared, markerFile), stamp, 0600)
	before, builds := testTreeDigest(t, shared), len(runner.started())
	for _, name := range []string{"first", "repeat"} {
		req.ViewRoot = filepath.Join(home, name, "environment")
		view, err := cache.Prepare(t.Context(), req)
		if err != nil {
			t.Fatalf("prepare %s: %v\n%s", name, err, req.Logs)
		}
		prefix := filepath.Join(req.ViewRoot, "venv")
		if view.View == nil || view.View.Method != "test-copy" || view.Env["VIRTUAL_ENV"] != prefix || view.Dir != req.ViewRoot {
			t.Fatalf("private view = %+v", view)
		}
		if view.View.Duration != 0 {
			t.Fatalf("view timing advanced beyond its injected clock: %v", view.View.Duration)
		}
		t.Logf("%s: %s in %s", name, view.View.Method, view.View.Duration)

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
	contents, err := os.ReadFile(files[0])
	if err != nil {
		t.Fatal(err)
	}
	contents[0] ^= 1
	mustWrite(t, files[0], contents, 0600)
	if err := checkWheelRecords(t.Context(), shared, m); err == nil || !strings.Contains(err.Error(), "digest mismatch") {
		t.Fatalf("altered wheel passed RECORD verification: %v", err)
	}
}

func TestNativePublicClone(t *testing.T) {
	source := t.TempDir()
	dest := filepath.Join(t.TempDir(), "view")
	mustWrite(t, filepath.Join(source, "payload"), []byte("shared"), 0600)
	if clonePublicTree(t.Context(), source, dest) == "" {
		t.Skip("test volume cannot clone or reflink files")
	}
	if got, err := os.ReadFile(filepath.Join(dest, "payload")); err != nil || string(got) != "shared" {
		t.Fatalf("native clone payload = %q, %v", got, err)
	}
	mustWrite(t, filepath.Join(dest, "payload"), []byte("private"), 0600)
	if got, err := os.ReadFile(filepath.Join(source, "payload")); err != nil || string(got) != "shared" {
		t.Fatalf("source after private write = %q, %v", got, err)
	}
}

// Exercise the normal view relocation and isolation checks even on test
// volumes that cannot clone files. Fail the test if copying fails.
func testCopyView(t *testing.T) func(context.Context, string, string) string {
	return func(_ context.Context, source, dest string) string {
		if err := os.CopyFS(dest, os.DirFS(source)); err != nil {
			t.Fatal(err)
		}
		return "test-copy"
	}
}

func fixtureWheel(t *testing.T, name string) []byte {
	return fixtureWheelWithMain(t, name, "print(__version__)")
}

func fixtureWheelWithMain(t *testing.T, name, main string) []byte {
	t.Helper()
	var data bytes.Buffer
	z := zip.NewWriter(&data)
	dist := name + "-1.0.dist-info/"
	files := map[string]string{
		name + "/__init__.py":     "__version__ = '1.0'\ndef main():\n    " + main + "\n",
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

func TestWarmPublicImageRefreshesLastUsed(t *testing.T) {
	req := uvRecipe(t)
	req.Recipe = testImageRecipe(req.Recipe)
	clock := contract.NewFakeClock(time.Unix(1_000_000, 0))
	cache := newCacheWithClock(t.TempDir(), nil, nil, clock)
	dir := writeTestImage(t, cache.public, req.Recipe.Key)
	stamp := filepath.Join(dir, markerFile)
	if err := os.Chtimes(stamp, clock.Now(), clock.Now()); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"image lookup", "private view"} {
		t.Run(name, func(t *testing.T) {
			clock.Advance(time.Hour)
			if name == "private view" {
				req.ViewRoot = filepath.Join(t.TempDir(), "view")
				req.ImageCopyRoot = filepath.Join(ProjectWheelCache(cache.root), contract.ImageCopiesDir, "attempt") // where reflinks are refused
				req.CacheOnly = true
			}
			act, err := cache.public.prepareImage(t.Context(), req)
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

func TestPublicViewUnavailableBeforeBuild(t *testing.T) {
	req := uvRecipe(t)
	runner := &stepRunner{}
	cache := NewWithProjectWheels(t.TempDir(), nil, runner, nil, nil).(*Cache)
	req.ViewRoot = filepath.Join(t.TempDir(), "view")
	called := false
	req.RecordPublicEnvironment = func(string) error {
		called = true
		return nil
	}
	err := cache.public.probeView(t.Context(), req)
	if err == nil {
		cache.public.cloneTree = func(_ context.Context, _, dest string) string {
			mustWrite(t, dest, []byte("incomplete probe"), 0600)
			return ""
		}
	} else if !errors.Is(err, contract.ErrPublicViewUnavailable) {
		t.Fatal(err)
	} else {
		t.Log("test filesystem refused a real clone")
	}
	req.Recipe = testImageRecipe(req.Recipe)
	if _, err := cache.public.prepareImage(t.Context(), req); !errors.Is(err, contract.ErrPublicViewUnavailable) {
		t.Fatalf("prepare returned %v", err)
	}
	if exists(req.ViewRoot) || called || len(runner.record()) != 0 {
		t.Fatalf("unsupported clone started public preparation: view=%t journal=%t runs=%v", exists(req.ViewRoot), called, runner.record())
	}
	entries, err := os.ReadDir(filepath.Dir(req.ViewRoot))
	if err != nil || len(entries) != 0 {
		t.Fatalf("clone probe left attempt files: %v, %v", entries, err)
	}

	// Cold builds must use the disposable helper too, on the actual
	// attempt storage and lease, before recording or installing anything.
	req.ViewLeaseRoot, req.Isolation = filepath.Dir(req.ViewRoot), "ci"
	var probes []ViewProbe
	cache.DevViewProbe = func(_ context.Context, p ViewProbe) error {
		probes = append(probes, p)
		return contract.ErrPublicViewUnavailable
	}
	for _, scope := range []*Cache{cache.public, cache.project, cache.attemptCache(t.TempDir()).public} {
		probes = nil
		if _, err := scope.prepareImage(t.Context(), req); !errors.Is(err, contract.ErrPublicViewUnavailable) {
			t.Fatalf("disposable probe lost fallback: %v", err)
		}
		want := ViewProbe{scope.root, req.ViewRoot, req.ViewLeaseRoot, req.Isolation}
		if len(probes) != 1 || probes[0] != want || called || len(runner.record()) != 0 {
			t.Fatalf("want only probe %+v, got %+v, journal=%t runs=%v", want, probes, called, runner.record())
		}
	}
}

type overlayViewRunner struct {
	contract.Runner
	probe func(contract.EnvironmentOverlay, string) error
}

func (r overlayViewRunner) PrepareOverlay(_ context.Context, view *contract.EnvironmentOverlay, _, isolation string) error {
	return r.probe(*view, isolation)
}

func TestWarmPublicViewSelection(t *testing.T) {
	for _, tt := range []struct {
		name, clone, want string
	}{
		{name: "prefer reflink", clone: "reflink", want: "reflink"},
		{name: "try overlay after failed reflink", want: "overlayfs"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := uvRecipe(t)
			req.CacheOnly = true
			req.Isolation = "sandboxed"
			req.ViewRoot = filepath.Join(t.TempDir(), "view")
			req.Recipe = testImageRecipe(req.Recipe)
			key := req.Recipe.Key
			var calls []string
			runner := overlayViewRunner{probe: func(view contract.EnvironmentOverlay, isolation string) error {
				calls = append(calls, "overlay")
				if exists(view.Root) || view.Root != req.ViewRoot || isolation != req.Isolation {
					t.Fatalf("overlay did not receive a fresh attempt-owned root: %+v", view)
				}
				mustWrite(t, filepath.Join(view.Root, "upper", "sample"), nil, 0600)
				return nil
			}}
			cache := newCacheWithClock(t.TempDir(), nil, runner, contract.SystemClock{})
			image := writeTestImage(t, cache.public, key)
			cache.public.cloneTree = func(_ context.Context, from, to string) string {
				calls = append(calls, "clone")
				if from != image || to != req.ViewRoot {
					t.Fatalf("clone paths: %s -> %s", from, to)
				}
				mustWrite(t, filepath.Join(to, "venv", "pyvenv.cfg"), nil, 0600)
				mustWrite(t, filepath.Join(to, "venv", "bin", "python"), nil, 0700)
				return tt.clone
			}
			act, err := cache.public.prepareImage(t.Context(), req)
			if tt.clone != "" {
				if !slices.Equal(calls, []string{"clone"}) {
					t.Fatalf("reflink calls: %v", calls)
				}
			} else if !slices.Equal(calls, []string{"clone", "overlay"}) {
				t.Fatalf("view selection calls: %v", calls)
			}
			if err != nil || act.View == nil || act.View.Method != tt.want {
				t.Fatalf("activation = %+v, %v", act, err)
			}
			defer cache.Release(act.Key)
			if tt.clone != "" {
				if act.Dir != req.ViewRoot || act.Overlay != nil {
					t.Fatalf("reflink activation = %+v", act)
				}
			} else if act.Dir != image || act.Overlay == nil ||
				act.Overlay.Root != req.ViewRoot || act.Env["VIRTUAL_ENV"] != filepath.Join(image, "venv") {
				t.Fatalf("overlay activation = %+v", act)
			}
		})
	}
}

func TestReadyImageUsesProtectedCopyWhenViewUnavailable(t *testing.T) {
	cacheRoot := t.TempDir()
	c := newCacheAt(filepath.Join(cacheRoot, publicCacheDir), nil, nil, contract.SystemClock{})
	c.cloneTree = func(context.Context, string, string) string { return "" }
	r := testImageRecipe(emptyWheelLock())
	image := writeTestImage(t, c, r.Key)
	view := filepath.Join(t.TempDir(), "view")
	copyRoot := filepath.Join(ProjectWheelCache(cacheRoot), contract.ImageCopiesDir, "attempt")
	var reported string
	var journaled bool
	act, err := c.prepareImage(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true, ViewRoot: view, ImageCopyRoot: copyRoot,
		ViewFailed: func(reason string) { reported = reason }, RecordPublicEnvironment: func(string) error { journaled = true; return nil }})
	dest := filepath.Join(copyRoot, filepath.Base(view))
	if err != nil || act.Dir != dest || !slices.Equal(act.ImageCopies, []string{dest}) || act.Overlay != nil || act.View != nil ||
		act.ViewReason == "" || reported != act.ViewReason {
		t.Fatalf("attempt-local activation = %+v, %v", act, err)
	}
	if journaled {
		t.Error("fallback journaled a pre-existing image as a retained launch artifact")
	}
	mustWrite(t, filepath.Join(dest, "venv", "bin", "python"), []byte("changed"), 0700)
	original, err := os.ReadFile(filepath.Join(image, "venv", "bin", "python"))
	if err != nil || string(original) != "fixture" {
		t.Fatalf("copy changed retained image = %q, %v", original, err)
	}
	c.Release(act.Key)
}

// A worker without image support installs every Python lock into each
// attempt, and never offers what it installed to another one.
func TestPythonInstallsInTheAttemptWithoutImageSupport(t *testing.T) {
	uv, locked := uvRecipe(t).Recipe, emptyWheelLock()
	for _, recipe := range []contract.EnvironmentRecipe{uv, locked} {
		recipe.Key = RecipeKey(recipe)
		builds := 0
		runner := &stepRunner{install: func(s contract.ProcessSpec) error {
			if slices.Contains(s.Command, "venv") {
				builds++
				prefix := s.Command[len(s.Command)-1]
				mustWrite(t, filepath.Join(prefix, "bin", "python"), nil, 0700)
				return os.MkdirAll(filepath.Join(prefix, "lib", "python3.12", "site-packages"), 0700)
			}
			return nil
		}}
		cache := NewWithProjectWheels(t.TempDir(), nil, runner, nil, nil).(*Cache)
		if _, err := cache.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe}); err == nil || builds != 0 {
			t.Fatalf("installed outside an attempt: %v", err)
		}
		for i := 1; i <= 2; i++ {
			req := contract.EnvRequest{Recipe: recipe, PrivateRoot: t.TempDir()}
			for range 2 { // a retried launch reuses its own finished install
				act, err := cache.Prepare(t.Context(), req)
				if err != nil || builds != i || act.Dir != filepath.Join(req.PrivateRoot, envsDir, recipe.Key) || act.View != nil {
					t.Fatalf("%s attempt %d: %+v, builds %d, %v", recipe.LockFile, i, act, builds, err)
				}
			}
			if len(cache.Ready(contract.Inventory{})) != 0 || len(cache.Entries())+len(cache.public.Entries())+len(cache.project.Entries()) != 0 {
				t.Fatal("published an attempt's install or its downloads to another job")
			}
		}
	}
}

type wheelSupportRunner struct{ stepRunner }

func (*wheelSupportRunner) ProtectsWheelImages() bool { return true }
func (*wheelSupportRunner) IsolatesBuilds() bool      { return true }

type isolatingExecRunner struct{ *execRunner }

func (isolatingExecRunner) IsolatesBuilds() bool { return true }

type lateViewStepRunner struct {
	wheelSupportRunner
	failStep string
	failCopy bool
}

func (*lateViewStepRunner) PrepareOverlay(context.Context, *contract.EnvironmentOverlay, string, string) error {
	return nil
}

func (r *lateViewStepRunner) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if r.failCopy && s.Command[0] == r.failStep && len(s.ImageCopies) > 0 {
		return nil, contract.ErrImageCopyUnavailable
	}
	if s.Command[0] == r.failStep && (s.EnvOverlay != nil || len(s.SidecarOverlays) != 0) {
		return nil, fmt.Errorf("attach mount: %w", contract.ErrPublicViewUnavailable)
	}
	return r.wheelSupportRunner.Start(ctx, s)
}

func TestLateViewFailureDuringExtensionPreparation(t *testing.T) {
	for _, tc := range []struct {
		name, stage string
		sidecar     bool
	}{{"setup", "setup", false}, {"check", "check", false}, {"sidecar check", "check", true}} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			runner := &lateViewStepRunner{failStep: tc.stage}
			runner.install = func(s contract.ProcessSpec) error {
				if output := s.Env[contract.EnvCheckOutput]; output != "" {
					return os.WriteFile(output, []byte("same\n"), 0600)
				}
				return nil
			}
			c := NewWithProjectWheels(root, nil, runner, func(context.Context, string, contract.FileRef, string) error {
				return errors.New("unexpected wheel download")
			}, nil).(*Cache)
			c.public.cloneTree = func(context.Context, string, string) string { return "" }
			recipe := testImageRecipe(emptyWheelLock())
			writeTestImage(t, c.public, recipe.Key)
			x := fixtureExtension(t, "")
			x.Variants[0].Setup = []string{"setup"}
			x.Variants[0].Check = []string{"check"}
			req := contract.EnvRequest{Recipe: recipe, Extension: x, Target: x.Variants[0].Target,
				ViewRoot: filepath.Join(t.TempDir(), "view"), Check: true, JobEnv: attemptEnv(t, x),
				ImageCopyRoot: filepath.Join(ProjectWheelCache(root), contract.ImageCopiesDir, "attempt")}
			if tc.sidecar {
				main := contract.EnvironmentRecipe{Build: []string{"main"}}
				main.Key = RecipeKey(main)
				mustWrite(t, filepath.Join(c.envDir(main.Key), markerFile), fmt.Appendf(nil, `{"key":%q}`, main.Key), 0600)
				x.Variants[0].Environments["helper"] = recipe
				x.Variants[0].Execution.Sidecars = []contract.Sidecar{{Name: "helper", Environment: "helper", Command: []string{"true"}}}
				req.Recipe, req.SidecarRecipes = main, []contract.EnvironmentRecipe{recipe}
			}
			act, err := c.Prepare(t.Context(), req)
			if !errors.Is(err, contract.ErrPublicViewUnavailable) || !act.ViewStartFailed {
				t.Fatalf("late failure lost its retry signal: %+v, %v", act, err)
			}
			defer c.Release(append(act.SidecarKeys, act.Key)...)
			req.ForceImageCopy = true
			req.ViewRoot = filepath.Join(t.TempDir(), "unavailable-copy")
			var withdrawal string
			req.ViewFailed = func(reason string) { withdrawal = reason }
			runner.failCopy = true
			_, err = c.Prepare(t.Context(), req)
			var failure *contract.CauseError
			if errors.Is(err, ErrQualification) || !errors.As(err, &failure) ||
				failure.Cause.Code != contract.CauseEnvironmentNotReady || withdrawal == "" || withdrawal != failure.Cause.Reason {
				t.Fatalf("unusable copy reported as a setup or check failure: %v, withdrawal %q", err, withdrawal)
			}
			runner.failCopy = false
			req.ViewRoot = filepath.Join(t.TempDir(), "retry")
			act, err = c.Prepare(t.Context(), req)
			if err != nil || act.Overlay != nil || len(act.ImageCopies) != 1 {
				t.Fatalf("copy retry failed: %+v, %v", act, err)
			}
			c.Release(append(act.SidecarKeys, act.Key)...)
		})
	}
}

func TestLaunchCopyBudgetIncludesAllocation(t *testing.T) {
	const block = 4096
	source := t.TempDir()
	for i := range 32 {
		mustWrite(t, filepath.Join(source, fmt.Sprint(i)), []byte("x"), 0600)
	}
	sparse := filepath.Join(source, "sparse")
	mustWrite(t, sparse, nil, 0600)
	if err := os.Truncate(sparse, 3*block+1); err != nil {
		t.Fatal(err)
	}
	got, err := launchCopyBytes(t.Context(), source, block)
	if minimum := uint64((32*2 + 4 + 1 + 2) * block); err != nil || got < minimum {
		t.Fatalf("launch copy estimate %d, want at least %d: %v", got, minimum, err)
	}
}

type failedLaunchCopyReservation struct {
	sweeper
	err error
}

func (s failedLaunchCopyReservation) Reserve(context.Context, ...contract.DiskWrite) (contract.DiskReservation, error) {
	return nil, s.err
}

func TestLaunchCopyFailuresReportEnvironmentNotReady(t *testing.T) {
	cleanupError := errors.New("could not remove the previous copy")
	for _, tc := range []struct {
		name           string
		err            error
		reservationErr error
		setup          func(*testing.T, string, *contract.EnvRequest)
	}{
		{name: "protected location verification", setup: func(t *testing.T, _ string, req *contract.EnvRequest) {
			req.ImageCopyRoot = filepath.Join(t.TempDir(), "unprotected")
		}},
		{name: "symlinked copy directory", setup: func(t *testing.T, source string, req *contract.EnvRequest) {
			if runtime.GOOS == "windows" {
				t.Skip("requires Unix symlinks")
			}
			parent := filepath.Dir(req.ImageCopyRoot)
			if err := os.MkdirAll(filepath.Dir(parent), 0700); err != nil {
				t.Fatal(err)
			}
			outside := t.TempDir()
			if err := os.Symlink(outside, parent); err != nil {
				t.Fatal(err)
			}
			mustWrite(t, filepath.Join(source, "venv", "pyvenv.cfg"), nil, 0600)
			mustWrite(t, filepath.Join(source, "venv", "bin", "python"), nil, 0700)
			t.Cleanup(func() {
				if entries, err := os.ReadDir(outside); err != nil || len(entries) != 0 {
					t.Errorf("copy wrote outside the protected cache: %v, %v", entries, err)
				}
			})
		}},
		{name: "directory preparation", setup: func(t *testing.T, _ string, req *contract.EnvRequest) {
			mustWrite(t, filepath.Dir(req.ImageCopyRoot), nil, 0600)
		}},
		{name: "previous copy cleanup", err: cleanupError, setup: func(_ *testing.T, _ string, req *contract.EnvRequest) {
			req.ResetImageCopies = func() error { return cleanupError }
		}},
		{name: "EIO", reservationErr: syscall.EIO},
		{name: "reservation refused", reservationErr: &contract.CauseError{Cause: contract.Cause{Operation: "disk", Class: "storage_full"}, Err: files.ErrNoRoom}},
		{name: "ENOSPC", reservationErr: syscall.ENOSPC},
		{name: "source disappeared during copy", err: os.ErrNotExist, setup: func(t *testing.T, source string, _ *contract.EnvRequest) {
			if err := os.Remove(source); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			source := t.TempDir()
			var sw contract.Sweeper
			if tc.reservationErr != nil {
				sw = &failedLaunchCopyReservation{err: tc.reservationErr}
			}
			c := newCacheAt(filepath.Join(root, "public"), sw, nil, contract.SystemClock{})
			var withdrawal string
			req := contract.EnvRequest{ViewRoot: filepath.Join(root, "view"),
				ImageCopyRoot: filepath.Join(ProjectWheelCache(root), contract.ImageCopiesDir, "attempt"),
				ViewFailed:    func(reason string) { withdrawal = reason }}
			if tc.setup != nil {
				tc.setup(t, source, &req)
			}
			_, err := c.copyLaunchImage(t.Context(), source, req, marker{})
			var failure *contract.CauseError
			want := cmp.Or(tc.err, tc.reservationErr)
			if want != nil && !errors.Is(err, want) || !errors.As(err, &failure) ||
				failure.Cause.Code != contract.CauseEnvironmentNotReady || failure.Cause.Class != "host" || failure.Cause.Reason == "" {
				t.Fatalf("launch copy error = %v, cause = %+v", err, failure)
			}
			if withdrawal != failure.Cause.Reason {
				t.Errorf("withdrawal = %q, want refusal reason %q", withdrawal, failure.Cause.Reason)
			}
			if _, err := os.Stat(filepath.Join(req.ImageCopyRoot, filepath.Base(req.ViewRoot))); !errors.Is(err, os.ErrNotExist) && !errors.Is(err, syscall.ENOTDIR) {
				t.Fatalf("failed launch copy left a destination: %v", err)
			}
		})
	}
}

func TestSidecarFallbackCarriesViewReason(t *testing.T) {
	cacheRoot := t.TempDir()
	c := NewWithProjectWheels(cacheRoot, nil, &wheelSupportRunner{},
		func(context.Context, string, contract.FileRef, string) error {
			return errors.New("unexpected download")
		}, nil).(*Cache)
	c.public.cloneTree = func(context.Context, string, string) string { return "" }
	sidecar := testImageRecipe(emptyWheelLock())
	writeTestImage(t, c.public, sidecar.Key)
	target := contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}
	extension := &contract.Extension{Digest: "fixture", Variants: []contract.ExtensionVariant{{
		Target: target, Environments: map[string]contract.EnvironmentRecipe{"helper": sidecar},
		Execution: contract.ExecutionSpec{
			Main:     contract.ExecutionMember{Command: []string{"true"}},
			Sidecars: []contract.Sidecar{{Name: "helper", Environment: "helper", Command: []string{"true"}}},
		},
	}}}
	main := contract.EnvironmentRecipe{Build: []string{"/bin/true"}}
	main.Key = RecipeKey(main)
	mustWrite(t, filepath.Join(c.envDir(main.Key), markerFile), fmt.Appendf(nil, `{"key":%q}`, main.Key), 0600)
	var reported string
	act, err := c.Prepare(t.Context(), contract.EnvRequest{
		Recipe:    main,
		Extension: extension, Target: target, SidecarRecipes: []contract.EnvironmentRecipe{sidecar},
		ViewRoot:      filepath.Join(t.TempDir(), "view"),
		ImageCopyRoot: filepath.Join(ProjectWheelCache(cacheRoot), contract.ImageCopiesDir, "attempt"),
		ViewFailed:    func(reason string) { reported = reason },
	})
	if err != nil || len(act.ImageCopies) != 1 || reported == "" || act.ViewReason != reported {
		t.Fatalf("sidecar launch = %+v, withdrawal %q, error %v", act, reported, err)
	}
	c.Release(append(act.SidecarKeys, act.Key)...)
}

func TestWheelViewProofTracksCacheAndAttemptStorage(t *testing.T) {
	c := newCacheWithClock(t.TempDir(), nil, &stepRunner{}, contract.SystemClock{})
	c.project = newCacheAt(ProjectWheelCache(c.root), nil, c.run, c.clock)
	attempts := t.TempDir()
	view := filepath.Join(attempts, "view")
	probes := 0
	for _, cache := range []*Cache{c.public, c.project} {
		cache.cloneTree = func(context.Context, string, string) string {
			probes++
			return "clonefile"
		}
	}
	invalidations := 0
	check := func(want int) {
		t.Helper()
		if err := c.ProbeWheelViews(t.Context(), view, func() { invalidations++ }); err != nil {
			t.Fatal(err)
		}
		if probes != want || invalidations != want/2-1 {
			t.Fatalf("ran %d view probes and invalidated %d proofs, want %d probes and %d invalidations",
				probes, invalidations, want, want/2-1)
		}
	}
	check(2)
	check(2)
	for i, dir := range []string{filepath.Join(c.public.root, publicBuilds), filepath.Join(c.project.root, publicBuilds), attempts} {
		if err := os.Rename(dir, filepath.Join(filepath.Dir(dir), filepath.Base(dir)+".old")); err != nil {
			t.Fatal(err)
		}
		check(4 + 2*i)
		check(4 + 2*i)
	}
}

// A finished image runs from any directory, so nothing in it may depend on
// the one it was built in.
func TestImageForgetsItsBuildDirectory(t *testing.T) {
	image := filepath.Join(t.TempDir(), "image")
	bin := filepath.Join(image, "venv", "bin")
	config := filepath.Join(image, "python", "cpython-3.12", "lib", "python3.12", "_sysconfigdata__linux_.py")
	mustWrite(t, filepath.Join(image, "venv", "pyvenv.cfg"), []byte("home = "+image+"/python/cpython-3.12/bin\nrelocatable = true\n"), 0600)
	mustWrite(t, config, []byte("build_time_vars = {'INCLUDEPY': '"+image+"/python/cpython-3.12/include', 'MAXPATHLEN': 1}\n"), 0600)
	mustWrite(t, filepath.Join(bin, "activate.csh"), []byte("setenv VIRTUAL_ENV "+image+"/venv\n"), 0600)
	mustWrite(t, filepath.Join(bin, "tool"), []byte("#!/bin/sh\nexec \"$(dirname \"$0\")/python\"\n"), 0700)
	if err := forgetBuildPath(image, image); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{filepath.Join(image, "venv", "pyvenv.cfg"), config} {
		if b, err := os.ReadFile(path); err != nil || bytes.Contains(b, []byte(image)) {
			t.Fatalf("%s still names the build directory: %q, %v", filepath.Base(path), b, err)
		}
	}
	out, err := exec.CommandContext(t.Context(), "python3", "-c", "import runpy, sys; v = runpy.run_path(sys.argv[1])['build_time_vars']; "+
		"assert v == {'INCLUDEPY': sys.base_prefix + '/include', 'MAXPATHLEN': 1}, v", config).CombinedOutput()
	if err != nil {
		t.Fatalf("sysconfig does not follow the interpreter: %v\n%s", err, out)
	}
	// Wherever it goes, home names the interpreter there, other images that
	// share the file keep theirs, and the digest stays the same.
	other := filepath.Join(t.TempDir(), "other")
	if err := os.Link(filepath.Join(image, imageConfig), other); err != nil {
		t.Fatal(err)
	}
	want, err := imageTree(t.Context(), image)
	if err != nil {
		t.Fatal(err)
	}
	for _, root := range []string{image, "/somewhere/else"} {
		if err := setImageHome(image, root); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(filepath.Join(image, imageConfig))
		if err != nil || !bytes.HasPrefix(b, []byte("home = "+root+"/python/cpython-3.12/bin\n")) {
			t.Fatalf("home: %q, %v", b, err)
		}
		if got, err := imageTree(t.Context(), image); err != nil || got != want {
			t.Fatalf("the digest depends on where the image is: %v", err)
		}
	}
	if b, err := os.ReadFile(other); err != nil || !bytes.Contains(b, []byte(imageRoot)) {
		t.Fatalf("rewrote a shared file in place: %q, %v", b, err)
	}
	mustWrite(t, filepath.Join(bin, "handmade"), []byte("#!"+image+"/venv/bin/python3\n"), 0700)
	if err := forgetBuildPath(image, image); err == nil || !strings.Contains(err.Error(), "handmade") {
		t.Fatalf("published a script that can only run where it was built: %v", err)
	}
}
