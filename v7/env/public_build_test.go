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
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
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
	cache := newCacheWithClock(t.TempDir(), nil, r, contract.SystemClock{})
	for _, option := range []string{"--index-url=", "--extra-index-url ", " --find-links ", "-i", "-f ", "--index ", "-r ", "-c ", "fixture @ "} {
		t.Run(option, func(t *testing.T) {
			req := contract.EnvRequest{ViewRoot: filepath.Join(home, "view"), Recipe: contract.EnvironmentRecipe{Backend: "uv", Python: python,
				LockFile: "requirements.txt",
				Files:    map[string][]byte{"requirements.txt": []byte(option + index.URL + "/simple/\nfixture==1.0\n")}}}
			if _, err := cache.Prepare(t.Context(), req); !errors.Is(err, contract.ErrPublicViewUnavailable) ||
				!strings.Contains(WheelImageReason(err), "without index, include or source directives") {
				t.Fatalf("requirements with an index or include directive: %v", err)
			}
			if hits.Load() != 0 || len(r.started()) != 0 {
				t.Fatalf("public resolver ran before admission: %d requests, %d starts", hits.Load(), len(r.started()))
			}
		})
	}
	req := contract.EnvironmentRecipe{Backend: "uv", Python: python, LockFile: "requirements.txt",
		Files: map[string][]byte{"requirements.txt": []byte("fixture==1.0 " + "\\\n --hash=sha256:" + strings.Repeat("a", 64))}}
	if reason := publicWheelFinding(req); reason != "" {
		t.Fatalf("ordinary multiline hash pin was rejected: %s", reason)
	}
}

func TestPublicWheelPlanRefusesLocalAndSourceDistributions(t *testing.T) {
	if _, err := parseWheelPlan([]byte("incomplete output"), false, false); !errors.Is(err, contract.ErrPublicEnvironmentBuild) || errors.Is(err, contract.ErrPublicEnvironment) {
		t.Fatalf("malformed tool output should allow retry: %v", err)
	}
	const header = "lock-version = '1.0'\ncreated-by = 'pip'\n[[packages]]\nname = 'fixture'\nversion = '1.0'\n"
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
			_, err := parseWheelPlan([]byte(header+tt.artifact), true, false)
			if (err == nil) != tt.allowed || !tt.allowed && !errors.Is(err, contract.ErrPublicEnvironment) {
				t.Fatalf("wheel admission: %v", err)
			}
		})
	}
}

func TestAuthoredWheelLockAcceptsPip(t *testing.T) {
	// pip 25.3 lock --only-binary=:all: idna==3.10
	const lock = `lock-version = "1.0"
created-by = "pip"

[[packages]]
name = "idna"
version = "3.10"

[[packages.wheels]]
name = "idna-3.10-py3-none-any.whl"
url = "https://files.pythonhosted.org/packages/76/c6/c88e154df9c4e1a2a66ccf0005a88dfb2650c1dffb6f5ce603dfbd452ce3/idna-3.10-py3-none-any.whl"

[packages.wheels.hashes]
sha256 = "946d195a0d259cbba61165e88e65941f16e9b36ea6ddb97f00452bae8b1287d3"
`
	if _, err := ProjectWheelFiles(wheelPlanFile, map[string][]byte{wheelPlanFile: []byte(lock)}); err != nil {
		t.Fatalf("a lock made by pip: %v", err)
	}
}

func TestPublicBuildRecoveryAndCancellation(t *testing.T) {
	req := uvRecipe(t)
	req.Recipe.Key = publicRecipeKey(req.Recipe)
	entered := make(chan contract.ProcessSpec, 1)
	block := make(chan struct{})
	run := &stepRunner{block: block, install: func(s contract.ProcessSpec) error { entered <- s; return nil }}
	t.Cleanup(func() { close(block) })
	cache := newCacheWithClock(t.TempDir(), nil, run, contract.SystemClock{})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := cache.public.preparePublic(ctx, req)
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
	run.orphan = &scriptedProc{done: make(chan contract.Exit, 1), stuck: true}
	reopened := newCacheWithClock(cache.root, nil, run, contract.SystemClock{})
	if reopened.RecoverBuilds(t.Context()); reopened.public.buildStage(req.Recipe.Key) == stage {
		t.Fatal("a new build would use a folder that is still being cleared")
	}
	if _, err := os.Stat(stage); err != nil {
		t.Fatalf("the folder went before its installer exited: %v", err)
	}
	run.orphan.end(contract.Exit{Code: 137, Signaled: true})
	for deadline := time.Now().Add(10 * time.Second); reopened.public.buildStage(req.Recipe.Key) != stage && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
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
	cache := newCacheWithClock(filepath.Join(home, "cache-root"), nil, runner, clock)
	cache.public.cloneTree = testCopyView(t)
	req.Recipe.Key = publicRecipeKey(req.Recipe)

	shared := cache.public.envDir(req.Recipe.Key)
	var before string
	var builds int
	for _, name := range []string{"first", "repeat"} {
		req.ViewRoot = filepath.Join(home, name, "environment")
		view, err := cache.Prepare(t.Context(), req)
		if err != nil {
			t.Fatalf("prepare %s: %v\n%s", name, err, req.Logs)
		}
		if name == "first" {
			before = testTreeDigest(t, shared)
			builds = len(runner.started())
			req.CacheOnly = true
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

func fixturePublicLock(python, source string, wheel []byte) contract.EnvironmentRecipe {
	return contract.EnvironmentRecipe{Backend: "uv", LockFile: "uv.lock", Python: python,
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
	complete := make(chan struct{})
	close(complete)
	server := &wheelServer{listener: fixture.Listener, wheels: map[string]*servedWheel{
		"/" + name: {wheel: directWheel{source: source, filename: name, digest: digest}, file: file, done: complete},
	}}
	for _, tt := range []struct {
		name, line string
		valid      bool
	}{
		{"direct pin", "fixture @ " + source + "#sha256=" + digest, true},
		{"different direct hash", "fixture @ " + source + " --hash=sha256:" + strings.Repeat("0", 64), false},
		{"registry pin", "fixture==1.0 --hash=sha256:" + digest, true},
		{"broker supplies missing hash", "fixture==1.0", true},
		{"different version", "fixture==2.0", false},
		{"unresolved registry pin", "missing==1.0", false},
		{"wrong authored registry hash", "fixture==1.0 \\\n --hash=sha256:" + strings.Repeat("0", 64), false},
		{"mixed duplicate with wrong hash", "fixture==1.0 --hash=sha256:" + strings.Repeat("0", 64) + "\nfixture==1.0", false},
		{"comment cannot hide a hash", "# comment \\\nfixture==1.0 --hash=sha256:" + strings.Repeat("0", 64) + "\nfixture==1.0", false},
		{"bare CR after comment", "# comment\rfixture==1.0 --hash=sha256:" + strings.Repeat("0", 64) + "\rfixture==1.0\r", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			stage := t.TempDir()
			uvRun := func(network bool, args ...string) error {
				direct := strings.Contains(tt.line, " @ ")
				if network != direct || slices.Contains(args, "--offline") == direct {
					t.Fatal("only direct URL pin verification needs the local broker")
				}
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

func TestWarmPublicImageRefreshesLastUsed(t *testing.T) {
	req := uvRecipe(t)
	req.Recipe.Key = publicRecipeKey(req.Recipe)
	clock := contract.NewFakeClock(time.Unix(1_000_000, 0))
	cache := newCacheWithClock(t.TempDir(), nil, nil, clock)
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

	for _, name := range []string{"image lookup", "private view"} {
		t.Run(name, func(t *testing.T) {
			clock.Advance(time.Hour)
			if name == "private view" {
				req.ViewRoot = filepath.Join(t.TempDir(), "view")
				req.CacheOnly = true
			}
			act, err := cache.public.preparePublic(t.Context(), req)
			if errors.Is(err, contract.ErrPublicViewUnavailable) {
				t.Skip("test volume cannot clone or reflink files")
			}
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

func TestPublicBuildCanRetryUVFailuresWithCleanPinInterpreter(t *testing.T) {
	for _, fail := range []string{"compile", "install", "pins.txt"} {
		t.Run(fail, func(t *testing.T) {
			req := uvRecipe(t)
			req.Recipe.Key = publicRecipeKey(req.Recipe)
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
			cache := newCacheWithClock(t.TempDir(), nil, runner, contract.SystemClock{})
			if _, err := cache.public.preparePublic(t.Context(), req); !errors.Is(err, temporary) || errors.Is(err, contract.ErrPublicEnvironment) {
				t.Fatalf("temporary failure must allow image building to retry: %v", err)
			}
			act, err := cache.public.preparePublic(t.Context(), req)
			if err != nil || !checkedPins {
				t.Fatalf("retried requirements build: checked pins=%v, err=%v", checkedPins, err)
			}
			cache.Release(act.Key)
		})
	}
}

func TestPublicViewUnavailableBeforeBuild(t *testing.T) {
	req := uvRecipe(t)
	runner := &stepRunner{}
	cache := NewWithProjectWheels(t.TempDir(), nil, runner, nil, nil).(*Cache)
	req.ViewRoot = filepath.Join(t.TempDir(), "view")
	pixi := req
	pixi.Recipe = contract.EnvironmentRecipe{Backend: "pixi", LockFile: "pixi.lock"}
	if _, err := cache.Prepare(t.Context(), pixi); !errors.Is(err, contract.ErrPublicViewUnavailable) ||
		!strings.Contains(WheelImageReason(err), "Pixi installs privately") {
		t.Fatalf("unexpected Pixi status reason: %v", err)
	}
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
	req.Recipe.Key = publicRecipeKey(req.Recipe)
	if _, err := cache.public.preparePublic(t.Context(), req); !errors.Is(err, contract.ErrPublicViewUnavailable) {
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
		if _, err := scope.preparePublic(t.Context(), req); !errors.Is(err, contract.ErrPublicViewUnavailable) {
			t.Fatalf("disposable probe lost fallback: %v", err)
		}
		want := ViewProbe{scope.root, req.ViewRoot, req.ViewLeaseRoot, req.Isolation}
		if len(probes) != 1 || probes[0] != want || called || len(runner.record()) != 0 {
			t.Fatalf("want only probe %+v, got %+v, journal=%t runs=%v", want, probes, called, runner.record())
		}
	}
}

func TestCacheOnlyPublicViewDoesNotWaitOnBuild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := uvRecipe(t)
		req.CacheOnly = true
		req.ViewRoot = filepath.Join(t.TempDir(), "view")
		cache := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{})
		unlock := cache.public.lockKey(publicRecipeKey(req.Recipe))
		defer unlock()
		result := make(chan error, 1)
		go func() {
			_, err := cache.Prepare(t.Context(), req)
			result <- err
		}()
		synctest.Wait()
		select {
		case err := <-result:
			if !errors.Is(err, contract.ErrPublicViewUnavailable) {
				t.Fatalf("cache-only view returned %v", err)
			}
		default:
			t.Fatal("cache-only view waited for the build lock")
		}
	})
}

func TestColdViewFailureExplainsOrdinaryInstall(t *testing.T) {
	req := uvRecipe(t)
	req.ViewRoot = filepath.Join(t.TempDir(), "view")
	runner := &stepRunner{}
	c := newCacheWithClock(t.TempDir(), nil, runner, contract.SystemClock{})
	c.public.cloneTree = func(context.Context, string, string) string { return "" }
	act, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Release(act.Key)
	if act.View != nil || act.Dir != c.envDir(RecipeKey(req.Recipe)) || len(runner.record()) == 0 {
		t.Fatalf("expected an ordinary install, got %+v", act)
	}
	if want := WheelImageReason(contract.ErrPublicViewUnavailable); want == "" || act.ViewReason != want {
		t.Fatalf("missing view failure reason: got %q, want %q", act.ViewReason, want)
	}
}

func TestColdPublicViewUsesOrdinaryDiskAdmission(t *testing.T) {
	for _, scope := range []string{"attempt-local", "shared-warm", "shared-cold", "public-evicted"} {
		t.Run(scope, func(t *testing.T) {
			req := uvRecipe(t)
			req.ViewRoot = filepath.Join(t.TempDir(), "view")
			key := RecipeKey(req.Recipe)
			need := &sweeper{}
			runner := &stepRunner{}
			cache := newCacheWithClock(t.TempDir(), need, runner, contract.SystemClock{})
			runner.install = func(s contract.ProcessSpec) error {
				if strings.HasPrefix(s.Workdir, filepath.Join(cache.public.root, publicBuilds)+string(os.PathSeparator)) {
					if !slices.Equal(need.needs, []uint64{123}) {
						t.Errorf("public installer disk admission = %v, want [123]", need.needs)
					}
					return errors.New("public installer refused the recipe")
				}
				return nil
			}
			req.RecordPublicEnvironment = func(string) error {
				if scope == "attempt-local" || scope == "shared-warm" {
					t.Errorf("unexpected public build in %s", scope)
				}
				return nil
			}
			cache.public.cloneTree = func(context.Context, string, string) string { return "clonefile" }
			if scope == "public-evicted" { // no ordinary build exists
				if err := os.MkdirAll(cache.public.root, 0700); err != nil {
					t.Fatal(err)
				}
				cache.public.recordBytes(publicRecipeKey(req.Recipe), 123)
			} else {
				cache.recordBytes(key, 123)
			}
			switch scope {
			case "attempt-local":
				req.PrivateRoot = filepath.Join(t.TempDir(), "private")
			case "shared-warm":
				b, err := json.Marshal(marker{Key: key})
				if err != nil {
					t.Fatal(err)
				}
				mustWrite(t, filepath.Join(cache.envDir(key), markerFile), b, 0600)
			}
			var wantErr error
			if scope == "attempt-local" {
				wantErr = contract.ErrPublicViewUnavailable
			}
			act, err := cache.Prepare(t.Context(), req)
			if !errors.Is(err, wantErr) {
				t.Errorf("prepare returned %v, want %v", err, wantErr)
			}
			if scope != "attempt-local" && act.Dir != cache.envDir(key) {
				t.Errorf("ordinary shared activation = %+v", act)
			}
			var want []uint64
			if scope == "shared-cold" || scope == "public-evicted" {
				want = []uint64{123, 123}
			}
			if !slices.Equal(need.needs, want) {
				t.Fatalf("disk admission = %v, want %v", need.needs, want)
			}
		})
	}
}

type overlayViewRunner struct {
	contract.Runner
	probe func(contract.EnvironmentOverlay, string) error
}

func (r overlayViewRunner) PrepareOverlay(_ context.Context, view *contract.EnvironmentOverlay, _, isolation string) error {
	return r.probe(*view, isolation)
}

// A guest's Python has to be the one the lending machine's own jobs get.
func TestALentEnvironmentIsTheOneTheMachineUses(t *testing.T) {
	req := uvRecipe(t)
	req.Isolation, req.Lent = "sandboxed", true
	cache := newCacheWithClock(t.TempDir(), nil, overlayViewRunner{}, contract.SystemClock{})
	key := publicRecipeKey(req.Recipe)
	image := cache.public.envDir(key)
	stamp, err := json.Marshal(marker{Key: key, Public: true, WheelRecordsChecked: true, Activation: map[string]string{"VIRTUAL_ENV": "venv"}})
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(image, markerFile), stamp, 0600)
	act, err := cache.Prepare(t.Context(), req)
	if err != nil || act.Dir != image || act.Key != key {
		t.Fatalf("lent %+v, %v; the machine's own jobs use %s", act, err, image)
	}
	cache.Release(act.Key)

	// Where the machine builds its images apart, its jobs use that one instead.
	req.Recipe = sourceLockFixture(t, "registry")
	req.Recipe.Key, req.Recipe.ImageKey, req.CacheOnly = RecipeKey(req.Recipe), isolatedImageKey(req.Recipe, "fixture"), true
	cache.run = apartRunner{}
	cache.project = newCacheAt(ProjectWheelCache(cache.root), nil, cache.run, cache.clock)
	cache.buildsIsolated.Store(true)
	home, err := cache.isolatedImageCache(req.Recipe.SelectImage())
	if err != nil {
		t.Fatal(err)
	}
	key = req.Recipe.ImageKey
	image = home.envDir(key)
	stamp, err = json.Marshal(marker{Key: key, IsolatedBuild: true, WheelRecordsChecked: true, Activation: map[string]string{"VIRTUAL_ENV": "venv"}})
	if err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(image, markerFile), stamp, 0600)
	if act, err = cache.Prepare(t.Context(), req); err != nil || act.Dir != image || act.Key != key {
		t.Fatalf("lent %+v, %v; the machine's own jobs use %s", act, err, image)
	}
	cache.Release(act.Key)
}

type apartRunner struct{ overlayViewRunner }

func (apartRunner) IsolatesBuilds() bool { return true }

func TestWarmPublicViewSelection(t *testing.T) {
	mountErr := errors.New("mount environment overlay: invalid argument")
	for _, tt := range []struct {
		name, clone, want string
		overlay           bool
	}{
		{name: "prefer reflink", clone: "reflink", want: "reflink", overlay: true},
		{name: "try overlay after failed reflink", want: "overlayfs", overlay: true},
		{name: "use ordinary path when both fail"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			req := uvRecipe(t)
			req.CacheOnly = true
			req.Isolation = "sandboxed"
			req.ViewRoot = filepath.Join(t.TempDir(), "view")
			key := publicRecipeKey(req.Recipe)
			var calls []string
			runner := overlayViewRunner{probe: func(view contract.EnvironmentOverlay, isolation string) error {
				calls = append(calls, "overlay")
				if exists(view.Root) || view.Root != req.ViewRoot || isolation != req.Isolation {
					t.Fatalf("overlay did not receive a fresh attempt-owned root: %+v", view)
				}
				mustWrite(t, filepath.Join(view.Root, "upper", "sample"), nil, 0600)
				if !tt.overlay {
					return mountErr
				}
				return nil
			}}
			cache := newCacheWithClock(t.TempDir(), nil, runner, contract.SystemClock{})
			image := cache.public.envDir(key)
			stamp, err := json.Marshal(marker{Key: key, Public: true, WheelRecordsChecked: true,
				Activation: map[string]string{"VIRTUAL_ENV": "venv"}})
			if err != nil {
				t.Fatal(err)
			}
			mustWrite(t, filepath.Join(image, markerFile), stamp, 0600)
			cache.public.cloneTree = func(_ context.Context, from, to string) string {
				calls = append(calls, "clone")
				if from != image || to != req.ViewRoot {
					t.Fatalf("clone paths: %s -> %s", from, to)
				}
				mustWrite(t, filepath.Join(to, "venv", "pyvenv.cfg"), nil, 0600)
				mustWrite(t, filepath.Join(to, "venv", "bin", "python"), nil, 0700)
				return tt.clone
			}
			act, err := cache.Prepare(t.Context(), req)
			if tt.clone != "" {
				if !slices.Equal(calls, []string{"clone"}) {
					t.Fatalf("reflink calls: %v", calls)
				}
			} else if !slices.Equal(calls, []string{"clone", "overlay"}) {
				t.Fatalf("view selection calls: %v", calls)
			}
			if tt.want == "" {
				if !errors.Is(err, contract.ErrPublicViewUnavailable) || !errors.Is(err, mountErr) || exists(req.ViewRoot) {
					t.Fatalf("no view = %+v, %v", act, err)
				}
				return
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
	for _, isolated := range []bool{false, true} {
		t.Run(fmt.Sprintf("isolated=%t", isolated), func(t *testing.T) {
			cacheRoot := t.TempDir()
			c := newCacheAt(filepath.Join(cacheRoot, publicCacheDir), nil, nil, contract.SystemClock{})
			c.cloneTree = func(context.Context, string, string) string { return "" }
			r := contract.EnvironmentRecipe{Key: strings.Repeat("a", 64), LockFile: "pylock.toml"}
			if isolated {
				r.ImageKey, r.LockFile = r.Key, "uv.lock"
			}
			image := c.envDir(r.Key)
			stamp, err := json.Marshal(marker{Key: r.Key, Public: !isolated, IsolatedBuild: isolated,
				WheelRecordsChecked: true, Activation: map[string]string{"VIRTUAL_ENV": "venv"}})
			if err != nil {
				t.Fatal(err)
			}
			mustWrite(t, filepath.Join(image, markerFile), stamp, 0600)
			mustWrite(t, filepath.Join(image, "venv", "bin", "python"), []byte("fixture"), 0700)
			mustWrite(t, filepath.Join(image, "venv", "pyvenv.cfg"), []byte("home = "+image+"\n"), 0600)
			view := filepath.Join(t.TempDir(), "view")
			copyRoot := filepath.Join(ProjectWheelCache(cacheRoot), contract.ImageCopiesDir, "attempt")
			var reported string
			var journaled bool
			act, err := c.preparePublic(t.Context(), contract.EnvRequest{Recipe: r, CacheOnly: true, ViewRoot: view, ImageCopyRoot: copyRoot,
				ViewFailed: func(reason string) { reported = reason }, RecordPublicEnvironment: func(string) error { journaled = true; return nil }})
			dest := filepath.Join(copyRoot, filepath.Base(view))
			if err != nil || act.Dir != dest || !slices.Equal(act.ImageCopies, []string{dest}) || act.Overlay != nil || act.View != nil ||
				act.ViewReason == "" || reported != act.ViewReason {
				t.Fatalf("attempt-local activation = %+v, %v", act, err)
			}
			if journaled {
				t.Error("fallback journaled a pre-existing image as a retained launch artifact")
			}
			cfg, err := os.ReadFile(filepath.Join(dest, "venv", "pyvenv.cfg"))
			if err != nil || string(cfg) != "home = "+dest+"\n" {
				t.Fatalf("attempt-local config = %q, %v", cfg, err)
			}
			mustWrite(t, filepath.Join(dest, "venv", "bin", "python"), []byte("changed"), 0700)
			original, err := os.ReadFile(filepath.Join(image, "venv", "bin", "python"))
			if err != nil || string(original) != "fixture" {
				t.Fatalf("copy changed retained image = %q, %v", original, err)
			}
			c.Release(act.Key)
		})
	}
}

func TestColdWheelImageJournalsOnlyTheBuildBeforeLaunchFallback(t *testing.T) {
	req := uvRecipe(t)
	req.Recipe.LockFile = wheelPlanFile
	req.Recipe.Files = map[string][]byte{
		wheelPlanFile: []byte("lock-version = '1.0'\ncreated-by = 'uv'\npackages = []\n"),
	}
	req.Recipe.Key = publicRecipeKey(req.Recipe)
	req.ViewRoot = filepath.Join(t.TempDir(), "view")
	var events []string
	req.RecordPublicEnvironment = func(key string) error {
		if key != req.Recipe.Key {
			t.Fatalf("journaled image %q", key)
		}
		events = append(events, "journal")
		return nil
	}
	req.ViewFailed = func(string) { events = append(events, "withdraw") }
	req.ResetImageCopies = func() error {
		events = append(events, "clear previous copies")
		return nil
	}
	installerError := errors.New("installer failed")
	var buildError error
	runner := &stepRunner{install: func(s contract.ProcessSpec) error {
		if slices.Contains(s.Command, "venv") {
			prefix := s.Command[len(s.Command)-1]
			mustWrite(t, filepath.Join(prefix, "bin", "python"), nil, 0700)
			mustWrite(t, filepath.Join(prefix, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
			return os.MkdirAll(filepath.Join(prefix, "lib", "python3.12", "site-packages"), 0700)
		}
		events = append(events, "install")
		return buildError
	}}
	cache := newCacheWithClock(t.TempDir(), nil, runner, contract.SystemClock{})
	req.ImageCopyRoot = filepath.Join(ProjectWheelCache(cache.root), contract.ImageCopiesDir, "attempt")
	cache.public.cloneTree = func(context.Context, string, string) string {
		events = append(events, "view")
		return ""
	}
	req.CacheOnly = true
	_, err := cache.public.preparePublic(t.Context(), req)
	if err == nil || len(events) != 0 {
		t.Fatalf("missing cache-only image produced events %v and error %v", events, err)
	}
	req.CacheOnly, buildError = false, installerError
	if _, err := cache.public.preparePublic(t.Context(), req); !errors.Is(err, installerError) ||
		!slices.Equal(events, []string{"journal", "install"}) {
		t.Fatalf("failed build produced events %v and error %v", events, err)
	}
	events, buildError = nil, nil
	act, err := cache.public.preparePublic(t.Context(), req)
	if err != nil || len(act.ImageCopies) != 1 || !slices.Equal(events, []string{"journal", "install", "view", "withdraw", "clear previous copies"}) {
		t.Fatalf("successful build and fallback produced %+v, events %v and error %v", act, events, err)
	}
	defer cache.Release(act.Key)
	_, artifacts, err := PublicRetention(cache.root, act.Key)
	if err != nil || !slices.Equal(artifacts, []string{"environment:sha256:" + act.Key}) {
		t.Fatalf("published image retention evidence = %v, %v", artifacts, err)
	}
	synctest.Test(t, func(t *testing.T) {
		req := contract.EnvRequest{Recipe: req.Recipe, CacheOnly: true}
		// Open the published cache in the bubble so the key gate belongs
		// to the same scheduler as the waiter.
		warmCache := newCacheAt(cache.public.root, nil, nil, contract.SystemClock{})
		unlock := warmCache.lockKey(req.Recipe.Key)
		result := make(chan error, 1)
		go func() {
			warm, err := warmCache.preparePublic(t.Context(), req)
			if err == nil {
				warmCache.Release(warm.Key)
			}
			result <- err
		}()
		synctest.Wait()
		select {
		case err := <-result:
			unlock()
			t.Fatalf("required cache-only image returned before lock release: %v", err)
		default:
		}
		unlock()
		if err := <-result; err != nil {
			t.Fatalf("required image unavailable after lock release: %v", err)
		}
	})
}

func TestAttemptOnlyWheelBuildSkipsSharedImages(t *testing.T) {
	req := uvRecipe(t)
	req.Recipe.LockFile = wheelPlanFile
	req.Recipe.Files = map[string][]byte{
		wheelPlanFile: []byte("lock-version = '1.0'\ncreated-by = 'uv'\npackages = []\n"),
	}
	req.Recipe.Key = publicRecipeKey(req.Recipe)
	runner := &wheelSupportRunner{}
	builds := 0
	runner.install = func(s contract.ProcessSpec) error {
		if slices.Contains(s.Command, "venv") {
			builds++
			prefix := s.Command[len(s.Command)-1]
			mustWrite(t, filepath.Join(prefix, "bin", "python"), nil, 0700)
			mustWrite(t, filepath.Join(prefix, "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
			return os.MkdirAll(filepath.Join(prefix, "lib", "python3.12", "site-packages"), 0700)
		}
		return nil
	}
	cache := NewWithProjectWheels(t.TempDir(), nil, runner, func(context.Context, string, contract.FileRef, string) error {
		return errors.New("unexpected project wheel download")
	}, nil).(*Cache)
	for i := 1; i <= 2; i++ {
		req.AttemptOnly, req.PrivateRoot = true, t.TempDir()
		act, err := cache.Prepare(t.Context(), req)
		if err != nil || builds != i || act.Dir != filepath.Join(req.PrivateRoot, publicCacheDir, envsDir, req.Recipe.Key) || act.View != nil || len(act.HeldKeys) != 0 {
			t.Fatalf("private image %d: %+v, builds %d, %v", i, act, builds, err)
		}
		if len(cache.Ready(contract.Inventory{})) != 0 || len(cache.public.Entries()) != 0 || len(cache.project.Entries()) != 0 {
			t.Fatal("published an attempt image or its downloads to another job")
		}
	}
}

type wheelSupportRunner struct{ stepRunner }

func (*wheelSupportRunner) ProtectsWheelImages() bool { return true }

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
			recipe := contract.EnvironmentRecipe{LockFile: wheelPlanFile, Python: "3.12",
				Files: map[string][]byte{wheelPlanFile: []byte("lock-version = '1.0'\ncreated-by = 'uv'\npackages = []\n")}}
			key := publicRecipeKey(recipe)
			image := c.public.envDir(key)
			mustWrite(t, filepath.Join(image, markerFile), fmt.Appendf(nil, `{"key":%q,"public":true,"wheel_records_checked":true}`, key), 0600)
			mustWrite(t, filepath.Join(image, "venv", "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
			mustWrite(t, filepath.Join(image, "venv", "bin", "python"), nil, 0700)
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
			defer c.Release(act.HeldKeys...)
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
			c.Release(act.HeldKeys...)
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
		{name: "copied Python environment is incomplete", err: os.ErrNotExist, setup: func(t *testing.T, source string, _ *contract.EnvRequest) {
			mustWrite(t, filepath.Join(source, "package"), []byte("fixture"), 0600)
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
	sidecar := contract.EnvironmentRecipe{LockFile: wheelPlanFile, Python: "3.12",
		Files: map[string][]byte{wheelPlanFile: []byte("lock-version = '1.0'\ncreated-by = 'uv'\npackages = []\n")}}
	sidecar.Key = publicRecipeKey(sidecar)
	image := c.public.envDir(sidecar.Key)
	mustWrite(t, filepath.Join(image, markerFile), []byte(`{"key":"`+sidecar.Key+`","public":true,"wheel_records_checked":true}`), 0600)
	mustWrite(t, filepath.Join(image, "venv", "pyvenv.cfg"), []byte("home = /usr/bin\n"), 0600)
	mustWrite(t, filepath.Join(image, "venv", "bin", "python"), nil, 0700)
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
	c.Release(act.HeldKeys...)
}

func TestPrivateExtensionKeepsSharedMainHold(t *testing.T) {
	runner := &wheelSupportRunner{}
	setupErr := errors.New("setup failed")
	runner.install = func(s contract.ProcessSpec) error {
		if s.Command[0] == "setup" {
			return setupErr
		}
		return nil
	}
	c := NewWithProjectWheels(t.TempDir(), nil, runner, func(context.Context, string, contract.FileRef, string) error {
		return errors.New("unexpected wheel download")
	}, nil).(*Cache)
	sidecar := contract.EnvironmentRecipe{LockFile: wheelPlanFile, Python: "3.12",
		Files: map[string][]byte{wheelPlanFile: []byte("lock-version = '1.0'\ncreated-by = 'uv'\npackages = []\n")}}
	sidecarKey := publicRecipeKey(sidecar)
	mustWrite(t, filepath.Join(c.public.envDir(sidecarKey), markerFile),
		fmt.Appendf(nil, `{"key":%q,"public":true,"wheel_records_checked":true}`, sidecarKey), 0600)
	main := contract.EnvironmentRecipe{Build: []string{"/bin/true"}, Files: map[string][]byte{"extension/input": []byte("fixture")}}
	shared, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: main})
	if err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(shared.Dir, "extension", "input")
	checkReader := func() {
		t.Helper()
		if got, err := os.ReadFile(input); err != nil || string(got) != "fixture" {
			t.Fatalf("running shared job lost its input: %q, %v", got, err)
		}
	}
	target := contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cpu"}
	x := &contract.Extension{Digest: "fixture", Variants: []contract.ExtensionVariant{{
		Target: target, Setup: []string{"setup"}, Environments: map[string]contract.EnvironmentRecipe{"helper": sidecar},
		Execution: contract.ExecutionSpec{
			Main:     contract.ExecutionMember{Command: []string{"true"}},
			Sidecars: []contract.Sidecar{{Name: "helper", Environment: "helper", Command: []string{"true"}}},
		},
	}}}
	req := contract.EnvRequest{Recipe: main, Target: target, Extension: x,
		PrivateRoot: t.TempDir(), SidecarRecipes: []contract.EnvironmentRecipe{sidecar}}
	if _, err := c.Prepare(t.Context(), req); !errors.Is(err, setupErr) {
		t.Fatalf("extension setup error = %v, want %v", err, setupErr)
	}
	_ = c.Remove(t.Context(), shared.Key)
	checkReader()
	for _, entry := range c.public.Entries() {
		if entry.Key == sidecarKey && entry.InUse {
			t.Fatal("failed private setup leaked its sidecar hold")
		}
	}
	runner.install = nil
	private, err := c.Prepare(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if private.Key != shared.Key || !slices.Equal(private.HeldKeys, []string{sidecarKey}) {
		t.Fatalf("private main key = %q, shared main key = %q, shared holds = %v", private.Key, shared.Key, private.HeldKeys)
	}
	if err := c.public.Remove(t.Context(), sidecarKey); err == nil {
		t.Fatal("evicted the image still held by the private extension's sidecar")
	}
	c.Release(private.HeldKeys...)
	_ = c.Remove(t.Context(), shared.Key)
	checkReader()
	if err := c.public.Remove(t.Context(), sidecarKey); err != nil {
		t.Fatalf("releasing the private extension leaked its sidecar hold: %v", err)
	}
	c.Release(shared.HeldKeys...)
	if err := c.Remove(t.Context(), shared.Key); err != nil {
		t.Fatalf("releasing the shared activation did not enable eviction: %v", err)
	}
	if _, err := os.Stat(input); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("released shared input still exists: %v", err)
	}
}

func TestOrdinaryPythonLockExplainsMissingImage(t *testing.T) {
	for _, tc := range []struct {
		lock, reason string
		files        map[string][]byte
	}{
		{"requirements.txt", "shared requirements builds need sha-256 pins", map[string][]byte{"requirements.txt": []byte("fixture==1.0\n")}},
		{"uv.lock", "shared uv.lock builds need verified public registry wheels", map[string][]byte{
			"uv.lock":        []byte("version = 1\n[[package]]\nname = 'fixture'\nsource = {registry = 'https://pypi.org/simple'}\nsdist = {url = 'https://files.pythonhosted.org/fixture.tar.gz', hash = 'sha256:" + strings.Repeat("a", 64) + "'}\n"),
			"pyproject.toml": []byte("[project]\nname = 'job'\n"),
		}},
	} {
		t.Run(tc.lock, func(t *testing.T) {
			cache := newCacheWithClock(t.TempDir(), nil, &stepRunner{}, contract.SystemClock{})
			req := contract.EnvRequest{Recipe: contract.EnvironmentRecipe{Backend: "uv", Python: "3.12", LockFile: tc.lock, Files: tc.files},
				ViewRoot: filepath.Join(t.TempDir(), "view"), PrivateRoot: t.TempDir()}
			if publicPythonRecipe(req.Recipe) {
				t.Fatal("the recipe qualified for an ordinary retained install")
			}
			if _, err := cache.Prepare(t.Context(), req); !errors.Is(err, contract.ErrPublicViewUnavailable) ||
				!strings.Contains(strings.ToLower(WheelImageReason(err)), tc.reason) {
				t.Fatalf("image decision: %v", err)
			}
		})
	}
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

func TestFailedOrdinaryBuildKeepsWheelImageReason(t *testing.T) {
	req := uvRecipe(t)
	req.ViewRoot = filepath.Join(t.TempDir(), "view")
	viewErr, ordinaryErr := errors.New("image build refused"), errors.New("ordinary build refused")
	runner := &stepRunner{}
	c := newCacheWithClock(t.TempDir(), nil, runner, contract.SystemClock{})
	c.public.cloneTree = func(context.Context, string, string) string { return "clonefile" }
	attemptedImage := false
	runner.install = func(s contract.ProcessSpec) error {
		if strings.HasPrefix(s.Workdir, filepath.Join(c.public.root, publicBuilds)+string(os.PathSeparator)) {
			attemptedImage = true
			return viewErr
		}
		return ordinaryErr
	}
	act, err := c.Prepare(t.Context(), req)
	if !attemptedImage || !errors.Is(err, ordinaryErr) || act.ViewReason != "verified wheel preparation failed. Check the attempt log" {
		t.Fatalf("tried image = %t, ordinary build error = %v, view reason = %q", attemptedImage, err, act.ViewReason)
	}
}

// A stat of a build disk whose server has stalled never returns, so the
// clear-up can't report itself. The worker still says what it waits for.
func TestLeftoverOnAStalledDiskIsReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{})
		stage := filepath.Join(c.public.root, publicBuilds, strings.Repeat("a", 64))
		done := c.public.leaveBehind(stage)
		answers := make(chan struct{})
		go func() {
			if c.public.recoverStage(t.Context(), stage, func(context.Context) error { <-answers; return nil }) {
				done()
			}
		}()
		time.Sleep(2 * leftoverRetry)
		synctest.Wait()
		if l := c.Leftovers(); len(l) != 1 || l[0].Reason == "" {
			t.Fatalf("a stalled leftover is not reported: %+v", l)
		}
		close(answers)
		synctest.Wait()
		if l := c.Leftovers(); len(l) != 0 {
			t.Fatalf("a cleared leftover is still reported: %+v", l)
		}
	})
}
