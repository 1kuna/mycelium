package env

import (
	"archive/zip"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/v7/contract"
)

type wheelTransport func(*http.Request) (*http.Response, error)

func (f wheelTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestInterruptedDirectWheelDownloadIsRemoved(t *testing.T) {
	root := t.TempDir()
	c := New(root, nil, nil).(*Cache)
	dir := filepath.Join(c.public.envDir(strings.Repeat("a", 64)), stagedWheelDir)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	partial := filepath.Join(dir, wheelDownloadFile+"-partial")
	if err := os.WriteFile(partial, []byte("unverified download"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.PruneRetired(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(partial); !os.IsNotExist(err) {
		t.Fatalf("interrupted download remains: %v", err)
	}
}

func TestDirectWheelCache(t *testing.T) {
	const body = "wheel fixture"
	sum := sha256.Sum256([]byte(body))
	digest := hex.EncodeToString(sum[:])
	const wheel = "package-1.0-py3-none-any.whl"
	const source = "https://files.pythonhosted.org/packages/" + wheel
	const mirror = "https://download.pytorch.org/whl/" + wheel
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })

	for _, tc := range []struct {
		name, pin, redirect, wantError string
		status                         int
		privateFallback                bool
	}{
		{name: "verified"},
		{name: "mismatch", pin: strings.Repeat("a", 64), wantError: "SHA-256 mismatch", privateFallback: true},
		{name: "private redirect", redirect: "https://registry.invalid/" + wheel, wantError: "redirected outside the HTTPS allowlist", privateFallback: true},
		{name: "rate limited", status: http.StatusTooManyRequests, wantError: "HTTP 429"},
		{name: "upstream unavailable", status: http.StatusServiceUnavailable, wantError: "HTTP 503"},
		{name: "public redirect", redirect: mirror},
		{name: "GitHub release redirect", redirect: "https://release-assets.githubusercontent.com/artifact?sig=fixture"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotURLs []string
			http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
				gotURLs = append(gotURLs, r.URL.String())
				switch r.URL.String() {
				case source, mirror, tc.redirect, "https://github.com/org/project/releases/download/v1/" + wheel:
				default:
					return nil, errors.New("unexpected download destination")
				}
				if r.URL.String() != tc.redirect && tc.redirect != "" {
					return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {tc.redirect}}, Body: http.NoBody}, nil
				}
				if tc.status != 0 {
					return &http.Response{StatusCode: tc.status, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			req := uvRecipe(t)
			pin := tc.pin
			if pin == "" {
				pin = digest
			}
			recipe := func(source string) contract.EnvironmentRecipe {
				r := req.Recipe
				r.Files = map[string][]byte{"requirements.txt": []byte("package @ " + source + "#sha256=" + pin + "\n")}
				r.PublicPackages, r.PublicDirectWheels = publicPythonRecipe(r)
				r.Key = RecipeKey(r)
				return r
			}
			root := t.TempDir()
			run := &stepRunner{install: func(s contract.ProcessSpec) error {
				if s.Command[1] != "pip" {
					return nil
				}
				b, err := os.ReadFile(filepath.Join(s.Workdir, "requirements.txt"))
				if err != nil {
					return err
				}
				parts := strings.Fields(string(b))
				resp, err := (&http.Client{Transport: original}).Get(parts[2])
				if err != nil {
					return err
				}
				defer resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					return errors.New("installer could not fetch wheel")
				}
				_, err = io.Copy(io.Discard, resp.Body)
				return err
			}}
			c := New(root, nil, run)
			initialSource := source
			if tc.name == "GitHub release redirect" {
				initialSource = "https://github.com/org/project/releases/download/v1/" + wheel
			}
			req.Recipe = recipe(initialSource)
			act, err := c.Prepare(t.Context(), req)
			key := "downloads/public-wheels/" + pin
			cached := filepath.Join(root, PublicCacheDir, key)
			if tc.wantError != "" {
				var cause *contract.CauseError
				message := ""
				if errors.As(err, &cause) {
					message = cause.Cause.Reason
				} else if err != nil {
					message = err.Error()
				}
				if !strings.Contains(message, tc.wantError) {
					t.Fatalf("prepare = %v, want %q", err, tc.wantError)
				}
				if errors.Is(err, contract.ErrPublicEnvironment) != tc.privateFallback {
					t.Fatalf("prepare = %v, attempt-local fallback should be %v", err, tc.privateFallback)
				}
				if _, err := os.Stat(cached); !os.IsNotExist(err) {
					t.Fatalf("unverified wheel reached cache: %v", err)
				}
				if ready := c.Ready(contract.Inventory{}); len(ready) != 0 {
					t.Fatalf("unverified environment is ready: %v", ready)
				}
				if entries := c.(*Cache).Entries(); len(entries) != 0 {
					t.Fatalf("unverified build or wheel remains: %v", entries)
				}
				if len(gotURLs) != 1 {
					t.Fatalf("unexpected installer steps or downloads: %v, %v", run.record(), gotURLs)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			c.Release(act.Key)
			downloads := len(gotURLs)
			if downloads == 0 || downloads > 2 || (downloads == 2) != (tc.redirect != "") {
				t.Fatalf("unexpected download chain: %v", gotURLs)
			}
			if data, err := os.ReadFile(cached); err != nil || string(data) != body {
				t.Fatalf("digest entry = %q, %v", data, err)
			}
			if tc.name == "verified" {
				lock := []byte(`version = 1
[[package]]
name = "package"
source = {url = "` + source + `"}
wheels = [{url = "` + source + `", hash = "sha256:` + digest + `", size = 1}]
`)
				wheels, ok := publicUVLock(lock, []byte("[project]\nname = 'fixture'\n"))
				if !ok || len(wheels) != 1 {
					t.Fatal("lock with advisory size is ineligible")
				}
				f, err := c.(*Cache).public.openDirectWheel(t.Context(), wheels[source], t.TempDir())
				if err != nil {
					t.Fatalf("lock size overrode the digest: %v", err)
				}
				f.Close()
				if len(gotURLs) != downloads {
					t.Fatal("wrong lock size caused a re-download")
				}
			}
			// A different recipe and URL need a new install, but use the
			// already-verified bytes for the same digest.
			req.Recipe = recipe(mirror)
			second, err := c.Prepare(t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			c.Release(second.Key)
			if second.Key == act.Key || len(gotURLs) != downloads {
				t.Fatalf("expected distinct environments to share one wheel: %q, %q, %v", act.Key, second.Key, gotURLs)
			}
			for _, corrupt := range []string{"different bytes", "different size", "symlink", "directory"} {
				if err := os.Remove(cached); err != nil {
					t.Fatal(err)
				}
				var err error
				switch corrupt {
				case "different bytes":
					err = os.WriteFile(cached, []byte(strings.Repeat("x", len(body))), 0600)
				case "different size":
					err = os.WriteFile(cached, nil, 0600)
				case "symlink":
					target := filepath.Join(t.TempDir(), wheel)
					if err := os.WriteFile(target, []byte(body), 0600); err != nil {
						t.Fatal(err)
					}
					err = os.Symlink(target, cached)
				case "directory":
					err = os.Mkdir(cached, 0700)
				}
				if err != nil {
					t.Fatal(err)
				}
				req.Recipe = recipe(mirror)
				req.Recipe.Files["requirements.txt"] = []byte("package @ " + mirror + "#sha256=" + pin + " # " + corrupt + "\n")
				req.Recipe.Key = RecipeKey(req.Recipe)
				third, err := c.Prepare(t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				c.Release(third.Key)
				info, err := os.Lstat(cached)
				if err != nil || !info.Mode().IsRegular() {
					t.Fatalf("%s: repaired cache entry was not a regular file: %v", corrupt, err)
				}
				if data, err := os.ReadFile(cached); err != nil || string(data) != body {
					t.Fatalf("%s: corrupt hit was reused: %q, %v", corrupt, data, err)
				}
			}
			if err := c.(*Cache).public.Remove(t.Context(), key); err != nil {
				t.Fatalf("evict verified wheel: %v", err)
			}
			if _, err := os.Stat(cached); !os.IsNotExist(err) {
				t.Fatalf("wheel remained after eviction: %v", err)
			}
		})
	}
}

func TestDirectWheelInstallSelectsActiveRequirements(t *testing.T) {
	need(t, "uv")
	need(t, "python3")
	t.Setenv("HOME", t.TempDir())
	t.Setenv("UV_PYTHON_DOWNLOADS", "never")
	version := strings.TrimSpace(run(t, t.TempDir(), "python3", "-c",
		"import sys; print('.'.join(map(str, sys.version_info[:3])))"))
	body := wheelFixture(t)
	sum := sha256.Sum256(body)
	digest := hex.EncodeToString(sum[:])
	const active = "https://files.pythonhosted.org/package-1.0-py3-none-any.whl"
	const inactive = "https://download.pytorch.org/unused-1.0-py3-none-any.whl"
	const inactiveDigest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })

	for _, format := range []string{"requirements.txt", "uv export", "uv.lock"} {
		t.Run(format, func(t *testing.T) {
			var downloads atomic.Int32
			var inactiveRequests atomic.Int32
			http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.String() == active {
					downloads.Add(1)
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body))}, nil
				}
				inactiveRequests.Add(1)
				return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
			})
			recipe := contract.EnvironmentRecipe{LockFile: format, Python: version}
			switch format {
			case "requirements.txt":
				recipe.Files = map[string][]byte{format: []byte(
					"package @ " + active + "#sha256=" + digest + "\n" +
						"unused @ " + inactive + "#sha256=" + inactiveDigest + " ; sys_platform == 'never'\n")}
			case "uv export":
				recipe.LockFile = "requirements.txt"
				recipe.Files = map[string][]byte{recipe.LockFile: []byte(
					"package @ " + active + " \\\n  --hash=sha256:" + digest + "\n" +
						"unused @ " + inactive + " ; sys_platform == 'never' \\\n  --hash=sha256:" + inactiveDigest + "\n")}
			case "uv.lock":
				recipe.Files = map[string][]byte{
					"pyproject.toml": []byte(`[project]
name = "fixture"
version = "1.0"
requires-python = ">=3.9"
dependencies = [
  "package @ ` + active + `",
  "unused @ ` + inactive + ` ; sys_platform == 'never'",
]
`),
					format: []byte(`version = 1
revision = 3
requires-python = ">=3.9"

[[package]]
name = "fixture"
version = "1.0"
source = { virtual = "." }
dependencies = [{name = "package"}, {name = "unused", marker = "sys_platform == 'never'"}]

[[package]]
name = "package"
version = "1.0"
source = { url = "` + active + `" }
wheels = [{url = "` + active + `", hash = "sha256:` + digest + `", size = 1}]

[[package]]
name = "unused"
version = "1.0"
source = { url = "` + inactive + `" }
wheels = [{url = "` + inactive + `", hash = "sha256:` + inactiveDigest + `"}]
`)}
			}
			recipe.PublicPackages, recipe.PublicDirectWheels = publicPythonRecipe(recipe)
			if recipe.PublicPackages || !recipe.PublicDirectWheels {
				t.Fatal("expected the direct wheel capability")
			}
			root := t.TempDir()
			var logs bytes.Buffer
			req := contract.EnvRequest{Recipe: recipe, Logs: &logs}
			for attempt := range 2 {
				runner := &execRunner{}
				cache := New(root, nil, runner)
				act, err := cache.Prepare(t.Context(), req)
				if err != nil {
					t.Fatalf("prepare: %v\n%s", err, logs.String())
				}
				if got := run(t, act.Dir, act.Env["VIRTUAL_ENV"]+"/bin/python", "-B", "-c", "import package; print(package.__version__)"); got != "1.0" {
					t.Fatalf("installed wheel returned %q", got)
				}
				cache.Release(act.Key)
				if attempt == 1 && len(runner.started()) != 0 {
					t.Fatal("reopened cache reran the installer")
				}
			}
			if downloads.Load() != 1 || inactiveRequests.Load() != 0 {
				t.Fatalf("active wheel requested %d times and inactive wheel %d times", downloads.Load(), inactiveRequests.Load())
			}
		})
	}
}

func wheelFixture(t *testing.T) []byte {
	t.Helper()
	var body bytes.Buffer
	z := zip.NewWriter(&body)
	for name, content := range map[string]string{
		"package/__init__.py":            "__version__ = '1.0'\n",
		"package-1.0.dist-info/METADATA": "Metadata-Version: 2.1\nName: package\nVersion: 1.0\n",
		"package-1.0.dist-info/WHEEL":    "Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
		"package-1.0.dist-info/RECORD":   "package/__init__.py,,\npackage-1.0.dist-info/METADATA,,\npackage-1.0.dist-info/WHEEL,,\npackage-1.0.dist-info/RECORD,,\n",
	} {
		f, err := z.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.WriteString(f, content); err != nil {
			t.Fatal(err)
		}
	}
	if err := z.Close(); err != nil {
		t.Fatal(err)
	}
	return body.Bytes()
}
