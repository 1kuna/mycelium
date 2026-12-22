//go:build linux || darwin

package env

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/runtime"
)

// wheelRegistry serves archives by URL and records what each request asked
// for. A stalled URL delivers half of what remains, then waits for the reader.
type wheelRegistry struct {
	mu       sync.Mutex
	files    map[string][]byte
	stall    map[string]bool
	noRanges bool
	requests []string // "NAME RANGE"
	sent     int
	stalled  chan string
}

type registryBody struct {
	*wheelRegistry
	ctx  context.Context
	name string
	data io.Reader
	hang bool
}

func (b *registryBody) Close() error { return nil }
func (b *registryBody) Read(p []byte) (int, error) {
	n, err := b.data.Read(p)
	b.mu.Lock()
	b.sent += n
	b.mu.Unlock()
	if err == io.EOF && b.hang {
		b.stalled <- b.name
		<-b.ctx.Done()
		return n, b.ctx.Err()
	}
	return n, err
}

func (w *wheelRegistry) RoundTrip(r *http.Request) (*http.Response, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	name := filepath.Base(r.URL.Path)
	data, ok := w.files[name]
	if !ok {
		return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
	}
	w.requests = append(w.requests, strings.TrimSpace(name+" "+r.Header.Get("Range")))
	res := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}}
	var from int
	if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-", &from); err == nil && !w.noRanges {
		if from >= len(data) {
			return &http.Response{StatusCode: http.StatusRequestedRangeNotSatisfiable, Body: http.NoBody}, nil
		}
		res.StatusCode = http.StatusPartialContent
		res.Header.Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", from, len(data)-1, len(data)))
		data = data[from:]
	}
	res.ContentLength = int64(len(data))
	hang := w.stall[name]
	if hang {
		data = data[:len(data)/2]
	}
	res.Body = &registryBody{wheelRegistry: w, ctx: r.Context(), name: name, data: bytes.NewReader(data), hang: hang}
	return res, nil
}

func (w *wheelRegistry) take() (requests []string, sent int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	requests, sent = w.requests, w.sent
	slices.Sort(requests)
	w.requests, w.sent = nil, 0
	return requests, sent
}

func useRegistry(t *testing.T, w *wheelRegistry) {
	t.Helper()
	w.stalled = make(chan string, 8)
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	http.DefaultTransport = w
}

func registryPlan(wheels map[string][]byte) []byte {
	plan := "lock-version = \"1.0\"\ncreated-by = \"uv\"\n"
	for _, name := range []string{"small", "large"} {
		file := name + "-1.0-py3-none-any.whl"
		plan += fmt.Sprintf("[[packages]]\nname = %q\nversion = \"1.0\"\nwheels = [{url = \"https://files.pythonhosted.org/packages/%s\", hashes = {sha256 = \"%x\"}}]\n",
			name, file, sha256.Sum256(wheels[file]))
	}
	return []byte(plan)
}

// Each worker stop used to lose every wheel still downloading. Real uv
// installs these, and only the registry resolution is a stand-in.
func TestInterruptedSharedInstallKeepsDownloadedBytes(t *testing.T) {
	need(t, "uv")
	need(t, "python3")
	home := t.TempDir()
	python := run(t, home, "python3", "-c", "import sys; print('.'.join(map(str, sys.version_info[:3])))")
	const small, large = "small-1.0-py3-none-any.whl", "large-1.0-py3-none-any.whl"
	registry := &wheelRegistry{files: map[string][]byte{small: fixtureWheel(t, "small"),
		large: fixtureWheelWithMain(t, "large", "print("+strings.Repeat("'padding' ", 4000)+")")}, stall: map[string]bool{large: true}}
	useRegistry(t, registry)
	size := len(registry.files[large])

	for _, hashed := range []bool{true, false} {
		t.Run(fmt.Sprintf("hashed=%t", hashed), func(t *testing.T) {
			registry.stall[large] = true
			pins := "small==1.0\nlarge==1.0\n"
			if hashed {
				pins = fmt.Sprintf("small==1.0 --hash=sha256:%x\nlarge==1.0 --hash=sha256:%x\n",
					sha256.Sum256(registry.files[small]), sha256.Sum256(registry.files[large]))
			}
			recipe := contract.EnvironmentRecipe{Backend: "uv", LockFile: "requirements.txt", Python: python,
				Files: map[string][]byte{"requirements.txt": []byte(pins)}}
			recipe.PublicPackages = publicPythonRecipe(recipe)
			root := t.TempDir()
			var saved int
			// Two interruptions, each with a fresh worker process.
			for i := range 2 {
				cache := New(root, files.NewSweeper(0), &registryRunner{plan: registryPlan(registry.files)}).(*Cache)
				ctx, cancel := context.WithCancel(t.Context())
				done := make(chan error, 1)
				go func() {
					_, err := cache.Prepare(ctx, contract.EnvRequest{Recipe: recipe, BackgroundRAM: 1 << 30})
					done <- err
				}()
				select {
				case <-registry.stalled:
				case err := <-done:
					t.Fatalf("install ended before the interruption: %v", err)
				}
				digest := fmt.Sprintf("%x", sha256.Sum256(registry.files[small]))
				eventually(t, "the small wheel", func() bool { return exists(filepath.Join(cache.public.root, publicWheelDir, digest)) })
				cancel()
				if err := <-done; !errors.Is(err, context.Canceled) {
					t.Fatalf("interrupted install: %v", err)
				}
				want := []string{large, small}
				if i > 0 {
					want = []string{fmt.Sprintf("%s bytes=%d-", large, saved)}
				}
				if got, _ := registry.take(); !slices.Equal(got, want) {
					t.Fatalf("interruption %d requested %q, want %q", i, got, want)
				}
				saved += (size - saved) / 2
				if len(cache.Ready(contract.Inventory{})) != 0 {
					t.Fatal("an interrupted install was published")
				}
				if left, _ := os.ReadDir(filepath.Join(root, envsDir)); len(left) != 0 {
					t.Fatalf("an interrupted install left its working tree: %v", left)
				}
			}
			registry.stall[large] = false
			sweep := files.NewSweeper(0)
			cache := New(root, sweep, &registryRunner{plan: registryPlan(registry.files)}).(*Cache)
			act, err := cache.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe})
			if err != nil {
				t.Fatal(err)
			}
			got, sent := registry.take()
			if !slices.Equal(got, []string{fmt.Sprintf("%s bytes=%d-", large, saved)}) || sent != size-saved {
				t.Fatalf("resumed install requested %q and %d bytes, want the last %d", got, sent, size-saved)
			}
			if out := run(t, home, filepath.Join(act.Dir, "venv", "bin", "small")); out != "1.0" {
				t.Fatalf("installed entry point printed %q", out)
			}
			if out := run(t, home, filepath.Join(act.Dir, "venv", "bin", "large")); !strings.HasPrefix(out, "padding") {
				t.Fatal("resumed wheel does not run")
			}
			for _, leftover := range []string{wheelPlanFile, ".tmp"} {
				if exists(filepath.Join(act.Dir, leftover)) {
					t.Fatalf("published environment contains %s", leftover)
				}
			}
			cache.Release(act.Key)
			entries := cache.public.Entries()
			if len(entries) != 2 || slices.ContainsFunc(entries, func(e contract.CacheEntry) bool {
				return e.InUse || e.Bytes == 0 || strings.HasSuffix(e.Key, partialWheel)
			}) {
				t.Fatalf("retained archives: %+v", entries)
			}
			for range 2 { // archives first, then the record of their use
				if err := sweep.Trim(t.Context(), root, true); err != nil {
					t.Fatal(err)
				}
			}
			if entries := cache.public.Entries(); len(entries) != 0 {
				t.Fatalf("the sweep could not reclaim %+v", entries)
			}
		})
	}
}

func TestPartialWheelResume(t *testing.T) {
	const name = "fixture-1.0-py3-none-any.whl"
	payload := []byte(strings.Repeat("verified wheel ", 100))
	wheel, err := publicWheel("https://files.pythonhosted.org/packages/"+name, fmt.Sprintf("%x", sha256.Sum256(payload)))
	if err != nil {
		t.Fatal(err)
	}
	damaged := bytes.Clone(payload[:300])
	damaged[7] ^= 1
	for _, tc := range []struct {
		title    string
		partial  []byte
		served   []byte
		noRanges bool
		requests []string
		refused  bool
	}{
		{title: "continues", partial: payload[:300], requests: []string{name + " bytes=300-"}},
		{title: "already whole", partial: payload},
		{title: "damaged prefix", partial: damaged, requests: []string{name, name + " bytes=300-"}},
		{title: "too long", partial: append(bytes.Clone(payload), 'x'), requests: []string{name, name + " bytes=1501-"}},
		{title: "server without ranges", partial: payload[:300], noRanges: true, requests: []string{name + " bytes=300-"}},
		{title: "registry replaced the bytes", partial: payload[:300], served: bytes.Repeat([]byte("other"), 300),
			requests: []string{name, name + " bytes=300-"}, refused: true},
	} {
		t.Run(tc.title, func(t *testing.T) {
			registry := &wheelRegistry{files: map[string][]byte{name: payload}, noRanges: tc.noRanges}
			if tc.served != nil {
				registry.files[name] = tc.served
			}
			useRegistry(t, registry)
			c := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{}).public
			partial := filepath.Join(c.root, publicWheelDir, wheel.digest+partialWheel)
			mustWrite(t, partial, tc.partial, 0600)
			f, err := c.openDirectWheel(t.Context(), wheel, t.TempDir(), true, 0)
			if got, _ := registry.take(); !slices.Equal(got, tc.requests) {
				t.Errorf("requests %q, want %q", got, tc.requests)
			}
			if exists(partial) {
				t.Error("a settled download kept its partial file")
			}
			if tc.refused {
				if !errors.Is(err, contract.ErrPublicEnvironment) || exists(filepath.Join(c.root, publicWheelDir, wheel.digest)) {
					t.Fatalf("mismatched archive: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if got, err := io.ReadAll(f); err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("resumed archive differs: %v", err)
			}
		})
	}
	t.Run("one writer", func(t *testing.T) {
		registry := &wheelRegistry{files: map[string][]byte{name: payload}, stall: map[string]bool{name: true}}
		useRegistry(t, registry)
		c := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{}).public
		key := publicWheelDir + "/" + wheel.digest + partialWheel
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := c.openDirectWheel(ctx, wheel, t.TempDir(), true, 0)
			done <- err
		}()
		<-registry.stalled
		if entries := c.Entries(); len(entries) != 1 || entries[0].Key != key || !entries[0].InUse {
			t.Fatalf("active partial download: %+v", entries)
		}
		if err := c.Remove(t.Context(), key); err == nil {
			t.Fatal("the sweep removed a download being written")
		}
		registry.mu.Lock()
		registry.stall[name] = false
		registry.mu.Unlock()
		scratch := t.TempDir()
		f, err := c.openDirectWheel(t.Context(), wheel, scratch, true, 0)
		if err != nil {
			t.Fatalf("concurrent download: %v", err)
		}
		f.Close()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if err := c.Remove(t.Context(), key); err != nil {
			t.Fatalf("idle partial download is not reclaimable: %v", err)
		}
	})
}

// A served failure is final only when repeating the request cannot help.
func TestWheelBrokerRetriesInterruptedTransfer(t *testing.T) {
	payload := []byte(strings.Repeat("verified wheel ", 100))
	const name = "small-1.0-py3-none-any.whl"
	registry := &wheelRegistry{files: map[string][]byte{name: payload, "large-1.0-py3-none-any.whl": payload}}
	useRegistry(t, registry)
	client := http.Client{Transport: &http.Transport{}}
	broken := true
	inner := http.DefaultTransport
	http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
		res, err := inner.RoundTrip(r)
		if err == nil && broken {
			broken = false
			res.Body = io.NopCloser(io.MultiReader(io.LimitReader(res.Body, 300), errorReader{}))
		}
		return res, err
	})
	get := func(c *Cache, unsized uint64) (statuses []int, server *wheelServer) {
		plan, err := parseWheelPlan(registryPlan(registry.files), false)
		if err != nil {
			t.Fatal(err)
		}
		_, server, err = c.serveWheels(t.Context(), t.TempDir(), strings.Repeat("a", 64), "", unsized, plan)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(server.release)
		for path, entry := range server.wheels {
			if entry.wheel.filename != name {
				continue
			}
			for range 2 {
				res, err := client.Get(server.origin() + path)
				if err != nil {
					t.Fatal(err)
				}
				res.Body.Close()
				statuses = append(statuses, res.StatusCode)
			}
		}
		return statuses, server
	}
	c := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{}).public
	statuses, server := get(c, 0)
	requests, _ := registry.take()
	if !slices.Equal(statuses, []int{502, 200}) || !slices.Equal(requests, []string{name, name + " bytes=300-"}) || server.close() != nil {
		t.Fatalf("statuses %v, requests %q", statuses, requests)
	}
	// Keeping archives may never take the room an install needs.
	full := newCacheWithClock(t.TempDir(), files.NewSweeper(1), nil, contract.SystemClock{}).public
	statuses, server = get(full, 1<<20)
	if err := server.close(); !slices.Equal(statuses, []int{422, 422}) || !errors.Is(err, files.ErrNoRoom) {
		t.Fatalf("unreserved download: statuses %v, %v", statuses, err)
	}
	if entries := full.publicWheelEntries(); len(entries) != 0 {
		t.Fatalf("refused download left %+v", entries)
	}
}

type errorReader struct{}

func (errorReader) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

func TestPinnedPlanEnforcesAuthoredHashes(t *testing.T) {
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	plan := fmt.Sprintf(`lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "fixture-pkg"
version = "1.0"
wheels = [
 {url = "https://files.pythonhosted.org/fixture_pkg-1.0-py3-none-any.whl", hashes = {sha256 = %q}},
 {url = "https://files.pythonhosted.org/fixture_pkg-1.0-py2-none-any.whl", hashes = {sha256 = %q}},
]
`, a, b)
	for _, tc := range []struct {
		pins string
		want int
	}{
		{"Fixture.Pkg==1.0", 2},
		{"Fixture.Pkg==1.0 --hash=sha256:" + strings.ToUpper(a), 1},
		{"Fixture.Pkg==1.0 \\\n --hash=sha256:" + strings.Repeat("c", 64), 0},
	} {
		dir := t.TempDir()
		mustWrite(t, filepath.Join(dir, wheelPlanFile), []byte(plan), 0600)
		got, err := readPinnedPlan(dir, tc.pins)
		if (err == nil) != (tc.want > 0) {
			t.Fatalf("%q: %v", tc.pins, err)
		}
		if err == nil && len(wheelCandidates(got.packages[0])) != tc.want {
			t.Fatalf("%q kept %v", tc.pins, got.packages[0]["wheels"])
		}
	}
	for pins, want := range map[string]bool{
		"fixture==1.0\n--extra-index-url https://download.pytorch.org/whl/cu128\n": true,
		"fixture==1.0\n--no-binary :all:\n":                                        false,
		"fixture==1.0\n--index-url https://private.example/simple\n":               false,
		"fixture>=1.0\n": false,
		"fixture @ https://files.pythonhosted.org/fixture.whl\n": false,
	} {
		if registryRequirements(pins, false) != want {
			t.Errorf("registryRequirements(%q) != %t", pins, want)
		}
	}
}

// The isolated volume is discarded with each interrupted build. Its
// sandboxed installer must reach the broker, and the archives must survive.
func TestInterruptedIsolatedInstallKeepsDownloadedBytes(t *testing.T) {
	requireBuildVolume(t)
	need(t, "curl")
	const small, large = "small-1.0-py3-none-any.whl", "large-1.0-py3-none-any.whl"
	registry := &wheelRegistry{files: map[string][]byte{small: bytes.Repeat([]byte("s"), 1000), large: bytes.Repeat([]byte("l"), 100_000)},
		stall: map[string]bool{large: true}}
	useRegistry(t, registry)
	state := t.TempDir()
	root := filepath.Join(state, "cache", "environments")
	fixturePinnedUV(t, `#!/bin/sh
set -eu
case "${2:-} ${3:-}" in
" ") echo 'uv 0.9.27' ;;
"venv "*)
	mkdir -p "$UV_PROJECT_ENVIRONMENT/bin" "$UV_PROJECT_ENVIRONMENT/lib/python3.12/site-packages"
	printf 'home = %s\n' "$UV_PYTHON_INSTALL_DIR" > "$UV_PROJECT_ENVIRONMENT/pyvenv.cfg"
	printf '#!/bin/sh\nexit 0\n' > "$UV_PROJECT_ENVIRONMENT/bin/python"
	chmod 700 "$UV_PROJECT_ENVIRONMENT/bin/python"
	;;
"pip compile")
	cat > pylock.toml <<'PLAN'
`+string(registryPlan(registry.files))+`
PLAN
	;;
"pip sync")
	grep -o 'http://127[^"'"'"']*' pylock.toml | while read -r url; do
		curl -fsS --noproxy '*' "$url" >> "$UV_PROJECT_ENVIRONMENT/payload"
	done
	;;
esac
`)
	run := runtime.New(runtime.Config{StateRoot: state, BuildDataRoot: filepath.Dir(root), PublicImages: PublicImageRoot(root), PrivateWheelCache: ProjectWheelCache(root)})
	c := NewWithProjectWheels(root, files.NewSweeper(0), run, nil, nil).(*Cache)
	c.public.fixedStaging = 96 << 20
	if reason := c.IsolatedBuildStatus(t.Context()); reason != nil {
		t.Skip(reason)
	}
	recipe := pythonRequirements(fmt.Sprintf("small==1.0 --hash=sha256:%x\nlarge==1.0 --hash=sha256:%x\n",
		sha256.Sum256(registry.files[small]), sha256.Sum256(registry.files[large])))
	selectIsolatedRecipe(&recipe, "fixture")
	recipe = recipe.SelectImage()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := c.Prepare(ctx, contract.EnvRequest{Recipe: recipe})
		done <- err
	}()
	select {
	case <-registry.stalled:
	case err := <-done:
		t.Fatalf("install ended before the interruption: %v", err)
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted install: %v", err)
	}
	if exists(filepath.Join(c.public.root, publicBuilds, recipe.Key)) {
		t.Fatal("interrupted build left its volume")
	}
	registry.take()
	registry.mu.Lock()
	registry.stall[large] = false
	registry.mu.Unlock()
	act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe})
	if err != nil {
		t.Fatal(err)
	}
	c.Release(act.Key)
	if got, sent := registry.take(); !slices.Equal(got, []string{large + " bytes=50000-"}) || sent != 50_000 {
		t.Fatalf("resumed build requested %q and %d bytes", got, sent)
	}
	payload, err := os.ReadFile(filepath.Join(PublicImageRoot(root), act.Key, "venv", "payload"))
	if err != nil || !bytes.Equal(payload, append(bytes.Clone(registry.files[small]), registry.files[large]...)) {
		t.Fatalf("published payload has %d bytes: %v", len(payload), err)
	}
}
