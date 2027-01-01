//go:build linux || darwin

package env

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	"mycelium/v7/runtime"
)

func TestLockedSourceBuildSkipsWheelsAndKeepsFrozenSelection(t *testing.T) {
	const plan = `lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "registry-wheel"
version = "1.0"
wheels = [{url = "https://files.pythonhosted.org/registry-wheel.whl"}]
[[packages]]
name = "from-source"
version = "2.0"
sdist = {url = "https://files.pythonhosted.org/from-source.tar.gz"}
`
	for _, tc := range []struct {
		name, plan  string
		syncAllowed bool
		fallback    bool
		duplicate   bool
		marker      string
	}{
		{"mixed", plan, true, false, false, ""},
		{"ambiguous source result", plan, true, true, true, ""},
		{"marker alternatives", plan + "\n[[packages]]\nname = \"registry-wheel\"\nversion = \"2.0\"\n", false, true, false, ""},
		// The source sync on Linux can build this version for another
		// package even though the source pin itself is only for macOS.
		{"platform-specific source", plan + "marker = \"sys_platform == 'darwin'\"\n", true, false, false, "sys_platform == 'darwin'"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			work, scratch := t.TempDir(), t.TempDir()
			cache := filepath.Join(work, "uv-cache")
			built := filepath.Join(cache, "sdists-v9")
			in := pinnedInstall{dir: work, scratch: scratch, env: map[string]string{"UV_CACHE_DIR": cache},
				recipe: contract.EnvironmentRecipe{Python: "3.12"}, logs: io.Discard,
				run: func(_ map[string]string, args ...string) error {
					switch args[0] {
					case "export":
						return os.WriteFile(filepath.Join(work, wheelPlanFile), []byte(tc.plan), 0600)
					case "sync":
						if !tc.syncAllowed || !slices.Equal(args[len(args)-2:], []string{"--no-install-package", "registry-wheel"}) {
							t.Fatalf("unexpected source install: %v", args)
						}
						if err := os.MkdirAll(built, 0700); err != nil {
							return err
						}
						mustWrite(t, filepath.Join(built, "from_source-1.0-py3-none-any.whl"), []byte("build dependency"), 0600)
						mustWrite(t, filepath.Join(built, "from_source-2.0-py3-none-any.whl"), []byte("locked source result"), 0600)
						if tc.duplicate {
							mustWrite(t, filepath.Join(built, "other-index", "from_source-2.0-py3-none-any.whl"), []byte("duplicate"), 0600)
						}
						return nil
					default:
						t.Fatalf("unexpected installer command: %v", args)
						return nil
					}
				}}
			got, err := buildLockedSourceWheels(t.Context(), in)
			if err != nil {
				t.Fatal(err)
			}
			if tc.fallback {
				if got != nil {
					t.Fatalf("ambiguous lock or build should use the regular installer: %+v", got)
				}
				return
			}
			if got == nil || len(got.wheels) != 1 || got.wheels[0].wheel.filename != "from_source-2.0-py3-none-any.whl" ||
				string(got.plan) != tc.plan {
				t.Fatalf("lost the frozen plan or picked a different version: %+v", got)
			}
			final := wheelPlan{document: make(map[string]any)}
			final.add(got.wheels)
			marker, _ := final.packages[0]["marker"].(string)
			if marker != tc.marker {
				t.Fatalf("wheel plan marker = %q, want %q", marker, tc.marker)
			}
		})
	}
}

func TestSourceWheelCopyNeedsRoomForLogicalSize(t *testing.T) {
	cache, scratch := t.TempDir(), t.TempDir()
	const name = "fixture-1.0-py3-none-any.whl"
	const logical = 1 << 20
	wheel := filepath.Join(cache, "sdists-v9", name)
	mustWrite(t, wheel, nil, 0600)
	if err := os.Truncate(wheel, logical); err != nil {
		t.Fatal(err)
	}
	var requested uint64
	in := pinnedInstall{
		scratch: scratch, logs: io.Discard, env: map[string]string{"UV_CACHE_DIR": cache},
		reserveSource: func(_ string, size uint64) (func(), error) {
			requested = size
			return nil, files.ErrNoRoom
		},
	}
	got, err := collectSourceWheels(t.Context(), in, &sourceWheels{}, map[string]string{"fixture": "1.0"})
	if requested != allocationBytes(logical) || got != nil || err != nil {
		t.Fatalf("wheel copy did not fall back before writing: requested %d, result %+v, error %v", requested, got, err)
	}
	if _, err := os.Stat(filepath.Join(scratch, "source-wheels", name)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("refused wheel copy left a file: %v", err)
	}
}

func TestWheelBudgetReservesOnlyTheUnpackedTreesUVNeeds(t *testing.T) {
	const GiB = 1 << 30
	const payload = 10 * GiB
	// Admission reads ZIP headers; no large fixture needs to be written.
	var data bytes.Buffer
	wheel := zip.NewWriter(&data)
	if _, err := wheel.CreateRaw(&zip.FileHeader{Name: "sample/data", UncompressedSize64: payload}); err != nil {
		t.Fatal(err)
	}
	if err := wheel.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, mode string
		splitMount bool
		links      bool
	}{
		{name: "same mount", mode: "hardlink", links: true},
		{name: "copies requested", mode: "copy"},
		{name: "different mounts", mode: "hardlink", splitMount: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			venv := filepath.Join(root, "venv")
			if tc.splitMount {
				var err error
				venv, err = os.MkdirTemp("/dev/shm", "myce-wheel-budget-")
				if err != nil {
					t.Skipf("second mount unavailable: %v", err)
				}
				defer os.RemoveAll(venv)
				rootDevice, err := localfs.Volume(root)
				if err != nil {
					t.Fatal(err)
				}
				venvDevice, err := localfs.Volume(venv)
				if err != nil {
					t.Fatal(err)
				}
				if rootDevice == venvDevice {
					t.Skip("test scratch is already in shared memory")
				}
			} else if err := os.Mkdir(venv, 0700); err != nil {
				t.Fatal(err)
			}
			cache := filepath.Join(root, "download-cache")
			links := wheelHardlinks(map[string]string{
				"UV_LINK_MODE": tc.mode, "UV_CACHE_DIR": cache, "UV_PROJECT_ENVIRONMENT": venv,
			})
			if links != tc.links {
				t.Fatalf("hardlink probe = %t, want %t", links, tc.links)
			}
			target := filepath.Join(root, "publish")
			sweep := files.NewSweeper(0)
			files.SetDisk(sweep, func(string) (uint64, uint64, error) {
				const total = 1000 * GiB
				return files.Floor(total) + 15*GiB, total, nil
			})
			const staging = 2 * GiB
			hold, err := sweep.Reserve(t.Context(), contract.DiskWrite{Path: target, Bytes: staging})
			if err != nil {
				t.Fatal(err)
			}
			defer hold.Release()
			budget := &wheelBudget{hold: hold, path: target, write: t.Context(), held: staging, hardlinks: links, grew: func(uint64) {}}
			path := filepath.Join(root, "sample.whl")
			mustWrite(t, path, data.Bytes(), 0600)
			archive, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer archive.Close()
			entry := &servedWheel{file: archive, size: int64(data.Len())}
			(&wheelServer{admit: budget.admit}).admitWheel(entry)
			if links && (entry.err != nil || entry.file == nil) {
				t.Fatalf("10 GiB linked install refused with 15 GiB available: %v", entry.err)
			}
			if !links && (!errors.Is(entry.err, errNoUnpackRoom) || entry.file != nil) {
				t.Fatalf("expected refusal before serving the wheel for a copy: %v", entry.err)
			}
			if entries, err := os.ReadDir(venv); len(entries) != 0 || err != nil {
				t.Fatalf("hardlink probe left files in the venv: %v, %v", entries, err)
			}
		})
	}
}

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
			f, err := c.openDirectWheel(t.Context(), wheel, t.TempDir(), true, nil)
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
			_, err := c.openDirectWheel(ctx, wheel, t.TempDir(), true, nil)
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
		f, err := c.openDirectWheel(t.Context(), wheel, scratch, true, nil)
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
		plan, err := parseWheelPlan(registryPlan(registry.files), false, false)
		if err != nil {
			t.Fatal(err)
		}
		_, server, err = c.serveWheels(t.Context(), t.TempDir(), strings.Repeat("a", 64), "", c.wheelRoom(unsized), plan, nil, false)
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

// uv stands in for the index on a direct install; the wheels are real.
type directInstallRunner struct {
	registryRunner
	wheels string
	direct int
}

func (r *directInstallRunner) Start(ctx context.Context, spec contract.ProcessSpec) (contract.Process, error) {
	if slices.Contains(spec.Command, "sync") && slices.Contains(spec.Command, "requirements.txt") {
		r.direct++
		spec.Command = append(slices.Clone(spec.Command), "--no-index", "--find-links", r.wheels)
	}
	return r.registryRunner.Start(ctx, spec)
}

// An archive directory the worker cannot write used to read as a registry
// outage, which repeated the install until the job was canceled.
func TestUnwritableWheelCacheInstallsDirectly(t *testing.T) {
	need(t, "uv")
	need(t, "python3")
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	home := t.TempDir()
	python := run(t, home, "python3", "-c", "import sys; print('.'.join(map(str, sys.version_info[:3])))")
	wheels := map[string][]byte{"small-1.0-py3-none-any.whl": fixtureWheel(t, "small"), "large-1.0-py3-none-any.whl": fixtureWheel(t, "large")}
	useRegistry(t, &wheelRegistry{files: wheels})
	links := t.TempDir()
	for name, data := range wheels {
		mustWrite(t, filepath.Join(links, name), data, 0600)
	}
	runner := &directInstallRunner{registryRunner: registryRunner{plan: registryPlan(wheels)}, wheels: links}
	cache := New(t.TempDir(), files.NewSweeper(0), runner).(*Cache)
	archives := filepath.Join(cache.public.root, publicWheelDir)
	if err := os.MkdirAll(archives, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(archives, 0500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(archives, 0700) })
	recipe := contract.EnvironmentRecipe{Backend: "uv", LockFile: "requirements.txt", Python: python,
		Files: map[string][]byte{"requirements.txt": []byte("small==1.0\nlarge==1.0\n")}}
	recipe.PublicPackages = publicPythonRecipe(recipe)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	act, err := cache.Prepare(ctx, contract.EnvRequest{Recipe: recipe})
	if err != nil {
		t.Fatal(err)
	}
	defer cache.Release(act.Key)
	if runner.direct != 1 {
		t.Fatalf("uv installed directly %d times", runner.direct)
	}
	for _, name := range []string{"small", "large"} {
		if out := run(t, home, filepath.Join(act.Dir, "venv", "bin", name)); out != "1.0" {
			t.Fatalf("installed %s printed %q", name, out)
		}
	}
}

func TestWheelFailureClassification(t *testing.T) {
	const name = "fixture-1.0-py3-none-any.whl"
	payload := []byte(strings.Repeat("verified wheel ", 100))
	wheel, err := publicWheel("https://files.pythonhosted.org/packages/"+name, fmt.Sprintf("%x", sha256.Sum256(payload)))
	if err != nil {
		t.Fatal(err)
	}
	previous := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = previous })
	respond := func(status int, body io.Reader) *http.Response {
		return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(body), ContentLength: int64(len(payload))}
	}
	open := func(t *testing.T, c *Cache, transport wheelTransport) error {
		t.Helper()
		http.DefaultTransport = transport
		f, err := c.openDirectWheel(t.Context(), wheel, t.TempDir(), true, nil)
		if err == nil {
			f.Close()
			t.Fatal("download succeeded")
		}
		return err
	}
	newCache := func(t *testing.T) *Cache {
		return newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{}).public
	}
	type exchange struct {
		title     string
		transport wheelTransport
		transient bool
	}
	cases := []exchange{
		{"connection refused", func(*http.Request) (*http.Response, error) {
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
		}, true},
		{"error naming a signed URL", func(*http.Request) (*http.Response, error) {
			return nil, errors.New("connection lost to https://example.invalid/?sig=secret")
		}, true},
		{"connection reset", func(*http.Request) (*http.Response, error) {
			return respond(200, io.MultiReader(bytes.NewReader(payload[:300]), errorReader{})), nil
		}, true},
		{"short body", func(*http.Request) (*http.Response, error) {
			return respond(200, bytes.NewReader(payload[:300])), nil
		}, true},
		{"stalled body", func(r *http.Request) (*http.Response, error) {
			return respond(200, stalledReader{r.Context()}), nil
		}, true},
		{"stalled headers", func(r *http.Request) (*http.Response, error) {
			<-r.Context().Done()
			return nil, r.Context().Err()
		}, true},
		{"untrusted certificate", func(*http.Request) (*http.Response, error) {
			return nil, &tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}}
		}, false},
		{"malformed redirect", func(*http.Request) (*http.Response, error) {
			res := respond(302, http.NoBody)
			res.Header.Set("Location", "https://%zz/?sig=secret")
			return res, nil
		}, false},
		{"wrong bytes", func(*http.Request) (*http.Response, error) {
			return respond(200, bytes.NewReader(bytes.Repeat([]byte("x"), len(payload)))), nil
		}, false},
	}
	for status, transient := range map[int]bool{400: false, 403: false, 404: false, 410: false, 408: true, 425: true, 429: true, 500: true, 503: true, 507: true} {
		cases = append(cases, exchange{fmt.Sprintf("HTTP %d", status), func(*http.Request) (*http.Response, error) {
			return respond(status, http.NoBody), nil
		}, transient})
	}
	for _, tc := range cases {
		t.Run(tc.title, func(t *testing.T) {
			c := newCache(t)
			synctest.Test(t, func(t *testing.T) {
				err := open(t, c, tc.transport)
				if transientWheelFailure(err) != tc.transient {
					t.Fatalf("transient = %t: %v", !tc.transient, err)
				}
				if strings.Contains(err.Error(), "secret") {
					t.Fatalf("failure names a signed URL: %v", err)
				}
				if strings.HasPrefix(tc.title, "stalled") && !errors.Is(err, errWheelStalled) {
					t.Fatalf("stall reported as %v", err)
				}
			})
			if exists(filepath.Join(c.root, publicWheelDir, wheel.digest)) {
				t.Fatal("a failed download reached the verified cache")
			}
		})
	}
	whole := wheelTransport(func(*http.Request) (*http.Response, error) { return respond(200, bytes.NewReader(payload)), nil })
	t.Run("local write", func(t *testing.T) {
		http.DefaultTransport = whole
		path := filepath.Join(t.TempDir(), "archive")
		mustWrite(t, path, nil, 0600)
		f, err := os.Open(path) // read-only, so the kernel refuses the write
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if _, err := newCache(t).fetchWheel(t.Context(), wheel, f, sha256.New(), 0, nil); err == nil || transientWheelFailure(err) {
			t.Fatalf("failed local write: %v", err)
		}
	})
	t.Run("publish rename", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores directory permissions")
		}
		c := newCache(t)
		dir := filepath.Join(c.root, publicWheelDir)
		t.Cleanup(func() { os.Chmod(dir, 0700) })
		err := open(t, c, func(r *http.Request) (*http.Response, error) {
			if err := os.Chmod(dir, 0500); err != nil { // the partial file is already open
				t.Error(err)
			}
			return whole(r)
		})
		if !errors.Is(err, os.ErrPermission) || transientWheelFailure(err) {
			t.Fatalf("failed rename: %v", err)
		}
	})
	t.Run("unreadable archive", func(t *testing.T) {
		f, err := os.Open(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		f.Close() // Stat now fails
		var entry servedWheel
		if entry.settle(f, nil); entry.err == nil || entry.file != nil || transientWheelFailure(entry.err) {
			t.Fatalf("uninspectable archive: %+v", entry)
		}
	})
}

type stalledReader struct{ context.Context }

func (r stalledReader) Read([]byte) (int, error) {
	<-r.Done()
	return 0, r.Err()
}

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
		got, err := readPinnedPlan(dir, tc.pins, false)
		if (err == nil) != (tc.want > 0) {
			t.Fatalf("%q: %v", tc.pins, err)
		}
		if err == nil && len(wheelCandidates(got.packages[0])) != tc.want {
			t.Fatalf("%q kept %v", tc.pins, got.packages[0]["wheels"])
		}
	}
	// uv plans a linked wheel with the digest the server sent, whatever the
	// author wrote.
	const link = "https://download-r2.pytorch.org/whl/cpu/fixture_pkg-1.0%2Bcpu-py3-none-any.whl"
	linked := fmt.Sprintf(`lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "fixture-pkg"
version = "1.0"
archive = {url = %q, hashes = {sha256 = %q}}
`, link, a)
	for line, want := range map[string]bool{
		"fixture-pkg @ " + link:                                                                          true,
		"fixture-pkg @ " + link + "#sha256=" + a:                                                         true,
		"fixture-pkg @ " + link + "#sha256=" + b:                                                         false,
		"fixture-pkg @ " + link + " --hash=sha256:" + a:                                                  true,
		"fixture-pkg @ " + link + " --hash=sha256:" + b:                                                  false,
		"fixture-pkg @ " + link + "#sha256=" + a + " --hash=sha256:" + b:                                 false,
		"fixture-pkg @ " + strings.Replace(link, "%2B", "+", 1) + "#sha256=" + a:                         false,
		"other @ https://files.pythonhosted.org/o.whl#sha256=" + b + " ; sys_platform == 'other-system'": true,
	} {
		dir := t.TempDir()
		mustWrite(t, filepath.Join(dir, wheelPlanFile), []byte(linked), 0600)
		if _, err := readPinnedPlan(dir, line, false); (err == nil) != want {
			t.Errorf("%q: %v", line, err)
		}
	}
	for requirements, want := range map[string]bool{
		"fixture @ " + link + "#sha256=" + a:                                          true,
		"fixture @ " + link + "#md5=" + a[:32]:                                        false,
		"fixture @ https://private.example/fixture.whl#sha256=" + a:                   false,
		"fixture @ git+https://github.com/example/fixture@" + strings.Repeat("a", 40): true,
	} {
		if linkedRequirements(requirements) != want {
			t.Errorf("linkedRequirements(%q) != %t", requirements, want)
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

func TestWithoutHashesKeepsTheRequirement(t *testing.T) {
	const requirement = "fixture-pkg==1.0"
	const digest = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	for _, flags := range []string{" --hash sha256:" + digest, "\t--hash\tsha256:" + digest} {
		if got := withoutHashes(requirement + flags); got != requirement {
			t.Errorf("hash flags %q left %q, want %q", flags, got, requirement)
		}
	}
}

// uvLockRecipe locks the registry's wheels as uv does. PyPI lists a source
// archive beside most wheels, which makes the image the project's own.
func uvLockRecipe(wheels map[string][]byte) contract.EnvironmentRecipe {
	lock := "version = 1\nrequires-python = \">=3.12\"\n"
	for _, name := range []string{"small", "large"} {
		file := name + "-1.0-py3-none-any.whl"
		lock += fmt.Sprintf("[[package]]\nname = %q\nversion = \"1.0\"\nsource = { registry = \"https://pypi.org/simple\" }\n"+
			"sdist = { url = \"https://files.pythonhosted.org/packages/%s-1.0.tar.gz\", hash = \"sha256:%064d\" }\n"+
			"wheels = [{ url = \"https://files.pythonhosted.org/packages/%s\", hash = \"sha256:%x\" }]\n", name, name, 1, file, sha256.Sum256(wheels[file]))
	}
	lock += "[[package]]\nname = \"fixture\"\nversion = \"0\"\nsource = { virtual = \".\" }\n"
	return contract.EnvironmentRecipe{Backend: "uv", LockFile: "uv.lock", Python: "3.12", Files: map[string][]byte{
		"pyproject.toml": []byte("[project]\nname = \"fixture\"\nversion = \"0\"\n"), "uv.lock": []byte(lock)}}
}

func withSourcePackage(r contract.EnvironmentRecipe) contract.EnvironmentRecipe {
	r.Files["uv.lock"] = append(r.Files["uv.lock"], "[[package]]\nname = \"built\"\nversion = \"1.0\"\nsource = { registry = \"https://pypi.org/simple\" }\n"+
		"sdist = { url = \"https://files.pythonhosted.org/packages/built-1.0.tar.gz\", hash = \"sha256:"+strings.Repeat("0", 64)+"\" }\n"...)
	return r
}

// pinnedWheelUV stands in for uv, which would need a registry index and a
// Python download. It fetches every planned wheel through the sandbox.
func pinnedWheelUV(t *testing.T, plan []byte) {
	fixturePinnedUV(t, `#!/bin/sh
set -eu
case "${2:-} ${3:-}" in
" ") echo 'uv 0.9.27' ;;
"venv "*|"sync --frozen")
	mkdir -p "$UV_PROJECT_ENVIRONMENT/bin" "$UV_PROJECT_ENVIRONMENT/lib/python3.12/site-packages"
	printf 'home = %s\n' "$UV_PYTHON_INSTALL_DIR" > "$UV_PROJECT_ENVIRONMENT/pyvenv.cfg"
	printf '#!/bin/sh\nexit 0\n' > "$UV_PROJECT_ENVIRONMENT/bin/python"
	chmod 700 "$UV_PROJECT_ENVIRONMENT/bin/python"
	;;
"pip compile"|"export --offline")
	cat > pylock.toml <<'PLAN'
`+string(plan)+`
PLAN
	;;
"pip sync")
	case "$*" in *--dry-run*) exit 0 ;; esac
	grep -o 'http://127[^"'"'"']*' pylock.toml | while read -r url; do
		curl -fsS --noproxy '*' "$url" >> "$UV_PROJECT_ENVIRONMENT/payload"
	done
	;;
*) exit 9 ;;
esac
`)
}

func isolatedWheelCache(t *testing.T, sweep contract.Sweeper) *Cache {
	t.Helper()
	state := isolatedBuildTestDir(t)
	root := filepath.Join(state, "cache", "environments")
	run := runtime.New(runtime.Config{StateRoot: state, BuildDataRoot: filepath.Dir(root), PublicImages: PublicImageRoot(root), PrivateWheelCache: ProjectWheelCache(root)})
	c := NewWithProjectWheels(root, sweep, run, nil, nil).(*Cache)
	t.Cleanup(func() { waitForTestBuildCleanup(t, c) })
	c.public.fixedStaging, c.project.fixedStaging = 96<<20, 96<<20
	if reason := c.IsolatedBuildStatus(t.Context()); reason != nil {
		t.Skip(reason)
	}
	return c
}

// Each interrupted build discards its folder, and a build stopped for memory
// used to download everything again. Its sandboxed installer must reach the
// broker, and the archives must survive. Wheels need no build volume.
func TestInterruptedIsolatedInstallKeepsDownloadedBytes(t *testing.T) {
	requireBuildVolume(t)
	need(t, "curl")
	const small, large = "small-1.0-py3-none-any.whl", "large-1.0-py3-none-any.whl"
	wheels := map[string][]byte{small: fixtureWheel(t, "small"),
		large: fixtureWheelWithMain(t, "large", "print("+strings.Repeat("'padding' ", 4000)+")")}
	for name, recipe := range map[string]contract.EnvironmentRecipe{
		"requirements.txt": pythonRequirements(fmt.Sprintf("small==1.0 --hash=sha256:%x\nlarge==1.0 --hash=sha256:%x\n",
			sha256.Sum256(wheels[small]), sha256.Sum256(wheels[large]))),
		"uv.lock": uvLockRecipe(wheels),
		// One package with no wheel used to lose the downloads of all the others (#4037).
		"uv.lock with a source package": withSourcePackage(uvLockRecipe(wheels)),
	} {
		t.Run(name, func(t *testing.T) {
			registry := &wheelRegistry{files: wheels, stall: map[string]bool{large: true}}
			useRegistry(t, registry)
			plan, onVolume := registryPlan(wheels), strings.Contains(name, "source")
			if onVolume {
				plan = append(plan, "[[packages]]\nname = \"built\"\nversion = \"1.0\"\nsdist = {url = \"https://files.pythonhosted.org/packages/built-1.0.tar.gz\"}\n"...)
			}
			pinnedWheelUV(t, plan)
			c := isolatedWheelCache(t, files.NewSweeper(0))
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
			builds := func(name string) []string {
				found, _ := filepath.Glob(filepath.Join(c.root, "*", publicBuilds, recipe.Key, name))
				return found
			}
			if len(builds("work")) != 1 || (len(builds(buildVolumeBacking)) != 0) != onVolume {
				t.Errorf("wheels alone need no build volume, and a source build does: %q", builds("*"))
			}
			cancel()
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatalf("interrupted install: %v", err)
			}
			waitForTestBuildCleanup(t, c)
			if len(builds("*")) != 0 {
				t.Fatal("interrupted build left its folder")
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
			half := len(wheels[large]) / 2
			if got, sent := registry.take(); !slices.Equal(got, []string{fmt.Sprintf("%s bytes=%d-", large, half)}) || sent != len(wheels[large])-half {
				t.Fatalf("resumed build requested %q and %d bytes", got, sent)
			}
			images, _ := filepath.Glob(filepath.Join(c.root, "*", envsDir, act.Key, "venv", "payload"))
			if len(images) != 1 {
				t.Fatalf("published images: %q", images)
			}
			payload, err := os.ReadFile(images[0])
			if err != nil || !bytes.Equal(payload, append(bytes.Clone(wheels[small]), wheels[large]...)) {
				t.Fatalf("published payload has %d bytes: %v", len(payload), err)
			}
		})
	}
}

// compileExit ends the compile of an image as a machine that ran out of
// something does, and runs every other step for real.
type compileExit struct {
	*runtime.Runner
	exit     contract.Exit
	compiled bool
}

func (r *compileExit) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if !slices.Contains(s.Command, compileImage) {
		return r.Runner.Start(ctx, s)
	}
	r.compiled = true
	p := &scriptedProc{done: make(chan contract.Exit, 1)}
	p.end(r.exit)
	return p, nil
}

func TestStoppedCompileKeepsTheInstall(t *testing.T) {
	requireBuildVolume(t)
	need(t, "curl")
	wheels := map[string][]byte{"small-1.0-py3-none-any.whl": fixtureWheel(t, "small"), "large-1.0-py3-none-any.whl": fixtureWheel(t, "large")}
	useRegistry(t, &wheelRegistry{files: wheels})
	pinnedWheelUV(t, registryPlan(wheels))
	recipe := uvLockRecipe(wheels)
	selectIsolatedRecipe(&recipe, "fixture")
	recipe = recipe.SelectImage()
	lost := &contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseContactLost}
	for name, tc := range map[string]struct {
		exit contract.Exit
		lost bool
	}{
		"out of memory": {exit: contract.Exit{Code: 137, Signaled: true, OOM: true}},
		"disk full":     {exit: contract.Exit{Code: 1, DiskFull: true}},
		"contact lost":  {exit: contract.Exit{Code: 1, Cause: lost}, lost: true},
	} {
		t.Run(name, func(t *testing.T) {
			c := isolatedWheelCache(t, files.NewSweeper(0))
			runner := &compileExit{Runner: c.project.run.(*runtime.Runner), exit: tc.exit}
			c.project.run = runner
			act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe})
			if !runner.compiled {
				t.Fatalf("prepare did not reach compilation: %v", err)
			}
			if tc.lost {
				var failure *contract.CauseError
				if !errors.As(err, &failure) || failure.Cause.Code != contract.CauseContactLost {
					t.Fatalf("prepare after contact loss: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer c.Release(act.Key)
			payload, err := os.ReadFile(filepath.Join(c.project.envDir(act.Key), "venv", "payload"))
			want := append(bytes.Clone(wheels["small-1.0-py3-none-any.whl"]), wheels["large-1.0-py3-none-any.whl"]...)
			if err != nil || !bytes.Equal(payload, want) {
				t.Fatalf("published wheel payload: %d bytes, want %d, error %v", len(payload), len(want), err)
			}
		})
	}
}

// A wheel can unpack to far more than any lock says. The installer writes to
// the machine's own disk, so it must not get an archive the machine has not
// reserved room to unpack.
func TestIsolatedInstallReservesBeforeUnpacking(t *testing.T) {
	requireBuildVolume(t)
	need(t, "curl")
	const small, large = "small-1.0-py3-none-any.whl", "large-1.0-py3-none-any.whl"
	var archive bytes.Buffer
	z := zip.NewWriter(&archive)
	f, err := z.Create("large/payload")
	if err == nil {
		_, err = io.CopyN(f, zeros{}, 600<<20)
	}
	if err := errors.Join(err, z.Close()); err != nil {
		t.Fatal(err)
	}
	wheels := map[string][]byte{small: fixtureWheel(t, "small"), large: archive.Bytes()}
	registry := &wheelRegistry{files: wheels}
	useRegistry(t, registry)
	pinnedWheelUV(t, registryPlan(wheels))
	recipe := uvLockRecipe(wheels)
	selectIsolatedRecipe(&recipe, "fixture")
	recipe = recipe.SelectImage()
	c := isolatedWheelCache(t, files.NewSweeper(1<<30))
	_, err = c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe})
	var failure *contract.CauseError
	if !errors.As(err, &failure) || !failure.Cause.BuildDiskReservationGrew() {
		t.Fatalf("a full machine did not ask for more room: %v", err)
	}
	if next := 2 * c.project.measuredBytes(recipe.Key); next < 1100<<20 {
		t.Fatalf("the next build reserves only %d bytes", next)
	}
	registry.take()
	waitForTestBuildCleanup(t, c)
	c.project.sweep, c.public.sweep = files.NewSweeper(4<<30), files.NewSweeper(4<<30)
	act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe})
	if err != nil {
		t.Fatal(err)
	}
	c.Release(act.Key)
	if got, _ := registry.take(); len(got) != 0 {
		t.Fatalf("the next build downloaded %q again", got)
	}
}

// uv downloads each link it has to plan.
func TestLinksWithAHashAreNotPlannedByTheInstaller(t *testing.T) {
	const at = "https://download.pytorch.org/whl/cpu/"
	digest := strings.Repeat("a", 64)
	rest := "small==1.0\n" +
		"unhashed @ " + at + "unhashed-1.0-py3-none-any.whl\n" +
		"marked @ " + at + "marked-1.0-py3-none-any.whl#sha256=" + digest + " ; python_version > '3'\n" +
		"other @ " + at + "named-1.0-py3-none-any.whl#sha256=" + digest + "\n" +
		"twice @ " + at + "twice-2.0-py3-none-any.whl#sha256=" + digest + "\n" +
		"Twice==1.0\n" +
		"stated @ " + at + "stated-1.0-py3-none-any.whl#sha256=" + digest + " --hash=sha256:" + strings.Repeat("b", 64) + "\n"
	links, left, _, err := planLinks(t.TempDir(), "Torch_Audio @ "+at+"torch_audio-2.1.0%2Bcpu-cp312-cp312-linux_x86_64.whl#sha256="+digest+"\n"+rest)
	if err != nil || left != rest || len(links) != 1 || links[0].name != "torch-audio" || links[0].version != "2.1.0+cpu" || links[0].wheel.digest != digest {
		t.Fatalf("links = %+v, left to plan:\n%s%v", links, left, err)
	}
}

// uv downloads a direct link to plan the install. Those bytes used to take the
// room of the archives, so the next small wheel was refused and the whole
// install moved to a build volume, many times slower.
func TestPlanDownloadsLeaveRoomForTheArchives(t *testing.T) {
	dir := t.TempDir()
	image := filepath.Join(dir, "image")
	hold, err := files.NewSweeper(1<<30).Reserve(t.Context(), contract.DiskWrite{Path: image, Bytes: 24 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release()
	b := &wheelBudget{hold: hold, path: image, write: t.Context(), held: 24 << 20, total: 4 << 20, grew: func(uint64) {}}
	if err := os.WriteFile(filepath.Join(dir, "planned"), bytes.Repeat([]byte("x"), 20<<20), 0600); err != nil {
		t.Fatal(err)
	}
	b.charge(dir, "")() // the last walk charges everything
	b.planned()
	if _, err := b.room(t.Context(), 8<<20); err != nil {
		t.Fatalf("an archive found no room: %v", err)
	}
}

// Room for the build is enough. Keeping its archives must not take more, evict
// more, or leave a larger size behind that fits even less.
func TestIsolatedInstallNeedsNoRoomBeyondItsReservation(t *testing.T) {
	requireBuildVolume(t)
	need(t, "curl")
	raw := make([]byte, 8<<20)
	rand.Read(raw)
	wheels := map[string][]byte{"small-1.0-py3-none-any.whl": fixtureWheel(t, "small"),
		"large-1.0-py3-none-any.whl": fixtureWheelWithMain(t, "large", "print('"+hex.EncodeToString(raw)+"')")}
	useRegistry(t, &wheelRegistry{files: wheels})
	pinnedWheelUV(t, registryPlan(wheels))
	for name, tc := range map[string]struct {
		staging, slack uint64
		inputs         int // of 1 GiB, which waiting experiments read
		direct         bool
	}{
		"tight store":                     {staging: 1 << 30, slack: 4 << 20},
		"store full of waiting inputs":    {staging: 1 << 30, inputs: 8},
		"no room to unpack from archives": {staging: 96 << 20, slack: 4 << 20, direct: true},
	} {
		t.Run(name, func(t *testing.T) {
			sweep := files.NewSweeper(max(2*tc.staging+tc.slack, uint64(tc.inputs)<<30))
			c := isolatedWheelCache(t, sweep)
			c.public.fixedStaging, c.project.fixedStaging = tc.staging, tc.staging
			inputs, needed := &waitingInputs{}, map[string]string{}
			for i := range tc.inputs {
				key := fmt.Sprintf("input/%d", i)
				inputs.entries = append(inputs.entries, contract.CacheEntry{Key: key, Volume: c.root, Bytes: 1 << 30})
				needed[key] = "experiment"
			}
			sweep.Register(inputs)
			sweep.SetNeeded(needed)
			recipe := uvLockRecipe(wheels)
			selectIsolatedRecipe(&recipe, "fixture")
			recipe = recipe.SelectImage()
			var logs bytes.Buffer
			act, err := c.Prepare(t.Context(), contract.EnvRequest{Recipe: recipe, Logs: &logs})
			if err != nil {
				t.Fatalf("%v\n%s", err, logs.String())
			}
			c.Release(act.Key)
			if direct := strings.Contains(logs.String(), "installing directly"); direct != tc.direct {
				t.Errorf("installed directly = %t\n%s", direct, logs.String())
			}
			if left := len(inputs.Entries()); left < tc.inputs-2 {
				t.Errorf("evicted %d of %d waiting inputs", tc.inputs-left, tc.inputs)
			}
			if size := c.project.measuredBytes(recipe.Key); size > tc.staging {
				t.Errorf("the next build reserves %d MiB", size>>20)
			}
		})
	}
}

type waitingInputs struct {
	mu      sync.Mutex
	entries []contract.CacheEntry
}

func (w *waitingInputs) Entries() []contract.CacheEntry {
	w.mu.Lock()
	defer w.mu.Unlock()
	return slices.Clone(w.entries)
}

func (w *waitingInputs) Remove(_ context.Context, key string) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.entries = slices.DeleteFunc(w.entries, func(e contract.CacheEntry) bool { return e.Key == key })
	return nil
}

// Bytes uv has written show as used on the disk, so they must not stay pending
// too. Links from the venv to uv's cache take no room.
func TestWheelInstallChargesWhatItWrites(t *testing.T) {
	root := t.TempDir()
	work := filepath.Join(root, "work")
	venv := filepath.Join(work, "venv")
	if err := os.MkdirAll(venv, 0700); err != nil {
		t.Fatal(err)
	}
	sweep := files.NewSweeper(0)
	hold, err := sweep.Reserve(t.Context(), contract.DiskWrite{Path: filepath.Join(root, "publish"), Bytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Release()
	stop := (&wheelBudget{hold: hold}).charge(work, venv)
	mustWrite(t, filepath.Join(work, "unpacked"), bytes.Repeat([]byte("x"), 16<<20), 0600)
	if err := os.Link(filepath.Join(work, "unpacked"), filepath.Join(venv, "unpacked")); err != nil {
		t.Fatal(err)
	}
	stop()
	id, err := localfs.Volume(root)
	if err != nil {
		t.Fatal(err)
	}
	writes := files.SampleWrites(sweep, []contract.DiskVolume{{ID: id, Roots: []string{root}}})[0].Writes
	if len(writes) != 1 || writes[0].Peak != 64<<20 || writes[0].Remaining > 48<<20 || writes[0].Remaining < 47<<20 {
		t.Fatalf("pending writes: %+v", writes)
	}
}

type zeros struct{}

func (zeros) Read(b []byte) (int, error) { clear(b); return len(b), nil }
