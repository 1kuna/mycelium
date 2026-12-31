package env

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/files"

	"github.com/pelletier/go-toml/v2"
)

type wheelTransport func(*http.Request) (*http.Response, error)

func (f wheelTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type wheelBodyFunc func([]byte) (int, error)

func (f wheelBodyFunc) Read(p []byte) (int, error) { return f(p) }

func TestCanceledDownloadPublishesVerifiedWheel(t *testing.T) {
	const payload = "verified wheel"
	wheel := directWheel{
		filename: "fixture-1.0-py3-none-any.whl",
		source:   "https://files.pythonhosted.org/fixture-1.0-py3-none-any.whl",
		digest:   fmt.Sprintf("%x", sha256.Sum256([]byte(payload))),
	}
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	http.DefaultTransport = wheelTransport(func(req *http.Request) (*http.Response, error) {
		body := wheelBodyFunc(func(p []byte) (int, error) {
			cancel() // the installer stops as the final bytes arrive
			return copy(p, payload), io.EOF
		})
		return &http.Response{StatusCode: http.StatusOK, ContentLength: int64(len(payload)), Body: io.NopCloser(body)}, nil
	})
	cache := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{}).public
	file, err := cache.openDirectWheel(ctx, wheel, t.TempDir(), true, nil)
	if file != nil {
		file.Close()
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled download returned %v", err)
	}
	path := filepath.Join(cache.root, publicWheelDir, wheel.digest)
	got, err := os.ReadFile(path)
	if err != nil || string(got) != payload {
		t.Fatalf("cancellation lost the verified archive: %q, %v", got, err)
	}
}

func TestWheelBrokerLogsRefusedWheel(t *testing.T) {
	const name = "fixture-1.0-py3-none-any.whl"
	plan := wheelPlan{document: map[string]any{}}
	plan.add([]namedWheel{{name: "fixture", version: "1.0", wheel: directWheel{
		filename: name, source: "https://files.pythonhosted.org/" + name,
		digest: fmt.Sprintf("%x", sha256.Sum256([]byte("expected"))),
	}}})
	useRegistry(t, &wheelRegistry{files: map[string][]byte{name: []byte("wrong bytes")}})
	cache := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{}).public
	_, server, err := cache.serveWheels(t.Context(), t.TempDir(), strings.Repeat("a", 64), "", nil, plan, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	defer server.release()
	var diagnostic bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&diagnostic)
	defer log.SetOutput(previous)
	for path := range server.wheels {
		client := http.Client{Transport: &http.Transport{}}
		response, err := client.Get(server.origin() + path)
		if err != nil {
			t.Fatal(err)
		}
		body, readErr := io.ReadAll(response.Body)
		response.Body.Close()
		if response.StatusCode != http.StatusUnprocessableEntity {
			t.Fatalf("wheel broker returned %d with body %q (%v)", response.StatusCode, body, readErr)
		}
	}
	if err := server.close(); !errors.Is(err, contract.ErrPublicEnvironment) {
		t.Fatalf("broker error = %v", err)
	}
	if got := diagnostic.String(); !strings.Contains(got, "SHA-256 mismatch for wheel "+name) {
		t.Fatalf("wheel refusal diagnostic = %q", got)
	}
}

func TestDirectWheelCache(t *testing.T) {
	const payload = "wheel fixture"
	const filename = "fixture-1.0-py3-none-any.whl"
	const source = "https://github.com/org/project/releases/download/v1/" + filename
	const redirect = "https://release-assets.githubusercontent.com/fixture?sig=fixture"
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(payload)))
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	for _, tc := range []struct {
		name, next, pin    string
		status             int
		success, permanent bool
	}{
		{name: "verified redirect", next: redirect, success: true},
		{name: "mismatch", pin: strings.Repeat("0", 64), permanent: true},
		{name: "host lookalike", next: "https://files.pythonhosted.org.invalid/" + filename, permanent: true},
		{name: "private redirect", next: "http://127.0.0.1/" + filename, permanent: true},
		{name: "rate limited", status: http.StatusTooManyRequests},
		{name: "expired redirect signature", next: redirect, status: http.StatusForbidden},
		{name: "registry unavailable", status: http.StatusServiceUnavailable},
		{name: "not found", status: http.StatusNotFound, permanent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			downloads := 0
			http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
				downloads++
				switch r.URL.String() {
				case source:
					if tc.next != "" {
						return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {tc.next}}, Body: http.NoBody}, nil
					}
				case redirect:
					if r.Referer() != "" {
						t.Error("redirect carried a referer")
					}
				default:
					t.Error("download left the allowlist")
					return nil, errors.New("unexpected URL")
				}
				if tc.status != 0 {
					return &http.Response{StatusCode: tc.status, Body: http.NoBody}, nil
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(payload))}, nil
			})
			pin := digest
			if tc.pin != "" {
				pin = tc.pin
			}
			wheel, err := publicWheel(source, pin)
			if err != nil {
				t.Fatal(err)
			}
			clock := contract.NewFakeClock(time.Unix(1_000_000, 0))
			c := newCacheWithClock(t.TempDir(), nil, nil, clock).public
			scratch := t.TempDir()
			f, err := c.openDirectWheel(t.Context(), wheel, scratch, true, nil)
			if errors.Is(err, contract.ErrPublicEnvironment) != tc.permanent || (err == nil) != tc.success {
				t.Fatalf("download: %v", err)
			}
			cached := filepath.Join(c.root, publicWheelDir, pin)
			if !tc.success {
				if _, err := os.Stat(cached); !os.IsNotExist(err) {
					t.Fatalf("unverified wheel reached cache: %v", err)
				}
			} else {
				f.Close()
				clock.Advance(time.Hour)
				f, err = c.openDirectWheel(t.Context(), wheel, scratch, true, nil)
				if err != nil {
					t.Fatal(err)
				}
				b, err := io.ReadAll(f)
				f.Close()
				if err != nil || string(b) != payload || downloads != 2 {
					t.Fatalf("cached wheel: bytes=%q, downloads=%d, err=%v", b, downloads, err)
				}
				if info, err := os.Stat(cached); err != nil || !info.ModTime().Equal(clock.Now()) {
					t.Fatalf("cached wheel recency did not use the injected clock: %v, %v", info, err)
				}
			}
			if entries, err := os.ReadDir(scratch); err != nil || len(entries) != 0 {
				t.Fatalf("download scratch remains: %v, %v", entries, err)
			}
		})
	}
}

func TestDirectWheelRedirectsContinueUntilDownloadOrCycle(t *testing.T) {
	const payload = "verified wheel"
	const filename = "fixture-1.0-py3-none-any.whl"
	const source = "https://github.com/org/project/releases/download/v1/" + filename
	const asset = "https://release-assets.githubusercontent.com/fixture?sig=private&hop="
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	for _, cycle := range []bool{false, true} {
		t.Run(fmt.Sprintf("cycle=%t", cycle), func(t *testing.T) {
			calls := 0
			http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
				calls++
				if calls > 1 && r.Referer() != "" {
					t.Error("redirect carried a referer")
				}
				switch {
				case calls <= 12:
					return &http.Response{StatusCode: http.StatusFound, Header: http.Header{
						"Location": {fmt.Sprintf("%s%d", asset, calls)},
					}, Body: http.NoBody}, nil
				case cycle && calls == 13:
					return &http.Response{StatusCode: http.StatusFound, Header: http.Header{
						"Location": {asset + "1"},
					}, Body: http.NoBody}, nil
				default:
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(payload))}, nil
				}
			})
			wheel, err := publicWheel(source, fmt.Sprintf("%x", sha256.Sum256([]byte(payload))))
			if err != nil {
				t.Fatal(err)
			}
			cache := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{}).public
			f, err := cache.openDirectWheel(t.Context(), wheel, t.TempDir(), true, nil)
			if cycle {
				if !errors.Is(err, contract.ErrPublicEnvironmentBuild) || !strings.Contains(err.Error(), "earlier URL") ||
					strings.Contains(err.Error(), "sig=private") || calls != 13 {
					t.Fatalf("redirect cycle: calls %d, error %v", calls, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			bytes, err := io.ReadAll(f)
			if err != nil || string(bytes) != payload || calls != 13 {
				t.Fatalf("verified wheel: bytes %q, calls %d, error %v", bytes, calls, err)
			}
		})
	}
}

func TestPublicFallbackRetainsOnlyVerifiedWheels(t *testing.T) {
	const first = "https://files.pythonhosted.org/first-1.0-py3-none-any.whl"
	const second = "https://files.pythonhosted.org/second-1.0-py3-none-any.whl"
	const payload = "verified first download"
	req := uvRecipe(t)
	req.Recipe.Key = publicRecipeKey(req.Recipe)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(payload)))
	other := strings.Repeat("b", 64)
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() == first {
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(payload))}, nil
		}
		return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody}, nil
	})
	runner := &stepRunner{install: func(s contract.ProcessSpec) error {
		if len(s.Command) < 5 || s.Command[3] != "pip" {
			return nil
		}
		report := filepath.Join(s.Workdir, wheelPlanFile)
		if s.Command[4] == "compile" {
			return os.WriteFile(report, []byte(fmt.Sprintf(`
lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "first"
version = "1.0"
archive = {url = %q, hashes = {sha256 = %q}}
[[packages]]
name = "second"
version = "1.0"
archive = {url = %q, hashes = {sha256 = %q}}
`, first, digest, second, other)), 0600)
		}
		b, err := os.ReadFile(report)
		if err != nil {
			return err
		}
		var plan struct {
			Packages []struct {
				Archive struct{ URL string }
			}
		}
		if err := toml.Unmarshal(b, &plan); err != nil {
			return err
		}
		client := http.Client{Transport: original}
		for _, p := range plan.Packages {
			resp, err := client.Get(p.Archive.URL)
			if err != nil {
				return err
			}
			resp.Body.Close()
		}
		return nil
	}}
	sweep := files.NewSweeper(0)
	cache := newCacheWithClock(t.TempDir(), sweep, runner, contract.SystemClock{})
	if _, err := cache.public.preparePublic(t.Context(), req); !errors.Is(err, contract.ErrPublicEnvironment) {
		t.Fatalf("public build did not fall back: %v", err)
	}
	if stage := filepath.Join(cache.public.root, publicBuilds, req.Recipe.Key); exists(stage) {
		t.Fatal("failed public build left its staging directory")
	}
	scopes, artifacts, err := PublicRetention(cache.root, req.Recipe.Key)
	if err != nil || !slices.Equal(scopes, []string{contract.RetainedPublicDownloads}) ||
		!slices.Equal(artifacts, []string{"wheel:sha256:" + digest}) {
		t.Fatalf("partial retention: %v, %v, %v", scopes, artifacts, err)
	}
	// A wheel can belong to another live recipe after this failed build's
	// recipe is eligible for reclamation. Keep the original receipt's
	// provenance until the corresponding bytes actually go away.
	sweep.SetNeeded(map[string]string{publicWheelDir + "/" + digest: "experiment"})
	if err := sweep.Trim(t.Context(), cache.root, true); err != nil {
		t.Fatal(err)
	}
	_, artifacts, err = PublicRetention(cache.root, req.Recipe.Key)
	if err != nil || !slices.Equal(artifacts, []string{"wheel:sha256:" + digest}) {
		t.Fatalf("sweep lost the surviving wheel from its receipt: %v, %v", artifacts, err)
	}
	sweep.SetNeeded(nil)
	for range 2 {
		if err := sweep.Trim(t.Context(), cache.root, true); err != nil {
			t.Fatal(err)
		}
	}
	_, artifacts, err = PublicRetention(cache.root, req.Recipe.Key)
	if err != nil || len(artifacts) != 0 || exists(filepath.Join(cache.public.root, wheelUsesDir, req.Recipe.Key)) {
		t.Fatalf("removed wheel left retention evidence: %v, %v", artifacts, err)
	}
}

type stalledWheelBody struct {
	ctx                context.Context
	started, cancelled chan struct{}
}

func (b stalledWheelBody) Read([]byte) (int, error) {
	// The broker can cancel between receiving headers and reading the body.
	// Signal from the read itself so this test always exercises a stalled read.
	close(b.started)
	<-b.ctx.Done()
	close(b.cancelled)
	return 0, b.ctx.Err()
}

// Closing the broker on installer exit must unblock an upstream body read.
func TestPublicWheelBrokerCancelsStalledRead(t *testing.T) {
	const source = "https://files.pythonhosted.org/fixture-1.0-py3-none-any.whl"
	plan, err := parseWheelPlan(fmt.Appendf(nil, `
lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "fixture"
version = "1.0"
archive = {url = %q, hashes = {sha256 = %q}}
`, source, strings.Repeat("a", 64)), false, false)
	if err != nil {
		t.Fatal(err)
	}
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	started, cancelled := make(chan struct{}), make(chan struct{})
	http.DefaultTransport = wheelTransport(func(req *http.Request) (*http.Response, error) {
		body := stalledWheelBody{req.Context(), started, cancelled}
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body)}, nil
	})
	cache := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, broker, err := cache.public.serveWheels(ctx, t.TempDir(), strings.Repeat("a", 64), "", nil, plan, nil, false)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.release()
	done := make(chan error, 1)
	for path := range broker.wheels {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, broker.origin()+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			client := http.Client{Transport: original}
			resp, err := client.Do(req)
			if err == nil {
				err = resp.Body.Close()
			}
			done <- err
		}()
	}
	select {
	case <-started:
	case err := <-done:
		t.Fatalf("broker did not start the download: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := broker.close(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-cancelled:
	default:
		t.Fatal("broker closed without cancelling the upstream body")
	}
	<-done
	if ctx.Err() != nil {
		t.Fatal("broker waited for the caller's deadline")
	}
}

func TestWheelsBuiltHereSkipsTheRestOfTheCache(t *testing.T) {
	cache := t.TempDir()
	const built = "sdists-v9/pypi/pkg/1.0/build/pkg-1.0-py3-none-any.whl"
	for _, name := range []string{built, "wheels-v5/pypi/other/other-1.0-py3-none-any.whl", "sdists-v9/pypi/pkg/1.0/build/src/vendor-1.0-py3-none-any.whl"} {
		mustWrite(t, filepath.Join(cache, filepath.FromSlash(name)), nil, 0600)
	}
	if found, err := wheelsBuiltHere(t.Context(), cache); err != nil || !slices.Equal(found, []string{filepath.FromSlash(built)}) {
		t.Fatalf("built wheels %q, %v", found, err)
	}
	if found, err := wheelsBuiltHere(t.Context(), filepath.Join(cache, "none")); err != nil || found != nil {
		t.Fatalf("a build that downloaded nothing: %q, %v", found, err)
	}
}
