package env

import (
	"bufio"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net"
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
			f, err := c.openDirectWheel(t.Context(), wheel, scratch, true, 0)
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
				f, err = c.openDirectWheel(t.Context(), wheel, scratch, true, 0)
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
			f, err := cache.openDirectWheel(t.Context(), wheel, t.TempDir(), true, 0)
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

func TestFailedInstallRetainsOnlyVerifiedWheels(t *testing.T) {
	const first = "https://files.pythonhosted.org/first-1.0-py3-none-any.whl"
	const second = "https://files.pythonhosted.org/second-1.0-py3-none-any.whl"
	const payload = "verified first download"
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
	recipe := testImageRecipe(contract.EnvironmentRecipe{Platform: "cpu", LockFile: wheelPlanFile, Python: "3.12",
		Files: map[string][]byte{wheelPlanFile: fmt.Appendf(nil, `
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
`, first, digest, second, other)}})
	sweep := files.NewSweeper(0)
	cache := newCacheWithClock(t.TempDir(), sweep, &stepRunner{}, contract.SystemClock{})
	stage := t.TempDir()
	mustWrite(t, filepath.Join(stage, wheelPlanFile), recipe.Files[wheelPlanFile], 0600)
	err := cache.public.installPython(t.Context(), contract.EnvRequest{Recipe: recipe}, pythonInstall{
		dir: stage, scratch: stage, logs: io.Discard,
		env: map[string]string{"UV_PROJECT_ENVIRONMENT": filepath.Join(stage, "venv")},
		run: func(_ map[string]string, args ...string) error {
			if args[0] != "pip" {
				return nil
			}
			b, err := os.ReadFile(filepath.Join(stage, wheelPlanFile))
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
			return &buildStepExit{exit: contract.Exit{Code: 1}}
		},
	})
	if !errors.Is(err, contract.ErrPublicEnvironment) {
		t.Fatalf("install did not report the wheel the registry refused: %v", err)
	}
	scopes, artifacts, err := PublicRetention(cache.root, recipe.Key)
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
	_, artifacts, err = PublicRetention(cache.root, recipe.Key)
	if err != nil || !slices.Equal(artifacts, []string{"wheel:sha256:" + digest}) {
		t.Fatalf("sweep lost the surviving wheel from its receipt: %v, %v", artifacts, err)
	}
	sweep.SetNeeded(nil)
	for range 2 {
		if err := sweep.Trim(t.Context(), cache.root, true); err != nil {
			t.Fatal(err)
		}
	}
	_, artifacts, err = PublicRetention(cache.root, recipe.Key)
	if err != nil || len(artifacts) != 0 || exists(filepath.Join(cache.public.root, wheelUsesDir, recipe.Key)) {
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
`, source, strings.Repeat("a", 64)), false)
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
	_, broker, err := cache.public.serveWheels(ctx, t.TempDir(), strings.Repeat("a", 64), "", 0, plan)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.release()
	done := make(chan error, 1)
	for path := range broker.wheels {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+broker.listener.Addr().String()+path, nil)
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

func TestWheelBrokerServesDelayedRequest(t *testing.T) {
	const filename = "fixture-1.0-py3-none-any.whl"
	const payload = "verified wheel fixture"
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(payload)))
	plan, err := parseWheelPlan(fmt.Appendf(nil, `
lock-version = "1.0"
created-by = "uv"
[[packages]]
name = "fixture"
version = "1.0"
archive = {url = "https://files.pythonhosted.org/%s", hashes = {sha256 = %q}}
`, filename, digest), false)
	if err != nil {
		t.Fatal(err)
	}
	original := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = original })
	http.DefaultTransport = wheelTransport(func(req *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(payload))}, nil
	})
	cache := newCacheWithClock(t.TempDir(), nil, nil, contract.SystemClock{})
	_, broker, err := cache.public.serveWheels(t.Context(), t.TempDir(), "", "", 0, plan)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.release()
	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", broker.listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(12 * time.Second)); err != nil {
		t.Fatal(err)
	}
	for path := range broker.wheels {
		if _, err := fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: fixture\r\n", path); err != nil {
			t.Fatal(err)
		}
	}
	// Finish the header after the retired five-second allowance.
	time.Sleep(6 * time.Second)
	if _, err := io.WriteString(conn, "\r\n"); err != nil {
		t.Fatal(err)
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: http.MethodGet})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil || res.StatusCode != http.StatusOK || string(body) != payload {
		t.Fatalf("delayed wheel response: status %d, body %q, error %v", res.StatusCode, body, err)
	}
}
