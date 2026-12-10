package env

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"mycelium/v7/contract"
)

type wheelTransport func(*http.Request) (*http.Response, error)

func (f wheelTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestInterruptedDirectWheelDownloadIsRemoved(t *testing.T) {
	root := t.TempDir()
	c := New(root, nil, nil).(*Cache)
	dir := c.envDir(strings.Repeat("a", 64))
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	partial := filepath.Join(dir, ".myce-wheel-download")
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
	}{
		{name: "verified"},
		{name: "mismatch", pin: strings.Repeat("a", 64), wantError: "SHA-256 mismatch"},
		{name: "private redirect", redirect: "https://registry.invalid/" + wheel, wantError: "redirected outside the HTTPS allowlist"},
		{name: "public redirect", redirect: mirror},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var gotURLs []string
			http.DefaultTransport = wheelTransport(func(r *http.Request) (*http.Response, error) {
				gotURLs = append(gotURLs, r.URL.String())
				switch r.URL.String() {
				case source, mirror:
				default:
					return nil, errors.New("unexpected download destination")
				}
				if r.URL.String() == source && tc.redirect != "" {
					return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {tc.redirect}}, Body: http.NoBody}, nil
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
			run := &stepRunner{}
			c := New(root, nil, run)
			req.Recipe = recipe(source)
			act, err := c.Prepare(t.Context(), req)
			key := "downloads/public-wheels/" + pin
			cached := filepath.Join(root, key)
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
				if _, err := os.Stat(cached); !os.IsNotExist(err) {
					t.Fatalf("unverified wheel reached cache: %v", err)
				}
				if ready := c.Ready(contract.Inventory{}); len(ready) != 0 {
					t.Fatalf("unverified environment is ready: %v", ready)
				}
				if entries := c.(*Cache).Entries(); len(entries) != 0 {
					t.Fatalf("unverified build or wheel remains: %v", entries)
				}
				if len(run.record()) != 0 || len(gotURLs) != 1 {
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
			if err := c.(*Cache).Remove(t.Context(), key); err != nil {
				t.Fatalf("evict verified wheel: %v", err)
			}
			if _, err := os.Stat(cached); !os.IsNotExist(err) {
				t.Fatalf("wheel remained after eviction: %v", err)
			}
		})
	}
}
