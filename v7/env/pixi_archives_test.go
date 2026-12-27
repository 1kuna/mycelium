//go:build linux || darwin

package env

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"mycelium/v7/contract"
)

func TestPixiArchiveSources(t *testing.T) {
	conda := condaForge + "linux-aarch64/x264-1!164.3095-0.conda"
	wheel := "https://files.pythonhosted.org/packages/ab/cd/" + strings.Repeat("a", 60) + "/numpy-1-py3-none-any.whl"
	digest := strings.Repeat("1", 64)
	lock := fmt.Sprintf(`version: 7
environments:
  default:
    channels:
    - url: %s
    indexes:
    - https://pypi.org/simple
    packages:
      linux-aarch64:
      - conda: %s
      - pypi: %s
packages:
- conda: %s
  sha256: %s
- pypi: %s
  sha256: %s
`, condaForge, conda, wheel, conda, digest, wheel, digest)
	plan, ok := publicPixiPlan([]byte(lock))
	if !ok {
		t.Fatal("public lock refused")
	}
	out, err := plan.rewrite(func(w directWheel) string { return "http://localhost/" + w.filename })
	if err != nil || strings.Count(string(out), "http://localhost/") != 4 || strings.Contains(string(out), wheel) || strings.Contains(string(out), conda) {
		t.Fatalf("lock rewrite: %s %v", out, err)
	}
	for _, edit := range [][2]string{
		{"url: " + condaForge, "url: https://example.org/private/"},
		{conda, "https://conda.anaconda.org/private/noarch/a.conda"},
		{conda, "https://user@conda.anaconda.org/conda-forge/noarch/a.conda"},
		{wheel, wheel + "?token=x"},
		{wheel, "git+https://example.org/pkg"},
		{wheel, "../local.whl"},
		{wheel, "https://example.org/pkg.whl"},
		{"sha256: " + digest, "md5: 1234"},
	} {
		if _, ok := publicPixiPlan([]byte(strings.ReplaceAll(lock, edit[0], edit[1]))); ok {
			t.Errorf("accepted %q", edit[1])
		}
	}
}

func TestPublicPixiArchiveStorage(t *testing.T) {
	c := New(t.TempDir(), &sweeper{}, &protectedRunner{}).(*Cache)
	const body = "verified archive"
	w := directWheel{source: condaForge + "noarch/fixture-1-0.conda", filename: "noarch/fixture-1-0.conda", digest: fmt.Sprintf("%x", sha256.Sum256([]byte(body))), pixi: true}
	old := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = old })
	var fetches atomic.Int32
	http.DefaultTransport = wheelTransport(func(req *http.Request) (*http.Response, error) {
		fetches.Add(1)
		return &http.Response{StatusCode: 200, ContentLength: int64(len(body)), Body: io.NopCloser(strings.NewReader(body))}, nil
	})
	read := func() {
		f, err := c.public.openDirectWheel(t.Context(), w, c.public.root, true, c.public.wheelRoom(1))
		if err != nil {
			t.Error(err)
			return
		}
		defer f.Close()
		b, err := io.ReadAll(f)
		if err != nil || string(b) != body {
			t.Errorf("%q %v", b, err)
		}
	}
	var group sync.WaitGroup
	for range 3 {
		group.Go(read)
	}
	group.Wait()
	if fetches.Load() != 1 {
		t.Fatalf("%d downloads", fetches.Load())
	}
	k := publicWheelDir + "/" + w.digest
	file := filepath.Join(c.public.root, k)
	if err := os.Chmod(file, 0600); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, file, []byte("corrupt"), 0600)
	read()
	if fetches.Load() != 2 {
		t.Fatal("cache hit did not verify bytes")
	}
	if err := c.public.removePublicWheel(k); err != nil {
		t.Fatal(err)
	}
	if len(c.public.publicWheelEntries()) != 0 {
		t.Fatal("archive survived eviction")
	}
	if len(c.public.sweep.(*sweeper).needs) != 2 {
		t.Fatal("missing disk reservation")
	}
	ctx, stop := context.WithCancel(t.Context())
	stop()
	if _, err := c.public.openDirectWheel(ctx, w, c.public.root, true, nil); err == nil {
		t.Fatal("stopped download succeeded")
	}
}

type fullArchiveStore struct{ sweeper }

func (*fullArchiveStore) Need(context.Context, string, uint64) (contract.DiskReservation, error) {
	return nil, &contract.CauseError{Cause: contract.Cause{Code: contract.CauseDiskHeadroom}}
}

func TestPixiArchiveBrokerFallback(t *testing.T) {
	const source = condaForge + "noarch/fixture-1-0.conda"
	const data = "archive"
	raw := fmt.Sprintf("version: 7\nenvironments:\n  default:\n    packages:\n      linux-64:\n      - conda: %s\npackages:\n- conda: %s\n  sha256: %x\n", source, source, sha256.Sum256([]byte(data)))
	r := contract.EnvironmentRecipe{Backend: "pixi", LockFile: "pixi.lock", Files: map[string][]byte{"pixi.lock": []byte(raw)}}
	for _, fault := range []string{"record environment", "record archive", "no room", "unavailable", "cut short", "gone", "wrong digest", "stopped"} {
		t.Run(fault, func(t *testing.T) {
			c := New(t.TempDir(), &sweeper{}, &protectedRunner{}).(*Cache).public
			var bypassed atomic.Bool
			if fault == "no room" {
				c.sweep = &fullArchiveStore{}
			}
			if fault == "record archive" {
				mustWrite(t, filepath.Join(c.root, wheelUsesDir), nil, 0600)
			}
			old := http.DefaultTransport
			t.Cleanup(func() { http.DefaultTransport = old })
			var calls atomic.Int32
			http.DefaultTransport = wheelTransport(func(req *http.Request) (*http.Response, error) {
				calls.Add(1)
				status, body := 200, data
				switch fault {
				case "unavailable":
					status = 503
				case "cut short":
					body = data[:2]
				case "gone":
					status = 404
				case "wrong digest":
					body = "changed"
				}
				return &http.Response{StatusCode: status, ContentLength: int64(len(data)), Body: io.NopCloser(strings.NewReader(body))}, nil
			})
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			lock, s, err := c.servePixi(ctx, r, func(string) error {
				if fault == "stopped" {
					stop()
					return ctx.Err()
				}
				if fault == "record environment" {
					return os.ErrPermission
				}
				return nil
			}, func() { bypassed.Store(true) })
			if fault == "stopped" {
				if err != context.Canceled || s != nil || bypassed.Load() {
					t.Fatal("retried after cancellation")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if s == nil {
				if fault != "record environment" || lock != nil || !bypassed.Load() {
					t.Fatal("unexpected bypass")
				}
				return
			}
			defer s.release()
			_, url, _ := strings.Cut(string(lock), "- conda: ")
			url, _, _ = strings.Cut(url, "\n")
			client := http.Client{Transport: old, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
			for range 2 {
				resp, err := client.Get(url)
				if err != nil {
					t.Fatal(err)
				}
				resp.Body.Close()
				if fault == "gone" || fault == "wrong digest" {
					if resp.StatusCode != 422 || calls.Load() != 1 || bypassed.Load() {
						t.Fatalf("source failure: %s, %d requests", resp.Status, calls.Load())
					}
				} else if resp.StatusCode != 307 || resp.Header.Get("Location") != source || calls.Load() > 1 || !bypassed.Load() {
					t.Fatalf("expected private download, got %s, %d requests, bypassed=%v", resp.Status, calls.Load(), bypassed.Load())
				}
			}
		})
	}
}

func TestPrivatePixiToolChecksDirectDownload(t *testing.T) {
	release, ok := pinnedTool("pixi", runtime.GOOS, runtime.GOARCH)
	if !ok {
		t.Skip("no pinned release")
	}
	old := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = old })
	calls := 0
	http.DefaultTransport = wheelTransport(func(*http.Request) (*http.Response, error) {
		calls++
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("wrong release"))}, nil
	})
	c := New(t.TempDir(), &sweeper{}, &protectedRunner{}).(*Cache).privateCache(t.TempDir(), nil)
	_, err := c.toolBinary(t.Context(), release, false)
	if calls != 1 || err == nil || !strings.Contains(err.Error(), "checksum differs") {
		t.Fatalf("private checksum check: %d requests, %v", calls, err)
	}
}

func TestPrivatePixiKeepsLockAndPackageSource(t *testing.T) {
	bin := t.TempDir()
	t.Setenv("PATH", bin+string(os.PathListSeparator)+"/bin")
	const pixi = `#!/bin/sh
set -eu
case "$1" in
install)
  meta=.pixi/envs/default/conda-meta
  /bin/mkdir -p "$meta" .pixi/envs/default/bin
  source=$(/usr/bin/awk '$2 == "conda:" { print $3; exit }' pixi.lock)
  printf '{"url":"%s"}\n' "$source" > "$meta/fixture-1-0.json"
  ;;
shell-hook) printf '%s\n' '{"environment_variables":{"FIXTURE":"1"}}' ;;
*) exit 2 ;;
esac
`
	mustWrite(t, filepath.Join(bin, "pixi"), []byte(pixi), 0700)
	const source = condaForge + "noarch/fixture-1-0.conda"
	lock := fmt.Appendf(nil, "version: 7\nenvironments:\n  default:\n    packages:\n      linux-64:\n      - conda: %s\npackages:\n- conda: %s\n  sha256: %064x\n", source, source, 1)
	c := New(t.TempDir(), &sweeper{}, &protectedRunner{}).(*Cache)
	var retained bool
	act, err := c.Prepare(t.Context(), contract.EnvRequest{
		Recipe: contract.EnvironmentRecipe{
			Backend: "pixi", LockFile: "pixi.lock",
			Files: map[string][]byte{"pixi.toml": []byte("[workspace]"), "pixi.lock": lock},
		},
		PrivateRoot: t.TempDir(),
		RecordPublicEnvironment: func(string) error {
			retained = true
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for file, want := range map[string][]byte{
		"pixi.lock": lock,
		".pixi/envs/default/conda-meta/fixture-1-0.json": fmt.Appendf(nil, "{\"url\":\"%s\"}\n", source),
	} {
		if got, err := os.ReadFile(filepath.Join(act.Dir, file)); err != nil || !bytes.Equal(got, want) {
			t.Errorf("%s: got %q, want %q (%v)", file, got, want, err)
		}
	}
	if retained {
		t.Error("private Pixi build reported retained public downloads")
	}
}
