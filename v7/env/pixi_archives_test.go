//go:build linux || darwin

package env

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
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

func TestPrivatePixiDownloads(t *testing.T) {
	c := New(t.TempDir(), &sweeper{}, &protectedRunner{}).(*Cache)
	if c.attemptCache(t.TempDir()).pixiArchives != nil || c.privateCache(t.TempDir()).pixiArchives != c.public {
		t.Fatal("wrong retention scope")
	}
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
