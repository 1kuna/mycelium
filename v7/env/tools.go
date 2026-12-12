package env

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
)

// A worker started by launchd or systemd has the service manager's PATH,
// which rarely holds a user's uv or pixi. A build whose tool is not on PATH
// uses the pinned vendor release instead: fetched once into root/tools,
// checked against its SHA-256, and run by absolute path.

type toolRelease struct{ name, version, url, sha256 string }

// toolChecksums are the archive digests of uv 0.8.22 and pixi 0.81.0.
var toolChecksums = map[string][2]string{
	"darwin/arm64": {"3f61099e261e449527141dbf125629fab33ad696468c8c90cebbac40185a306c", "f4e32ea91970d4e11739488817979a5f2c6ebbb9cedb0d6dea74b2b790b272dc"},
	"linux/arm64":  {"726b72a137fda33565143325f7d31c42cd30ff9ccdf067e00d124d37b4081cb2", "9f8d2113fe9dc01788a65f5c2acec34fa56b1193461a5c3e9a775d6d2d621bcb"},
	"linux/amd64":  {"741ff1f5742c5a4a25d2f829e8395355e43f7a5ae2ebc6368e9ae2df0efb69cf", "7aa3ec39aecceff9062fa2ed4d42cbaa0bdc25ddea727d048e061cf188d434f6"},
}

// Digests of the uv executables extracted from the verified vendor archives.
var isolatedUVChecksums = map[string]string{
	"darwin/arm64": "718d37a860e11a2e41cb16fbbcddf8188a60f769c80bb9be8d9e2ae9d41c9c08",
	"linux/arm64":  "774e2e7e95389267bb58383c9d2af3aa4a422c8d37cd684712772bbba5530c9a",
	"linux/amd64":  "a261804d9493a96e7eebf13bcffc1b7ecc87dbd7da9a2800af94c20182d1a70d",
}

func pinnedTool(name, goos, arch string) (toolRelease, bool) {
	sums, ok := toolChecksums[goos+"/"+arch]
	machine := map[string]string{"amd64": "x86_64", "arm64": "aarch64"}[arch]
	uv, pixi := machine+"-apple-darwin", machine+"-apple-darwin"
	if goos == "linux" {
		uv, pixi = machine+"-unknown-linux-gnu", machine+"-unknown-linux-musl"
	}
	switch {
	case !ok:
		return toolRelease{}, false
	case name == "uv":
		return toolRelease{"uv", "0.8.22", "https://github.com/astral-sh/uv/releases/download/0.8.22/uv-" + uv + ".tar.gz", sums[0]}, true
	case name == "pixi":
		return toolRelease{"pixi", "0.81.0", "https://github.com/prefix-dev/pixi/releases/download/v0.81.0/pixi-" + pixi + ".tar.gz", sums[1]}, true
	}
	return toolRelease{}, false
}

// fetchTool downloads a pinned archive. Tests replace it.
var fetchTool = func(ctx context.Context, url string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	c := http.Client{CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if len(via) > 5 || r.URL.Scheme != "https" {
			return errors.New("tool download redirected off HTTPS")
		}
		return nil
	}}
	res, err := c.Do(req)
	if err != nil {
		return nil, err
	}
	if res.StatusCode != http.StatusOK {
		res.Body.Close()
		return nil, fmt.Errorf("tool download: HTTP %d", res.StatusCode)
	}
	return res.Body, nil
}

// tool resolves a build step's program: PATH first, then uv's and pixi's
// pinned releases. Any other program must be on PATH.
func (c *Cache) tool(ctx context.Context, name, searchPath string) (string, error) {
	for _, dir := range filepath.SplitList(searchPath) {
		if filepath.IsAbs(dir) {
			if p, err := exec.LookPath(filepath.Join(dir, name)); err == nil {
				return p, nil
			}
		}
	}
	r, ok := pinnedTool(name, runtime.GOOS, runtime.GOARCH)
	if !ok {
		return "", fmt.Errorf("%s is not on the environment build PATH", name)
	}
	return c.cachedTool(ctx, r, "")
}

func (c *Cache) cachedTool(ctx context.Context, r toolRelease, digest string) (string, error) {
	unlock, err := c.lockKeyContext(ctx, "tools/"+r.name)
	if err != nil {
		return "", err
	}
	defer unlock()
	dir := filepath.Join(c.root, "tools", r.name+"-"+r.version)
	exe := filepath.Join(dir, r.name)
	expected := digest
	if expected == "" {
		receipt, _ := os.ReadFile(exe + ".sha256")
		expected = string(receipt)
	}
	if expected != "" && fileDigest(ctx, exe) == expected {
		return exe, nil
	}
	body, err := fetchTool(ctx, r.url)
	if err != nil {
		return "", fmt.Errorf("pinned %s release did not download: %w", r.name, err)
	}
	data, err := io.ReadAll(io.LimitReader(body, 128<<20+1))
	body.Close()
	if err != nil {
		return "", fmt.Errorf("read pinned %s archive: %w", r.name, err)
	}
	if len(data) > 128<<20 {
		return "", fmt.Errorf("pinned %s archive is too large", r.name)
	}
	if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != r.sha256 {
		return "", fmt.Errorf("pinned %s archive checksum differs", r.name)
	}
	bin, err := archiveFile(data, r.name)
	if err != nil {
		return "", fmt.Errorf("pinned %s archive: %w", r.name, err)
	}
	sum := sha256.Sum256(bin)
	if digest != "" && hex.EncodeToString(sum[:]) != digest {
		return "", fmt.Errorf("pinned %s executable checksum differs", r.name)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	tmp := exe + ".tmp"
	if err := os.WriteFile(tmp, bin, 0o700); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, exe); err != nil {
		return "", err
	}
	return exe, os.WriteFile(exe+".sha256", []byte(hex.EncodeToString(sum[:])), 0o600)
}

func fileDigest(ctx context.Context, path string) string {
	f, err := os.Open(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, contextReader{ctx, f}); err != nil {
		return ""
	}
	return hex.EncodeToString(h.Sum(nil))
}

// archiveFile returns the one regular file named name in a .tar.gz.
func archiveFile(data []byte, name string) ([]byte, error) {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	var out []byte
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if filepath.Base(h.Name) != name {
			continue
		}
		if out != nil || h.Typeflag != tar.TypeReg || h.Size <= 0 || h.Size > 128<<20 {
			return nil, errors.New("no single regular executable")
		}
		if out, err = io.ReadAll(tr); err != nil {
			return nil, err
		}
	}
	if out == nil {
		return nil, errors.New("missing executable")
	}
	return out, nil
}
