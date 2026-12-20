package env

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"

	"mycelium/v7/contract"
	"mycelium/v7/localfs"
)

// ToolCheck asks for the executables on a single execution lane. A launch
// verifies the bytes again, even when an installer preserved timestamps.
type ToolCheck struct {
	Names  []string
	Verify bool
}

type ToolProbe struct {
	mu    sync.Mutex
	files map[string]toolFile
}

type toolFile struct {
	path     string
	info     os.FileInfo
	revision string
}

// Versions never executes the tool or publishes the worker's PATH. A name
// with no revision can run an ordinary command but cannot support a proof.
func (p *ToolProbe) Versions(ctx context.Context, req ToolCheck) map[string]string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.files == nil {
		p.files = make(map[string]toolFile)
	}
	found := make(map[string]string)
	for _, name := range req.Names {
		if ctx.Err() != nil {
			break
		}
		if name == "" || name != filepath.Base(name) || filepath.VolumeName(name) != "" {
			continue
		}
		path, err := exec.LookPath(name)
		if err != nil {
			delete(p.files, name)
			continue
		}
		found[name] = ""
		info, err := os.Stat(path)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		// Include native change times where available. An installer can
		// restore the old mtime after rewriting a file in place.
		if old, ok := p.files[name]; ok && !req.Verify && path == old.path &&
			os.SameFile(info, old.info) && reflect.DeepEqual(info.Sys(), old.info.Sys()) {
			found[name] = old.revision
			continue
		}
		sum := fileDigest(ctx, path)
		after, err := os.Stat(path)
		if sum == "" || err != nil || !os.SameFile(info, after) || info.Size() != after.Size() || !info.ModTime().Equal(after.ModTime()) {
			delete(p.files, name)
			continue
		}
		revision := sha256.Sum256([]byte(path + "\x00" + sum))
		found[name] = hex.EncodeToString(revision[:])
		p.files[name] = toolFile{path, after, found[name]}
	}
	return found
}

// A worker started by launchd or systemd has the service manager's PATH,
// which rarely holds a user's uv or pixi. A build whose tool is not on PATH
// uses the pinned vendor release instead: fetched once into root/tools,
// checked against its SHA-256, and run by absolute path.

type toolRelease struct{ name, version, url, sha256 string }

const (
	pinnedUVVersion   = "0.9.27"
	pinnedPixiVersion = "0.81.0"
)

// toolChecksums are the archive digests of the pinned uv and Pixi releases.
var toolChecksums = map[string][2]string{
	"darwin/arm64": {"1359538ed8664d172692cf4719ee0933a4a3bfb22fc91b0be1e19e7bdd8f5ef3", "f4e32ea91970d4e11739488817979a5f2c6ebbb9cedb0d6dea74b2b790b272dc"},
	"linux/arm64":  {"a58b3b77a25620ae15ff3587049b755c7cbf3eaa7df187620b3e6c3dbf71daa0", "9f8d2113fe9dc01788a65f5c2acec34fa56b1193461a5c3e9a775d6d2d621bcb"},
	"linux/amd64":  {"8636e693ea0e05f5f4294b161f816c4d8df065267fdb0405cfb84c8e326991fa", "7aa3ec39aecceff9062fa2ed4d42cbaa0bdc25ddea727d048e061cf188d434f6"},
}

// Digests of the uv executables extracted from the verified vendor archives.
var isolatedUVChecksums = map[string]string{
	"darwin/arm64": "3147f4612d9eb6958c1b26990622899c58169c9f7bd56b2bd75e91dad8459d22",
	"linux/arm64":  "878eb4d6f290161c5639afe0a7b515bc70a240ebe156355111c1db55f294d0f0",
	"linux/amd64":  "13b335cfb84d5ec0a649ce071d6eb7c1e81496412caf9646f75434049da9d85c",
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
		return toolRelease{"uv", pinnedUVVersion, "https://github.com/astral-sh/uv/releases/download/" + pinnedUVVersion + "/uv-" + uv + ".tar.gz", sums[0]}, true
	case name == "pixi":
		return toolRelease{"pixi", pinnedPixiVersion, "https://github.com/prefix-dev/pixi/releases/download/v" + pinnedPixiVersion + "/pixi-" + pixi + ".tar.gz", sums[1]}, true
	}
	return toolRelease{}, false
}

// Redirect targets for tools and wheels can contain signed asset queries.
// Keep the underlying failure without including the redirected URL in logs.
func downloadError(err error) error {
	var failed *url.Error
	if errors.As(err, &failed) && failed.Err != nil {
		// net/http quotes the raw Location header when parsing fails.
		if strings.Contains(failed.Err.Error(), "?") {
			return errors.New("invalid redirect or download URL")
		}
		return failed.Err
	}
	return err
}

// fetchTool downloads a pinned archive. Tests replace it.
var fetchTool = func(ctx context.Context, url string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	c := http.Client{CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if r.URL.Scheme != "https" {
			return errors.New("tool download redirected off HTTPS")
		}
		if slices.ContainsFunc(via, func(previous *http.Request) bool { return previous.URL.String() == r.URL.String() }) {
			return errors.New("tool download returned to an earlier URL before delivering the archive")
		}
		r.Header.Del("Referer")
		return nil
	}}
	res, err := c.Do(req)
	if err != nil {
		return nil, downloadError(err)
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
		return "", fmt.Errorf("%s is not on the environment build PATH: %w", name, exec.ErrNotFound)
	}
	return c.cachedTool(ctx, r, "", false)
}

func (c *Cache) cachedTool(ctx context.Context, r toolRelease, digest string, noEvict bool) (string, error) {
	unlock, err := c.lockKeyContext(ctx, "tools/"+r.name)
	if err != nil {
		return "", err
	}
	defer unlock()
	dir := filepath.Join(c.root, "tools", r.name+"-"+r.version)
	exe := filepath.Join(dir, r.name)
	if r.name == "uv" && c.buildTools != nil {
		digest = isolatedUVChecksums[runtime.GOOS+"/"+runtime.GOARCH]
	}
	expected := digest
	if expected == "" {
		receipt, _ := os.ReadFile(exe + ".sha256")
		expected = string(receipt)
	}
	if expected != "" && fileDigest(ctx, exe) == expected {
		return exe, nil
	}
	bin, err := c.toolBinary(ctx, r, noEvict)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(bin)
	if digest != "" && hex.EncodeToString(sum[:]) != digest {
		return "", fmt.Errorf("pinned %s executable checksum differs", r.name)
	}
	tmp := exe + ".tmp-" + rand.Text()
	if c.sweep != nil {
		budget, err := localfs.NewWriteBudget(c.root)
		if err != nil {
			return "", err
		}
		if err := budget.Add("tools/version/tool", uint64(len(bin))); err != nil {
			return "", err
		}
		if err := budget.Add("checksum", sha256.Size*2); err != nil {
			return "", err
		}
		hold, err := c.sweep.Reserve(ctx, contract.DiskWrite{Path: tmp, Bytes: budget.Bytes, NoEvict: noEvict})
		if err != nil {
			return "", err
		}
		defer hold.Release()
	}
	defer os.Remove(tmp)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	if err := os.WriteFile(tmp, bin, 0o700); err != nil {
		return "", err
	}
	if err := os.Rename(tmp, exe); err != nil {
		return "", err
	}
	return exe, os.WriteFile(exe+".sha256", []byte(hex.EncodeToString(sum[:])), 0o600)
}

func (c *Cache) toolBinary(ctx context.Context, r toolRelease, noEvict bool) ([]byte, error) {
	// A private install gets its own copy of the verified worker tool.
	// Keep package downloads and installer state inside the attempt.
	if r.name == "uv" && c.buildTools != nil {
		source, err := c.isolatedUV(ctx, noEvict)
		if err != nil {
			return nil, err
		}
		return os.ReadFile(source.path)
	}
	body, err := fetchTool(ctx, r.url)
	if err != nil {
		return nil, fmt.Errorf("pinned %s release did not download: %w", r.name, err)
	}
	data, err := io.ReadAll(io.LimitReader(body, 128<<20+1))
	body.Close()
	if err != nil {
		return nil, fmt.Errorf("read pinned %s archive: %w", r.name, err)
	}
	if len(data) > 128<<20 {
		return nil, fmt.Errorf("pinned %s archive is too large", r.name)
	}
	if sum := sha256.Sum256(data); hex.EncodeToString(sum[:]) != r.sha256 {
		return nil, fmt.Errorf("pinned %s archive checksum differs", r.name)
	}
	bin, err := archiveFile(data, r.name)
	if err != nil {
		return nil, fmt.Errorf("pinned %s archive: %w", r.name, err)
	}
	return bin, nil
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
