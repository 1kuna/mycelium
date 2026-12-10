package env

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"mycelium/v7/contract"
)

const (
	publicWheelDir    = "downloads/public-wheels"
	stagedWheelDir    = ".direct-wheels"
	wheelDownloadFile = ".myce-wheel-download"
)

// stageDirectWheels gives uv the exact bytes we checked. The build consumes
// local links with the original wheel filenames, without another URL fetch.
func (c *Cache) stageDirectWheels(ctx context.Context, dir string, lock []byte) ([]byte, error) {
	entries, ok := publicRequirements(string(lock))
	if !ok {
		return nil, invalidRecipe(invalid("job_environment_invalid", "requirements are not eligible for the public cache"))
	}
	var lines []string
	staged := false
	for _, entry := range entries {
		if entry.wheel == nil {
			lines = append(lines, entry.line)
			continue
		}
		staged = true
		wheel := *entry.wheel
		local := filepath.Join(dir, stagedWheelDir, wheel.digest, wheel.filename)
		if err := c.stageDirectWheel(ctx, wheel, local, filepath.Join(dir, wheelDownloadFile)); err != nil {
			return nil, err
		}
		path := filepath.ToSlash(local)
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		u := url.URL{Scheme: "file", Path: path, Fragment: "sha256=" + wheel.digest}
		lines = append(lines, wheel.name+" @ "+u.String()+wheel.marker)
	}
	if !staged {
		return lock, nil
	}
	return []byte(strings.Join(lines, "\n") + "\n"), nil
}

func (c *Cache) stageDirectWheel(ctx context.Context, wheel directWheel, local, scratch string) error {
	key := publicWheelDir + "/" + wheel.digest
	unlock := c.lockKey(key)
	defer unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(local), 0700); err != nil {
		return err
	}
	cached := filepath.Join(c.root, key)
	if _, err := os.Stat(cached); errors.Is(err, fs.ErrNotExist) {
		if err := os.MkdirAll(filepath.Dir(cached), 0700); err != nil {
			return err
		}
		if err := downloadDirectWheel(ctx, wheel, cached, scratch); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if err := os.Link(cached, local); err != nil && !errors.Is(err, fs.ErrExist) {
		return err
	}
	now := time.Now()
	_ = os.Chtimes(cached, now, now)
	return nil
}

func downloadDirectWheel(ctx context.Context, wheel directWheel, cached, scratch string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wheel.source, nil)
	if err != nil {
		return err
	}
	client := http.Client{CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 || publicPythonURL(req.URL.String()) == nil {
			return errors.New("public wheel download redirected outside the HTTPS allowlist or exceeded the redirect limit")
		}
		return nil
	}}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("download public wheel %s: HTTP %d", wheel.filename, resp.StatusCode)
	}
	f, err := os.OpenFile(scratch, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0400)
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	h := sha256.New()
	_, err = io.Copy(io.MultiWriter(f, h), resp.Body)
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if hex.EncodeToString(h.Sum(nil)) != wheel.digest {
		return invalidRecipe(invalid("job_environment_invalid", "SHA-256 mismatch for public wheel "+wheel.filename))
	}
	// Only the verified file becomes visible in the shared download cache.
	return os.Rename(f.Name(), cached)
}

func (c *Cache) publicWheelEntries() []contract.CacheEntry {
	dir := filepath.Join(c.root, publicWheelDir)
	entries, _ := os.ReadDir(dir)
	var out []contract.CacheEntry
	for _, entry := range entries {
		if !wheelDigest.MatchString(entry.Name()) || !entry.Type().IsRegular() {
			continue
		}
		if info, err := entry.Info(); err == nil {
			out = append(out, contract.CacheEntry{
				Key: publicWheelDir + "/" + entry.Name(), Volume: dir,
				Bytes: uint64(info.Size()), LastUsed: info.ModTime(),
			})
		}
	}
	return out
}
