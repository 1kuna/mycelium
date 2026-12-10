package env

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pelletier/go-toml/v2"
	"mycelium/v7/confine"
	"mycelium/v7/contract"
)

const (
	publicWheelDir    = "downloads/public-wheels"
	stagedWheelDir    = ".direct-wheels"
	wheelDownloadFile = ".myce-wheel-download"
)

type servedWheel struct {
	wheel directWheel
	once  sync.Once
	file  *os.File
	err   error
}

// wheelServer replaces pinned URLs for one installation. uv selects the
// active requirements for its interpreter and requests only their wheels.
// Each response comes from a verified file descriptor.
type wheelServer struct {
	listener net.Listener
	cancel   context.CancelFunc
	server   http.Server
	mu       sync.RWMutex
	closed   bool
	wheels   map[string]*servedWheel
}

func (c *Cache) serveDirectWheels(ctx context.Context, dir string, r contract.EnvironmentRecipe) (string, []byte, *wheelServer, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, nil, err
	}
	w := &wheelServer{listener: listener, wheels: make(map[string]*servedWheel)}
	add := func(wheel directWheel) string {
		path := "/" + rand.Text() + "/" + wheel.filename
		w.wheels[path] = &servedWheel{wheel: wheel}
		return "http://" + listener.Addr().String() + path
	}
	name, lock, err := rewriteDirectWheels(r, add)
	if err != nil {
		listener.Close()
		return "", nil, nil, err
	}
	scratch := filepath.Join(dir, stagedWheelDir)
	if err := os.Mkdir(scratch, 0700); err != nil {
		listener.Close()
		return "", nil, nil, err
	}
	ctx, w.cancel = context.WithCancel(ctx)
	w.server.ReadHeaderTimeout = 5 * time.Second
	w.server.Handler = http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		w.mu.RLock()
		defer w.mu.RUnlock()
		entry := w.wheels[req.URL.Path]
		if w.closed || entry == nil || req.Method != http.MethodGet && req.Method != http.MethodHead {
			http.NotFound(out, req)
			return
		}
		entry.once.Do(func() { entry.file, entry.err = c.openDirectWheel(ctx, entry.wheel, scratch) })
		if entry.err != nil {
			status := http.StatusBadGateway
			if errors.Is(entry.err, contract.ErrPublicEnvironment) {
				status = http.StatusUnprocessableEntity
			}
			http.Error(out, "wheel verification or download failed", status)
			return
		}
		info, err := entry.file.Stat()
		if err != nil {
			http.Error(out, "wheel unavailable", http.StatusInternalServerError)
			return
		}
		http.ServeContent(out, req, entry.wheel.filename, time.Time{}, io.NewSectionReader(entry.file, 0, info.Size()))
	})
	go w.server.Serve(listener)
	return name, lock, w, nil
}

func (w *wheelServer) close() error {
	w.cancel()
	_ = w.server.Close()
	_ = w.listener.Close()
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	var failures error
	for _, entry := range w.wheels {
		failures = errors.Join(failures, entry.err)
		if entry.file != nil {
			_ = entry.file.Close()
		}
	}
	return failures
}

// downloadedDigests runs after close has joined the handlers.
func (w *wheelServer) downloadedDigests() []string {
	var digests []string
	for _, entry := range w.wheels {
		if entry.file != nil {
			digests = append(digests, entry.wheel.digest)
		}
	}
	slices.Sort(digests)
	return slices.Compact(digests)
}

func rewriteDirectWheels(r contract.EnvironmentRecipe, add func(directWheel) string) (string, []byte, error) {
	invalidLock := invalidRecipe(invalid("job_environment_invalid", "lock is not eligible for verified direct wheels"))
	if lock := r.Files["requirements.txt"]; lock != nil {
		entries, ok := publicRequirements(string(lock))
		if !ok {
			return "", nil, invalidLock
		}
		var lines []string
		for _, entry := range entries {
			if entry.wheel == nil {
				lines = append(lines, entry.line)
				continue
			}
			wheel := *entry.wheel
			lines = append(lines, wheel.name+" @ "+add(wheel)+"#sha256="+wheel.digest+wheel.marker)
		}
		return "requirements.txt", []byte(strings.Join(lines, "\n") + "\n"), nil
	}

	lock := r.Files["uv.lock"]
	wheels, ok := publicUVLock(lock, r.Files["pyproject.toml"])
	if !ok {
		return "", nil, invalidLock
	}
	var document map[string]any
	if err := toml.Unmarshal(lock, &document); err != nil {
		return "", nil, err
	}
	packages, _ := document["package"].([]any)
	replaced := make(map[string]bool)
	for _, raw := range packages {
		p, _ := raw.(map[string]any)
		source, _ := p["source"].(map[string]any)
		address, _ := source["url"].(string)
		if wheel, ok := wheels[address]; ok {
			artifacts, _ := p["wheels"].([]any)
			if len(artifacts) != 1 {
				return "", nil, invalidLock
			}
			artifact, ok := artifacts[0].(map[string]any)
			if !ok {
				return "", nil, invalidLock
			}
			local := add(wheel)
			source["url"], artifact["url"] = local, local
			// The verified hash is authoritative, even for an incorrect lock size.
			delete(artifact, "size")
			replaced[address] = true
		}
	}
	if len(replaced) != len(wheels) {
		return "", nil, invalidLock
	}
	b, err := toml.Marshal(document)
	return "uv.lock", b, err
}

func (c *Cache) openDirectWheel(ctx context.Context, wheel directWheel, scratch string) (*os.File, error) {
	key := publicWheelDir + "/" + wheel.digest
	unlock := c.lockKey(key)
	defer unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cached := filepath.Join(c.root, key)
	if f, err := verifyCachedWheel(ctx, cached, wheel); err == nil {
		now := time.Now()
		_ = os.Chtimes(cached, now, now)
		return f, nil
	} else if ctx.Err() != nil {
		return nil, ctx.Err()
	} else if !errors.Is(err, fs.ErrNotExist) {
		// Remove the entry from the digest namespace before fetching. The
		// quarantined entry is disposable, including symlinks and directories.
		quarantine := filepath.Join(scratch, ".invalid-"+rand.Text())
		if err := os.Rename(cached, quarantine); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		defer os.RemoveAll(quarantine)
	}
	if err := os.MkdirAll(filepath.Dir(cached), 0700); err != nil {
		return nil, err
	}
	return downloadDirectWheel(ctx, wheel, cached, scratch)
}

func verifyCachedWheel(ctx context.Context, path string, wheel directWheel) (*os.File, error) {
	f, err := confine.Open(filepath.Dir(path), filepath.Base(path))
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil {
		err = verifyWheelBytes(ctx, f, wheel, info.Size(), io.Discard)
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

func verifyWheelBytes(ctx context.Context, r io.Reader, wheel directWheel, size int64, dst io.Writer) error {
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(dst, h), contextReader{ctx, r})
	if err != nil {
		return err
	}
	if size >= 0 && n != size {
		return fmt.Errorf("size mismatch for public wheel %s", wheel.filename)
	}
	if n == 0 || hex.EncodeToString(h.Sum(nil)) != wheel.digest {
		return fmt.Errorf("%w: SHA-256 mismatch for public wheel %s", contract.ErrPublicEnvironment, wheel.filename)
	}
	return nil
}

type contextReader struct {
	context.Context
	io.Reader
}

func (r contextReader) Read(b []byte) (int, error) {
	if err := r.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(b)
}

func downloadDirectWheel(ctx context.Context, wheel directWheel, cached, scratch string) (*os.File, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wheel.source, nil)
	if err != nil {
		return nil, err
	}
	client := http.Client{CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 10 || publicArtifactURL(req.URL.String(), true) == nil {
			return fmt.Errorf("%w: public wheel download redirected outside the HTTPS allowlist or exceeded the redirect limit", contract.ErrPublicEnvironment)
		}
		req.Header.Del("Referer") // signed asset URLs can appear in the redirect chain
		return nil
	}}
	resp, err := client.Do(req)
	if err != nil {
		// The URL in a redirect error may carry a signed asset query.
		var failed *url.Error
		if errors.As(err, &failed) && failed.Err != nil {
			err = failed.Err
		}
		return nil, fmt.Errorf("download public wheel %s: %w", wheel.filename, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("download public wheel %s: HTTP %d", wheel.filename, resp.StatusCode)
		switch resp.StatusCode {
		case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		default:
			if resp.StatusCode < 500 {
				err = fmt.Errorf("%w: %w", contract.ErrPublicEnvironment, err)
			}
		}
		return nil, err
	}
	f, err := os.CreateTemp(scratch, wheelDownloadFile+"-")
	if err != nil {
		return nil, err
	}
	defer os.Remove(f.Name())
	expected := resp.ContentLength
	if expected == 0 { // an unspecified body length on a custom transport
		expected = -1
	}
	err = verifyWheelBytes(ctx, resp.Body, wheel, expected, f)
	if err == nil {
		err = f.Chmod(0400)
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if err := os.Rename(f.Name(), cached); err != nil {
		return nil, err
	}
	return confine.Open(filepath.Dir(cached), filepath.Base(cached))
}

func (c *Cache) publicWheelEntries() []contract.CacheEntry {
	dir := filepath.Join(c.root, publicWheelDir)
	entries, _ := os.ReadDir(dir)
	var out []contract.CacheEntry
	for _, entry := range entries {
		if !wheelDigest.MatchString(entry.Name()) {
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
