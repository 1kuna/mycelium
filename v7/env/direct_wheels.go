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
	"sync"
	"time"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
)

const (
	publicWheelDir    = "downloads/public-wheels"
	wheelDownloadFile = ".myce-wheel-download"
)

type servedWheel struct {
	wheel directWheel
	done  chan struct{}
	file  *os.File
	err   error
	held  bool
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
	fetches  sync.WaitGroup
	wheels   map[string]*servedWheel
	cache    *Cache
	project  string
}

func (c *Cache) serveWheels(ctx context.Context, scratch, key, project string, plan wheelPlan) ([]byte, *wheelServer, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	w := &wheelServer{listener: listener, wheels: make(map[string]*servedWheel), cache: c, project: project}
	add := func(wheel directWheel) string {
		path := "/" + rand.Text() + "/" + wheel.filename
		w.wheels[path] = &servedWheel{wheel: wheel}
		return "http://" + listener.Addr().String() + path
	}
	lock, err := plan.rewrite(add)
	if err != nil {
		listener.Close()
		return nil, nil, err
	}
	ctx, w.cancel = context.WithCancel(ctx)
	w.server.ReadHeaderTimeout = 5 * time.Second
	w.server.Handler = http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		w.mu.Lock()
		entry := w.wheels[req.URL.Path]
		if w.closed || entry == nil || req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.mu.Unlock()
			http.NotFound(out, req)
			return
		}
		if entry.done == nil {
			entry.done = make(chan struct{})
			w.fetches.Add(1)
			go w.fetch(ctx, key, scratch, entry)
		}
		done := entry.done
		w.mu.Unlock()
		select {
		case <-done:
		case <-req.Context().Done():
			return
		}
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
	return lock, w, nil
}

// fetch belongs to the installer, so a client's retried range request
// can reuse it. The installer cancels all outstanding fetches when it exits.
func (w *wheelServer) fetch(ctx context.Context, key, scratch string, entry *servedWheel) {
	defer w.fetches.Done()
	defer close(entry.done)
	if entry.wheel.size > 0 {
		entry.file, entry.err = w.openProjectWheel(ctx, scratch, entry.wheel)
		return
	}
	c := w.wheelCache()
	if key != "" {
		if entry.err = c.recordWheelUse(key, entry.wheel.digest); entry.err != nil {
			return
		}
	}
	c.mu.Lock()
	c.inUse[publicWheelDir+"/"+entry.wheel.digest]++
	c.mu.Unlock()
	entry.held = true
	entry.file, entry.err = c.openDirectWheel(ctx, entry.wheel, scratch, key != "")
}

func (w *wheelServer) close() error {
	w.mu.Lock()
	w.closed = true // no new fetches may register after this point
	w.mu.Unlock()
	w.cancel()
	_ = w.server.Close()
	_ = w.listener.Close()
	w.fetches.Wait()
	return w.downloadFailures()
}

func (w *wheelServer) completed() map[string]*servedWheel {
	w.mu.RLock()
	defer w.mu.RUnlock()
	out := make(map[string]*servedWheel)
	for path, entry := range w.wheels {
		select {
		case <-entry.done:
			out[path] = entry
		default:
		}
	}
	return out
}

func (w *wheelServer) downloadFailures() error {
	var failures error
	for _, entry := range w.completed() {
		if !errors.Is(entry.err, context.Canceled) {
			failures = errors.Join(failures, entry.err)
		}
	}
	return failures
}

func (w *wheelServer) origin() string {
	return "http://" + w.listener.Addr().String()
}

func (w *wheelServer) release() {
	_ = w.close()
	for _, entry := range w.wheels {
		if entry.file != nil {
			_ = entry.file.Close()
		}
		if entry.held {
			w.wheelCache().Release(publicWheelDir + "/" + entry.wheel.digest)
		}
	}
}

func (w *wheelServer) wheelCache() *Cache {
	if w.cache.sharedWheels != nil {
		return w.cache.sharedWheels
	}
	return w.cache
}

func (w *wheelServer) openProjectWheel(ctx context.Context, scratch string, wheel directWheel) (*os.File, error) {
	if w.project == "" || w.cache.getProjectWheel == nil {
		return nil, contract.ErrPublicEnvironment
	}
	ref := contract.FileRef{SHA256: wheel.digest, SizeBytes: wheel.size}
	dest := filepath.Join(scratch, wheelDownloadFile+"-"+rand.Text())
	if err := w.cache.getProjectWheel(ctx, w.project, ref, dest); err != nil {
		return nil, fmt.Errorf("fetch project wheel %s: %w", wheel.filename, err)
	}
	defer os.Remove(dest)
	return verifyCachedWheel(ctx, dest, wheel)
}

func (c *Cache) openDirectWheel(ctx context.Context, wheel directWheel, scratch string, retain bool) (*os.File, error) {
	key := publicWheelDir + "/" + wheel.digest
	cached := filepath.Join(c.root, key)
	f, err := c.cachedWheel(ctx, key, cached, scratch, wheel)
	if f != nil || err != nil {
		return f, err
	}
	// Unhashed requirements get their immutable key only after uv selects
	// the wheels. Never leave a shared download before journaling that key.
	if !retain {
		cached = filepath.Join(scratch, key)
	}
	if err := os.MkdirAll(filepath.Dir(cached), 0700); err != nil {
		return nil, err
	}
	return c.downloadDirectWheel(ctx, wheel, cached, scratch)
}

// Lock the local digest lookup and quarantine only. Concurrent misses can
// download independently and publish the same verified bytes by rename.
func (c *Cache) cachedWheel(ctx context.Context, key, cached, scratch string, wheel directWheel) (*os.File, error) {
	unlock, err := c.lockKeyContext(ctx, key)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if f, err := verifyCachedWheel(ctx, cached, wheel); err == nil {
		now := c.clock.Now()
		_ = os.Chtimes(cached, now, now)
		return f, nil
	} else if ctx.Err() != nil {
		return nil, ctx.Err()
	} else if !errors.Is(err, fs.ErrNotExist) {
		quarantine := filepath.Join(scratch, ".invalid-"+rand.Text())
		if err := os.Rename(cached, quarantine); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		_ = os.RemoveAll(quarantine)
	}
	return nil, nil
}

func verifyCachedWheel(ctx context.Context, path string, wheel directWheel) (*os.File, error) {
	f, err := confine.Open(filepath.Dir(path), filepath.Base(path))
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil {
		size := info.Size()
		if wheel.size > 0 {
			size = wheel.size
		}
		err = verifyWheelBytes(ctx, f, wheel, size, io.Discard)
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		f.Close()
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
		return fmt.Errorf("size mismatch for wheel %s", wheel.filename)
	}
	if n == 0 || hex.EncodeToString(h.Sum(nil)) != wheel.digest {
		return fmt.Errorf("%w: SHA-256 mismatch for wheel %s", contract.ErrPublicEnvironment, wheel.filename)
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

func (c *Cache) downloadDirectWheel(ctx context.Context, wheel directWheel, cached, scratch string) (*os.File, error) {
	if publicArtifactURL(wheel.source, false) == nil {
		return nil, contract.ErrPublicEnvironment
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wheel.source, nil)
	if err != nil {
		return nil, err
	}
	client := http.Client{CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if publicArtifactURL(req.URL.String(), true) == nil {
			return fmt.Errorf("%w: public wheel download redirected outside the HTTPS allowlist", contract.ErrPublicEnvironment)
		}
		if slices.ContainsFunc(via, func(previous *http.Request) bool { return previous.URL.String() == req.URL.String() }) {
			return fmt.Errorf("%w: public wheel download returned to an earlier URL before delivering the wheel", contract.ErrPublicEnvironmentBuild)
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
		case http.StatusNotFound, http.StatusGone:
			err = fmt.Errorf("%w: %w", contract.ErrPublicEnvironment, err)
		case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests:
		default:
			if resp.StatusCode < 500 {
				err = fmt.Errorf("%w: %w", contract.ErrPublicEnvironmentBuild, err)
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
	unlock, err := c.lockKeyContext(ctx, publicWheelDir+"/"+wheel.digest)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := os.Rename(f.Name(), cached); err != nil {
		return nil, err
	}
	now := c.clock.Now()
	_ = os.Chtimes(cached, now, now)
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

func (c *Cache) removePublicWheel(key string) error {
	unlock, ok := c.tryLockKey(key)
	if !ok {
		return errors.New("public wheel is in use")
	}
	defer unlock()
	c.mu.Lock()
	held := c.inUse[key] > 0
	c.mu.Unlock()
	if held {
		return errors.New("public wheel is in use")
	}
	return os.Remove(filepath.Join(c.root, key))
}
