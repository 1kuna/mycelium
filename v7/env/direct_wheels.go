package env

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"fmt"
	stdhash "hash"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/v7/confine"
	"mycelium/v7/contract"
	"mycelium/v7/files"
)

const (
	publicWheelDir    = "downloads/public-wheels"
	wheelDownloadFile = ".myce-wheel-download"
	partialWheel      = ".partial" // suffix of an archive still short of its digest
)

// A connection that delivers nothing for this long is dropped, as uv does
// by default. The next request continues from the bytes already saved.
const wheelReadTimeout = 30 * time.Second

var errWheelStalled = errors.New("wheel download made no progress")

// wheelTransferError marks a registry or connection failure that a repeated
// request can clear. Anything unmarked, such as a cache directory the worker
// cannot write, would fail the same way again, so uv downloads directly.
type wheelTransferError struct{ error }

func (e *wheelTransferError) Unwrap() error { return e.error }

type servedWheel struct {
	wheel directWheel
	done  chan struct{}
	file  *os.File
	size  int64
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
	room     wheelRoom
	admit    func(archive *os.File, size int64) error
}

// wheelRoom reserves disk for a download of size bytes, or of unknown size
// when that isn't positive. The reservation it returns may be nil.
type wheelRoom func(ctx context.Context, size int64) (contract.DiskReservation, error)

// wheelRoom reserves each download's own size, or unsized bytes when the
// server omits the length.
func (c *Cache) wheelRoom(unsized uint64) wheelRoom {
	if unsized == 0 || c.sweep == nil {
		return nil
	}
	return func(ctx context.Context, size int64) (contract.DiskReservation, error) {
		if size > 0 {
			return c.sweep.Need(ctx, c.root, uint64(size))
		}
		return c.sweep.Need(ctx, c.root, unsized)
	}
}

type archivePlan interface {
	rewrite(func(directWheel) string) ([]byte, error)
}

// serveWheels starts a broker for plan. A caller whose disk reservation
// covers the downloads passes no room.
// The installer gets an archive only once admit accepts it, if there is one.
func (c *Cache) serveWheels(ctx context.Context, scratch, key, project string, room wheelRoom, plan archivePlan, admit func(*os.File, int64) error, reportRefusal bool) ([]byte, *wheelServer, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, nil, err
	}
	w := &wheelServer{listener: listener, wheels: make(map[string]*servedWheel), cache: c, project: project, room: room, admit: admit}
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
	w.server.Handler = http.HandlerFunc(func(out http.ResponseWriter, req *http.Request) {
		w.mu.Lock()
		entry := w.wheels[req.URL.Path]
		if w.closed || entry == nil || req.Method != http.MethodGet && req.Method != http.MethodHead {
			w.mu.Unlock()
			http.NotFound(out, req)
			return
		}
		if entry.retryable() {
			// Earlier waiters still read the old entry's result.
			entry = &servedWheel{wheel: entry.wheel}
			w.wheels[req.URL.Path] = entry
		}
		if entry.done == nil {
			entry.done = make(chan struct{})
			w.fetches.Add(1)
			go w.fetch(ctx, key, scratch, entry, reportRefusal)
		}
		done := entry.done
		w.mu.Unlock()
		select {
		case <-done:
		case <-req.Context().Done():
			return
		}
		if entry.err != nil && ctx.Err() != nil {
			// The build is stopping. An error here could make the installer
			// record a failure before it is killed. close ends this wait.
			<-req.Context().Done()
			return
		}
		if entry.err != nil {
			// Only the failed archive goes directly to Pixi. Keep the same
			// installer and redirect to the lock's original public URL.
			if pixi, ok := plan.(pixiPlan); ok && pixiBypass(ctx, entry.err) {
				pixi.fallback()
				http.Redirect(out, req, entry.wheel.source, http.StatusTemporaryRedirect)
				return
			}
			// uv and runInstaller repeat a gateway error.
			status := http.StatusUnprocessableEntity
			if transientWheelFailure(entry.err) {
				status = http.StatusBadGateway
			}
			http.Error(out, "wheel verification or download failed", status)
			return
		}
		http.ServeContent(out, req, entry.wheel.filename, time.Time{}, io.NewSectionReader(entry.file, 0, entry.size))
	})
	go w.server.Serve(listener)
	return lock, w, nil
}

func transientWheelFailure(err error) bool {
	var transfer *wheelTransferError
	return errors.As(err, &transfer)
}

func (e *servedWheel) retryable() bool {
	if e.done == nil {
		return false
	}
	select {
	case <-e.done:
		return !e.wheel.pixi && transientWheelFailure(e.err)
	default:
		return false
	}
}

// settle records the archive and its size before any request is answered, so
// a file the worker cannot inspect counts as a failed fetch.
func (e *servedWheel) settle(f *os.File, err error) {
	if err == nil {
		var info os.FileInfo
		if info, err = f.Stat(); err == nil {
			e.file, e.size = f, info.Size()
			return
		}
		_ = f.Close()
	}
	e.err = err
}

// fetch belongs to the installer, so a client's retried range request
// can reuse it. The installer cancels all outstanding fetches when it exits.
func (w *wheelServer) fetch(ctx context.Context, key, scratch string, entry *servedWheel, reportRefusal bool) {
	defer w.fetches.Done()
	defer close(entry.done)
	defer func() {
		if reportRefusal && ctx.Err() == nil && entry.err != nil && !transientWheelFailure(entry.err) {
			// uv reports only the HTTP status. Keep the broker's diagnosis
			// in the worker log, once for this fetch even if uv retries it.
			log.Printf("worker: environment %q: wheel %q refused: %.1024q", short(key), entry.wheel.filename, entry.err.Error())
		}
	}()
	if entry.wheel.size > 0 {
		entry.settle(w.openProjectWheel(ctx, scratch, entry.wheel))
		return
	}
	if entry.wheel.local != "" {
		entry.settle(verifyCachedWheel(ctx, entry.wheel.local, entry.wheel))
		w.admitWheel(entry)
		return
	}
	c := w.wheelCache()
	if key != "" {
		if entry.err = c.recordWheelUse(key, entry.wheel.digest); entry.err != nil {
			return
		}
	}
	held := publicWheelDir + "/" + entry.wheel.digest
	c.mu.Lock()
	c.inUse[held]++
	c.mu.Unlock()
	entry.settle(c.openDirectWheel(ctx, entry.wheel, scratch, key != "", w.room))
	w.admitWheel(entry)
	entry.held = entry.err == nil
	if !entry.held {
		c.Release(held)
	}
}

func (w *wheelServer) admitWheel(entry *servedWheel) {
	if entry.err == nil && w.admit != nil {
		if err := w.admit(entry.file, entry.size); err != nil {
			_ = entry.file.Close()
			entry.file, entry.err = nil, err
		}
	}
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

func (c *Cache) openDirectWheel(ctx context.Context, wheel directWheel, scratch string, retain bool, room wheelRoom) (*os.File, error) {
	if wheel.pixi && retain {
		// Serialize lookup and transfer. A stopped writer leaves its
		// partial archive for the next private attempt to resume.
		unlock, err := c.lockKeyContext(ctx, "pixi-fetch/"+wheel.digest)
		if err != nil {
			return nil, err
		}
		defer unlock()
	}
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
	return c.downloadDirectWheel(ctx, wheel, cached, scratch, retain, room)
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

func (c *Cache) downloadDirectWheel(ctx context.Context, wheel directWheel, cached, scratch string, retain bool, room wheelRoom) (*os.File, error) {
	if publicArtifactURL(wheel.source, false) == nil && !wheel.publicPixiArchive() {
		return nil, contract.ErrPublicEnvironment
	}
	f, settle, err := c.wheelSpool(wheel, cached, scratch, retain)
	if err != nil {
		return nil, err
	}
	defer settle()
	h := sha256.New()
	saved, err := io.Copy(h, contextReader{ctx, f})
	if err != nil {
		return nil, err
	}
	for hex.EncodeToString(h.Sum(nil)) != wheel.digest {
		resumed, err := c.fetchWheel(ctx, wheel, f, h, saved, room)
		if err != nil {
			return nil, err
		}
		if hex.EncodeToString(h.Sum(nil)) == wheel.digest {
			break
		}
		// Never keep bytes that cannot become this wheel.
		if err := restartWheel(f, h); err != nil {
			return nil, err
		}
		if !resumed {
			return nil, fmt.Errorf("%w: SHA-256 mismatch for wheel %s", contract.ErrPublicEnvironment, wheel.filename)
		}
		saved = 0 // the saved prefix may be at fault, so judge a whole download
	}
	if err := errors.Join(f.Chmod(0400), f.Close()); err != nil {
		return nil, err
	}
	publish := ctx
	if retain {
		// The full digest is verified. Finish publishing these bytes even
		// if the installer stopped as the last bytes arrived.
		publish = context.WithoutCancel(ctx)
	}
	unlock, err := c.lockKeyContext(publish, publicWheelDir+"/"+wheel.digest)
	if err != nil {
		return nil, err
	}
	defer unlock()
	if err := publish.Err(); err != nil {
		return nil, err
	}
	if err := os.Rename(f.Name(), cached); err != nil {
		return nil, err
	}
	now := c.clock.Now()
	_ = os.Chtimes(cached, now, now)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return confine.Open(filepath.Dir(cached), filepath.Base(cached))
}

// wheelSpool opens the file a download appends to. A retained download uses
// one file per digest, which an interruption or a dead worker leaves for
// the next install. Its key lock admits one writer. A concurrent download
// of the same wheel uses scratch and starts from zero.
func (c *Cache) wheelSpool(wheel directWheel, cached, scratch string, retain bool) (*os.File, func(), error) {
	key := publicWheelDir + "/" + wheel.digest + partialWheel
	if retain {
		if unlock, ok := c.tryLockKey(key); ok {
			f, err := os.OpenFile(cached+partialWheel, os.O_RDWR|os.O_CREATE, 0600)
			if errors.Is(err, fs.ErrPermission) {
				// A complete archive became read-only just before its rename.
				if err = os.Chmod(cached+partialWheel, 0600); err == nil {
					f, err = os.OpenFile(cached+partialWheel, os.O_RDWR, 0600)
				}
			}
			if err != nil {
				unlock()
				return nil, nil, err
			}
			c.mu.Lock()
			c.inUse[key]++
			c.mu.Unlock()
			return f, func() {
				_ = f.Close()
				if info, err := os.Stat(f.Name()); err == nil && info.Size() == 0 {
					_ = os.Remove(f.Name())
				}
				c.Release(key)
				unlock()
			}, nil
		}
	}
	f, err := os.CreateTemp(scratch, wheelDownloadFile+"-")
	if err != nil {
		return nil, nil, err
	}
	return f, func() {
		_ = f.Close()
		_ = os.Remove(f.Name())
	}, nil
}

func restartWheel(f *os.File, h stdhash.Hash) error {
	h.Reset()
	if err := f.Truncate(0); err != nil {
		return err
	}
	_, err := f.Seek(0, io.SeekStart)
	return err
}

// fetchWheel appends the rest of the archive to f and h. It reports whether
// the result still includes the saved prefix. The caller checks the digest.
func (c *Cache) fetchWheel(ctx context.Context, wheel directWheel, f *os.File, h stdhash.Hash, saved int64, room wheelRoom) (resumed bool, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stall := time.AfterFunc(wheelReadTimeout, func() { cancel(errWheelStalled) })
	defer stall.Stop()
	defer func() {
		if transientWheelFailure(err) && context.Cause(ctx) == errWheelStalled {
			err = &wheelTransferError{fmt.Errorf("download public wheel %s: %w", wheel.filename, errWheelStalled)}
		}
	}()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, wheel.source, nil)
	if err != nil {
		return false, err
	}
	req.Header.Set("Accept-Encoding", "identity") // offsets count archive bytes
	if saved > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", saved))
	}
	client := http.Client{Transport: wheelRequests{}, CheckRedirect: func(req *http.Request, via []*http.Request) error {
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
		failure := fmt.Errorf("download public wheel %s: %w", wheel.filename, downloadError(err))
		if transientWheelFailure(err) { // downloadError can replace the marked error
			failure = &wheelTransferError{failure}
		}
		return false, failure
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK:
		if saved > 0 { // the server does not serve ranges
			if err := restartWheel(f, h); err != nil {
				return false, err
			}
		}
	case saved > 0 && resp.StatusCode == http.StatusPartialContent &&
		strings.HasPrefix(resp.Header.Get("Content-Range"), fmt.Sprintf("bytes %d-", saved)):
		resumed = true
	case saved > 0 && (resp.StatusCode == http.StatusPartialContent || resp.StatusCode == http.StatusRequestedRangeNotSatisfiable):
		return true, nil // the prefix does not fit this archive
	default:
		err := fmt.Errorf("download public wheel %s: HTTP %d", wheel.filename, resp.StatusCode)
		switch code := resp.StatusCode; {
		case code == http.StatusNotFound || code == http.StatusGone:
			err = fmt.Errorf("%w: %w", contract.ErrPublicEnvironment, err)
		case code == http.StatusRequestTimeout || code == http.StatusTooEarly || code == http.StatusTooManyRequests || code >= 500:
			err = &wheelTransferError{err}
		default:
			err = fmt.Errorf("%w: %w", contract.ErrPublicEnvironmentBuild, err)
		}
		return false, err
	}
	if room != nil {
		if !stall.Stop() { // making room is not the server's delay
			return resumed, &wheelTransferError{errWheelStalled}
		}
		hold, err := room(files.WithWriteContent(ctx, publicWheelDir+"/"+wheel.digest), resp.ContentLength)
		if err != nil {
			return resumed, err
		}
		if hold != nil {
			defer hold.Release()
		}
		stall.Reset(wheelReadTimeout)
	}
	n, err := io.Copy(io.MultiWriter(f, h), progressReader{contextReader{ctx, resp.Body}, stall})
	if err != nil {
		return resumed, err
	}
	// An unspecified body length on a custom transport is zero.
	if resp.ContentLength > 0 && n != resp.ContentLength {
		return resumed, &wheelTransferError{fmt.Errorf("size mismatch for wheel %s", wheel.filename)}
	}
	return resumed, nil
}

// wheelRequests marks failed exchanges with the registry. Redirect refusals
// come from the client above it and stay final, as does a server certificate
// this worker does not trust.
type wheelRequests struct{}

func (wheelRequests) RoundTrip(req *http.Request) (*http.Response, error) {
	resp, err := http.DefaultTransport.RoundTrip(req)
	var untrusted *tls.CertificateVerificationError
	if err != nil && !errors.As(err, &untrusted) {
		err = &wheelTransferError{err}
	}
	return resp, err
}

// progressReader reads a response body. Its errors are the connection's, while
// io.Copy returns a failed local write unmarked.
type progressReader struct {
	io.Reader
	stall *time.Timer
}

func (r progressReader) Read(b []byte) (int, error) {
	n, err := r.Reader.Read(b)
	if n > 0 {
		r.stall.Reset(wheelReadTimeout)
	}
	if err != nil && err != io.EOF {
		err = &wheelTransferError{err}
	}
	return n, err
}

func (c *Cache) publicWheelEntries() []contract.CacheEntry {
	dir := filepath.Join(c.root, publicWheelDir)
	entries, _ := os.ReadDir(dir)
	var out []contract.CacheEntry
	for _, entry := range entries {
		if !wheelDigest.MatchString(strings.TrimSuffix(entry.Name(), partialWheel)) {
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
