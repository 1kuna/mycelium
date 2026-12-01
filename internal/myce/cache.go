package myce

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"mycelium/internal/filestore"
	"mycelium/internal/jobfiles"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
)

// ModelCache reserves complete copy sizes under one admission lock.
type ModelCache struct {
	budget        *workerDiskBudget
	knownModels   sync.Map
	storedModels  sync.Map
	FileClient    *Client
	mu            sync.Mutex
	Root, NASRoot string
	Limit         int64
	Clock         Clock
	Free          func(string) (int64, error)
	Protected     func(string) bool
	references    func(context.Context, string) (bool, error)
	Parallel      int
	active        map[string]chan struct{}
	evicting      map[string]chan struct{}
	reservations  sync.Map
	verified      sync.Map
	progress      sync.Map
	speed         float64
	speedMu       sync.Mutex
	beforeChunk   func(context.Context) // deterministic interruption hook for tests

}

func diskFree(path string) (int64, error) {
	var st syscall.Statfs_t
	e := syscall.Statfs(path, &st)
	return int64(st.Bavail) * int64(st.Bsize), e
}
func (c *ModelCache) init() error {
	if c.Clock == nil {
		c.Clock = RealClock{}
	}
	if c.Free == nil {
		c.Free = diskFree
	}
	if c.Limit <= 0 {
		return errors.New("model cache size limit must be positive")
	}
	if err := PrepareStateRoots(c.Root); err != nil {
		return err
	}
	// Partial files carry the immutable model hash in their names and survive restart.
	if c.active == nil {
		c.active = map[string]chan struct{}{}
	}
	return nil
}

// Move evictions to NAS Trash when a NAS root is configured. This preserves
// recoverability while releasing local blocks on a separate filesystem.
func (c *ModelCache) discard(path string) error {
	return c.discardContext(context.Background(), path)
}
func (c *ModelCache) discardContext(ctx context.Context, path string) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	if c.budget != nil {
		key := strings.TrimSuffix(filepath.Base(path), ".partial")
		known, ok := c.knownModels.Load(key)
		if !ok {
			return errors.New("model source unknown; preserving cache copy")
		}
		model := known.(Model)
		if !model.FileStore {
			source, err := c.source(model)
			if err != nil {
				return err
			}
			if !independentCacheSource(source, path) {
				return errors.New("source is the cache copy")
			}
			if err = verifyModelContext(ctx, source, model); err != nil {
				return err
			}
			return RemoveOwnedTree(path)
		}
	}
	if model, ok := c.storedModels.Load(strings.TrimSuffix(filepath.Base(path), ".partial")); ok && c.FileClient != nil {
		m := model.(Model)
		if len(m.Files) == 0 {
			if e := c.FileClient.HasFile(ctx, FileRef{m.SHA256, m.SizeBytes}); e != nil {
				return e
			}
		} else {
			for _, f := range m.Files {
				if e := c.FileClient.HasFile(ctx, FileRef{f.SHA256, f.SizeBytes}); e != nil {
					return e
				}
			}
		}
		return RemoveOwnedTree(path) // Disposable, hash-verified authoritative bytes remain in the store.
	}
	home, e := os.UserHomeDir()
	if e != nil {
		return e
	}
	trash := filepath.Join(home, ".Trash", "myce-model-cache")
	if c.NASRoot != "" {
		trash = filepath.Join(c.NASRoot, ".Trash", "myce-model-cache")
	}
	if e = os.MkdirAll(trash, 0700); e != nil {
		return e
	}
	dest := filepath.Join(trash, ID()+"-"+filepath.Base(path))
	if e = renameStoragePath(ctx, path, dest); e == nil {
		return nil
	} else if !errors.Is(e, syscall.EXDEV) {
		return e
	}
	// Save and verify the recovery copy before confined local removal.
	if st, err := os.Lstat(path); err != nil {
		return err
	} else if st.IsDir() {
		if err = c.recoverModelDirectory(ctx, path, dest); err != nil {
			return err
		}
		return RemoveOwnedTree(path)
	}
	in, e := os.Open(path)
	if e != nil {
		return e
	}
	defer in.Close()
	out, e := os.OpenFile(dest, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if e != nil {
		return e
	}
	hash := sha256.New()
	n, e := io.Copy(io.MultiWriter(out, hash), contextReader{ctx, in})
	if e == nil {
		e = out.Sync()
	}
	e = errors.Join(e, out.Close())
	if e != nil {
		return e
	}
	if e = verifyModelContext(ctx, dest, Model{Name: "evicted cache copy", SizeBytes: n, SHA256: hex.EncodeToString(hash.Sum(nil))}); e != nil {
		return e
	}
	return os.Remove(path)
}
func cacheKey(m Model) string {
	h := sha256.Sum256([]byte(m.Name))
	return fmt.Sprintf("%x-%s.model", h[:8], m.SHA256)
}
func (c *ModelCache) source(m Model) (string, error) {
	if m.FileStore {
		if c.FileClient == nil {
			return "", errors.New("model file store unavailable")
		}
		return "", nil
	}
	if filepath.IsAbs(m.Path) {
		return m.Path, nil
	}
	if c.NASRoot == "" {
		return "", errors.New("relative model path requires --model-root")
	}
	p := filepath.Clean(m.Path)
	if p == ".." || strings.HasPrefix(p, ".."+string(os.PathSeparator)) {
		return "", errors.New("model path escapes NAS root")
	}
	return filepath.Join(c.NASRoot, p), nil
}
func verifyModel(path string, m Model) error {
	return verifyModelContext(context.Background(), path, m)
}

type contextReader struct {
	ctx    context.Context
	reader io.Reader
}

// Optional byte progress lets staging use its injected clock without imposing
// an aggregate deadline on a transfer that is still making progress.
type ioProgressKey struct{}

func (r contextReader) Read(p []byte) (int, error) {
	if e := r.ctx.Err(); e != nil {
		return 0, e
	}
	n, err := r.reader.Read(p)
	// Observe the actual read error before cancellation can replace the
	// caller's result. Detached staging tails retain this same observer.
	observeStorageContext(r.ctx, err)
	if n > 0 {
		if progress, ok := r.ctx.Value(ioProgressKey{}).(func()); ok {
			progress()
		}
	}
	if e := r.ctx.Err(); e != nil {
		return n, e
	}
	return n, err
}
func verifyModelContext(ctx context.Context, path string, m Model) error {
	if len(m.Files) > 0 {
		return verifyModelFiles(ctx, path, m)
	}
	f, e := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if e != nil {
		return e
	}
	defer f.Close()
	st, e := f.Stat()
	if e != nil {
		return e
	}
	if !st.Mode().IsRegular() {
		return errors.New("file must be regular")
	}
	h := sha256.New()
	n, e := io.Copy(h, contextReader{ctx, f})
	if e != nil {
		return e
	}
	if n != m.SizeBytes || hex.EncodeToString(h.Sum(nil)) != strings.ToLower(m.SHA256) {
		return fmt.Errorf("model %s size or SHA-256 mismatch", m.Name)
	}
	return nil
}

func (c *ModelCache) Prepare(ctx context.Context, m Model) (string, error) {
	if len(m.Files) > 0 {
		if e := validateModelFiles(m); e != nil {
			return "", e
		}
		if e := noModelSymlinks(c.Root, false); e != nil {
			return "", e
		}
	}
	key := cacheKey(m)
	c.knownModels.Store(key, m)
	if m.FileStore {
		c.storedModels.Store(key, m)
	}
	// Admission, reservations, and eviction share one short lock. File I/O does
	// not hold it, so independent copies can run with an explicit parallel limit.
	for {
		c.mu.Lock()
		if c.active == nil {
			c.active = map[string]chan struct{}{}
		}
		parallel := max(1, c.Parallel)
		wait := c.active[key]
		if wait == nil {
			wait = c.evicting[key]
		}
		if wait == nil && len(c.active) >= parallel {
			for _, ch := range c.active {
				wait = ch
				break
			}
		}
		if wait == nil {
			break
		}
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-wait:
		}
	}
	if e := ctx.Err(); e != nil {
		c.mu.Unlock()
		return "", e
	}
	done := make(chan struct{})
	c.active[key] = done
	if !m.DirectNAS {
		c.reservations.Store(key, m.SizeBytes)
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		delete(c.active, key)
		c.reservations.Delete(key)
		close(done)
		c.mu.Unlock()
	}()
	source, err := c.source(m)
	if err != nil {
		return "", err
	}
	if m.DirectNAS {
		return source, verifyModelContext(ctx, source, m)
	}
	if m.SizeBytes <= 0 || m.SizeBytes > c.Limit {
		return "", fmt.Errorf("model %s exceeds cache size limit or has no verified size", m.Name)
	}
	dest := filepath.Join(c.Root, key)
	cached := verifyModelContext(ctx, dest, m) == nil
	if err := ctx.Err(); err != nil {
		return "", err
	}
	need := uint64(m.SizeBytes)
	if cached {
		need = 0
	}
	release, err := c.budget.reserve(ctx, c.Root, need, 0)
	if err != nil {
		return "", err
	}
	defer release()
	if cached {
		c.verified.Store(key, true)
		now := c.Clock.Now()
		return dest, os.Chtimes(dest, now, now)
	}
	if _, err := os.Lstat(dest); err == nil {
		c.verified.Delete(key)
		if c.Protected != nil && c.Protected(key) {
			return "", errors.New("corrupt protected cache copy")
		}
		if err := c.discardContext(ctx, dest); err != nil {
			return "", err
		}
	} else if !os.IsNotExist(err) {
		return "", err
	}
	temp := dest + ".partial"
	offset, err := cacheEntrySize(temp)
	if os.IsNotExist(err) {
		offset = 0
	} else if err != nil {
		return "", err
	}
	if offset > m.SizeBytes {
		if err := c.discardContext(ctx, temp); err != nil {
			return "", err
		}
		offset = 0
	}
	if err := c.admitCopy(ctx, key, m.SizeBytes-offset); err != nil {
		return "", err
	}
	r := CopyReport{Model: m.Name, State: "copying", Bytes: offset, Total: m.SizeBytes}
	c.progress.Store(key, r)
	if err := checkLaunchGate(ctx); err != nil {
		r.State, r.Error = "paused", err.Error()
		c.progress.Store(key, r)
		return "", err
	}
	started := c.Clock.Now()
	copied := int64(0)
	defer func() {
		elapsed := c.Clock.Now().Sub(started).Seconds()
		c.speedMu.Lock()
		if copied > 0 && elapsed > 0 {
			c.speed = float64(copied) / elapsed
			r.BytesPerSecond = c.speed
			c.progress.Store(key, r)
		}
		c.speedMu.Unlock()
	}()
	var copyErr error
	switch {
	case m.FileStore:
		copyErr = c.copyStoredModel(ctx, temp, m, &r, &copied)
	case len(m.Files) > 0:
		copyErr = c.copyModelFiles(ctx, source, temp, m, &r, &copied)
	default:
		ref := jobfiles.Ref{SHA256: strings.ToLower(m.SHA256), SizeBytes: m.SizeBytes}
		copyErr = c.copyModelRef(ctx, source, temp, ref, &r, &copied, key)
	}
	if copyErr != nil {
		r.State, r.Error = "paused", copyErr.Error()
		if !m.FileStore && (errors.Is(copyErr, filestore.ErrIntegrity) || errors.Is(copyErr, errInvalidBundleCopy)) {
			r.State = "failed"
			discardErr := c.discard(temp)
			if discardErr == nil {
				r.Bytes = 0
			}
			copyErr = errors.Join(copyErr, discardErr)
		}
		c.progress.Store(key, r)
		return "", copyErr
	}
	if err := renameStoragePath(ctx, temp, dest); err != nil {
		return "", err
	}
	if err := syncWorkerDir(c.Root); err != nil {
		return "", err
	}
	c.verified.Store(key, true)
	r.State, r.Error, r.Bytes = "ready", "", m.SizeBytes
	c.progress.Store(key, r)
	now := c.Clock.Now()
	return dest, os.Chtimes(dest, now, now)
}

// Snapshot the other reservations before reading any files. A copy that starts
// after this snapshot sees our full reservation before it can claim space.
func (c *ModelCache) admitCopy(ctx context.Context, key string, need int64) error {
	c.mu.Lock()
	reserved := int64(0)
	active := make(map[string]bool, len(c.active))
	c.reservations.Range(func(k, size any) bool {
		if other := k.(string); other != key {
			active[other] = true
			reserved += size.(int64)
		}
		return true
	})
	c.mu.Unlock()
	entries, err := os.ReadDir(c.Root)
	if err != nil {
		return err
	}
	type entry struct {
		path, key string
		info      os.FileInfo
		size      int64
	}
	var used int64
	var victims []entry
	for _, ent := range entries {
		if !strings.HasSuffix(ent.Name(), ".model") && !strings.HasSuffix(ent.Name(), ".partial") {
			continue
		}
		other := strings.TrimSuffix(ent.Name(), ".partial")
		if active[other] {
			continue
		}
		info, err := ent.Info()
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		p := filepath.Join(c.Root, ent.Name())
		size, err := cacheEntrySize(p)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		used += size
		if other != key {
			victims = append(victims, entry{p, other, info, size})
		}
	}
	free, err := c.Free(c.Root)
	if err != nil {
		return err
	}
	fits := func() bool { return used+reserved+need <= c.Limit && free-reserved >= need }
	sort.Slice(victims, func(i, j int) bool {
		a, b := victims[i], victims[j]
		if a.info.ModTime().Equal(b.info.ModTime()) {
			return a.path < b.path
		}
		return a.info.ModTime().Before(b.info.ModTime())
	})
	for _, victim := range victims {
		if fits() {
			break
		}
		removed, err := c.evictForCopy(ctx, victim.path, victim.key, victim.info)
		if err != nil {
			return err
		}
		if !removed {
			continue
		}
		used -= victim.size
		free, err = c.Free(c.Root)
		if err != nil {
			return err
		}
	}
	if !fits() {
		return errors.New("insufficient local model cache space (protected or more-used copies)")
	}
	return nil
}

func (c *ModelCache) claimEviction(key string) func() {
	if c.Protected != nil && c.Protected(key) {
		return nil
	}
	c.mu.Lock()
	if c.active[key] != nil || c.evicting[key] != nil {
		c.mu.Unlock()
		return nil
	}
	if c.evicting == nil {
		c.evicting = make(map[string]chan struct{})
	}
	done := make(chan struct{})
	c.evicting[key] = done
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		delete(c.evicting, key)
		close(done)
		c.mu.Unlock()
	}
}

func (c *ModelCache) evictForCopy(ctx context.Context, path, key string, info os.FileInfo) (bool, error) {
	release := c.claimEviction(key)
	if release == nil {
		return false, nil
	}
	defer release()
	current, err := os.Lstat(path)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil || !os.SameFile(info, current) || !info.ModTime().Equal(current.ModTime()) {
		return false, err
	}
	if err := c.discardContext(ctx, path); err != nil {
		return false, err
	}
	c.verified.Delete(key)
	c.progress.Delete(key)
	return true, nil
}

// Inventory only trusts copies verified in this worker session. Startup validation
// happens before joining; it cannot block heartbeats behind a large NAS copy.
func (c *ModelCache) ValidateInventory(models []Model) {
	for _, m := range models {
		if m.FileStore {
			c.storedModels.Store(cacheKey(m), m)
		}
		c.verified.Delete(cacheKey(m))
		if size, e := cacheEntrySize(filepath.Join(c.Root, cacheKey(m)+".partial")); e == nil {
			c.progress.Store(cacheKey(m), CopyReport{Model: m.Name, State: "paused", Bytes: size, Total: m.SizeBytes})
		}
		if verifyModel(filepath.Join(c.Root, cacheKey(m)), m) == nil {
			c.verified.Store(cacheKey(m), true)
			c.progress.Store(cacheKey(m), CopyReport{Model: m.Name, State: "ready", Bytes: m.SizeBytes, Total: m.SizeBytes})
		}
	}
}
func (c *ModelCache) Report(models []Model) ([]string, int64, error) {
	entries, e := os.ReadDir(c.Root)
	if e != nil {
		return nil, 0, e
	}
	var used int64
	bytesByKey := map[string]int64{}
	var names []string
	for _, ent := range entries {
		if !strings.HasSuffix(ent.Name(), ".model") && !strings.HasSuffix(ent.Name(), ".partial") {
			continue
		}
		size, err := cacheEntrySize(filepath.Join(c.Root, ent.Name()))
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return nil, 0, err
		}
		used += size
		bytesByKey[strings.TrimSuffix(ent.Name(), ".partial")] += size
		if _, ok := c.verified.Load(ent.Name()); !ok {
			continue
		}
		for _, m := range models {
			if ent.Name() == cacheKey(m) && size == m.SizeBytes {
				names = append(names, m.Name)
			}
		}
	}
	free, e := c.Free(c.Root)
	// Do not take the admission lock: eviction may be waiting on the NAS.
	// Reserve the unwritten suffix as well as bytes already on disk.
	var pending int64
	c.reservations.Range(func(key, size any) bool {
		pending += max(0, size.(int64)-bytesByKey[key.(string)])
		return true
	})
	sort.Strings(names)
	return names, max(0, min(free-pending, c.Limit-used-pending)), e
}
func (c *ModelCache) CopyReports() ([]CopyReport, float64) {
	out := []CopyReport{}
	c.progress.Range(func(_, v any) bool { out = append(out, v.(CopyReport)); return true })
	sort.Slice(out, func(i, j int) bool { return out[i].Model < out[j].Model })
	c.speedMu.Lock()
	speed := c.speed
	c.speedMu.Unlock()
	return out, speed
}
