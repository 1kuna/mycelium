package myce

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"syscall"
)

// Reuse the environment cache's OS locking and state-root initialization. Data
// entries have their own integrity records and no environment/catalog lifecycle.
type SharedInputCache struct {
	budget                 *workerDiskBudget
	cache                  EnvironmentCache
	automatic              bool
	readNAS                func(*os.File, []byte) (int, error)
	diskProbe              func(string) (DiskReading, error)
	modelSnapshots         bool
	Client                 Client
	mu                     sync.Mutex
	verified               map[string]string
	staging                map[*sharedInputStaging]struct{}
	beforeStage            func(context.Context)
	resolveNAS             func(root, relative string) (string, error)
	beforePublish          func()
	beforeVerify           func() // Test hook: a full re-hash of a cached entry starts.
	beforeAdmissionMeasure func() // Test hook: reservations counted, before disk measurement.
	afterStageCancel       func() // Test hook: withdrawal cancellation has reached its writer.
	hits                   uint64
	misses                 uint64
	nasBytes               uint64
	capacity               *SharedInputCapacity
}

// This legacy cache record still supplies the declaration and inputs for
// cached acquisition. It confers no eviction authority.
type sharedRecoverySource struct {
	Input   SharedInput       `json:"input"`
	Root    string            `json:"root,omitempty"`
	Sources map[string]string `json:"sources,omitempty"`
	Model   *ModelSnapshot    `json:"model,omitempty"`
	Hub     bool              `json:"hub,omitempty"`
}

type sharedEntry struct {
	Files    FileManifest          `json:"files"`
	Recovery *sharedRecoverySource `json:"recovery,omitempty"`
}

func (c *SharedInputCache) nasPathContext(ctx context.Context, root, relative string) (string, error) {
	if err := sharedInputProgress(ctx); err != nil {
		return "", err
	}
	traceSharedInput(ctx, "resolve", "source")
	path, err := c.nasPath(root, relative)
	if err != nil {
		observeStorageContext(ctx, err)
		// Keep the source boundary, never the expanded worker mount path.
		return "", PathReadError("shared_inputs", "worker", "input", "worker-checkpoint-root", "", err)
	}
	return path, sharedInputProgress(ctx)
}

func (c *SharedInputCache) nasPath(root, relative string) (string, error) {
	if c.resolveNAS != nil {
		return c.resolveNAS(root, relative)
	}
	return confinedPath(root, relative)
}

// readyKeys is an advisory snapshot of entries verified by this worker. It
// performs no filesystem or NAS I/O on the heartbeat or queue path.
func (c *SharedInputCache) readyKeys() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := make([]string, 0, len(c.verified))
	for key := range c.verified {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func (c *SharedInputCache) evidence() SharedInputEvidence {
	c.mu.Lock()
	defer c.mu.Unlock()
	return SharedInputEvidence{Hits: c.hits, Misses: c.misses, NASDeclaredBytes: c.nasBytes}
}

func (c *SharedInputCache) Acquire(ctx context.Context, s SharedInput, nasRoot string) (string, func(), error) {
	defer c.refreshCapacityIfTracked()
	if err := ctx.Err(); err != nil {
		return "", nil, err
	}
	if err := s.validate(); err != nil {
		return "", nil, err
	}
	if err := c.cache.init(); err != nil {
		return "", nil, err
	}
	key := s.key()
	use, err := c.cache.lock(ctx, key+".use", syscall.LOCK_SH)
	if err != nil {
		return "", nil, err
	}
	var once sync.Once
	var unpin func()
	release := func() {
		once.Do(func() {
			if unpin != nil {
				unpin()
			}
			at := c.cache.Clock.Now()
			_ = os.Chtimes(filepath.Join(c.cache.Root, key, "ready.json"), at, at)
			unlockEnvironment(use)
			c.refreshCapacityIfTracked()
		})
	}
	path, err := c.ensure(ctx, s, nasRoot)
	if err == nil && sharedInputOwner(ctx) != nil {
		unpin, err = sharedInputOwner(ctx).pinSharedInput(c.cache.Root, key)
	}
	if err == nil {
		err = ctx.Err()
	}
	if err != nil {
		release()
		return "", nil, err
	}
	return path, release, nil
}
func (c *SharedInputCache) ensure(ctx context.Context, input SharedInput, nasRoot string) (string, error) {
	return stageJobFileBundle(ctx, c, input, nasRoot)
}

func digestBytes(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
