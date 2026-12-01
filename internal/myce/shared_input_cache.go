package myce

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"reflect"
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
	legacyRecoveryRoot     func() string
	Client                 Client
	mu                     sync.Mutex
	verified               map[string]string
	staging                map[*sharedInputStaging]struct{}
	beforeStage            func(context.Context)
	resolveNAS             func(root, relative string) (string, error)
	beforePublish          func()
	beforeVerify           func() // Test hook: a full re-hash of a cached entry starts.
	beforeAdmissionMeasure func() // Test hook: reservations counted, before disk measurement.
	afterArchiveReset      func() // Test hook: interrupted extraction removed.
	afterStageCancel       func() // Test hook: withdrawal cancellation has reached its writer.
	hits                   uint64
	misses                 uint64
	nasBytes               uint64
	capacity               *SharedInputCapacity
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

// Compare inode/ctime as well as size/mtime: restoring a tampered file's mtime
// cannot evade detection. Access time is excluded because jobs read these files.
func sharedSignature(root string) (string, error) {
	type entry struct {
		Name   string
		Size   int64
		Mode   os.FileMode
		MTime  int64
		Inode  uint64
		Change any
	}
	entries := []entry{}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, e error) error {
		if e != nil {
			return e
		}
		info, e := d.Info()
		if e != nil {
			return e
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return errors.New("shared cache contains a link")
		}
		stat, ok := info.Sys().(*syscall.Stat_t)
		if !ok {
			return errors.New("shared cache metadata unavailable")
		}
		v := reflect.ValueOf(stat).Elem()
		ct := v.FieldByName("Ctim")
		if !ct.IsValid() {
			ct = v.FieldByName("Ctimespec")
		}
		if !ct.IsValid() {
			return errors.New("shared cache change time unavailable")
		}
		name, e := filepath.Rel(root, p)
		if e != nil {
			return e
		}
		entries = append(entries, entry{name, info.Size(), info.Mode(), info.ModTime().UnixNano(), stat.Ino, ct.Interface()})
		return nil
	})
	return identityHash(entries), err
}
func digestBytes(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
