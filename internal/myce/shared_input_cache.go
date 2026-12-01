package myce

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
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
func (c *SharedInputCache) admit(ctx context.Context, key string, need int64) error {
	type victim struct {
		name string
		used int64
	}
	entries, err := os.ReadDir(c.cache.Root)
	if err != nil {
		return err
	}
	victims := []victim{}
	var reserved int64
	for _, d := range entries {
		if strings.HasSuffix(d.Name(), ".reservation") {
			k := strings.TrimSuffix(d.Name(), ".reservation")
			if (FileRef{SHA256: k}).validate() != nil || k == key {
				continue
			}
			lock, e := c.cache.tryLock(k + ".build")
			if e != nil {
				return e
			}
			if lock != nil {
				e = os.Remove(filepath.Join(c.cache.Root, d.Name()))
				unlockEnvironment(lock)
				if e != nil && !os.IsNotExist(e) {
					return e
				}
				continue
			}
			data, e := os.ReadFile(filepath.Join(c.cache.Root, d.Name()))
			if e != nil {
				return e
			}
			n, e := strconv.ParseInt(string(data), 10, 64)
			if e != nil || n < 0 || n > int64(^uint64(0)>>1)-reserved {
				return errors.New("invalid shared input reservation")
			}
			// Staged files grow monotonically while admission is unlocked. Read
			// their logical size before measuring allocated usage/free space, so
			// writes during the scan only make the estimate more conservative.
			var written int64
			for _, part := range []string{"data", "archive"} {
				size, e := environmentSize(filepath.Join(c.cache.Root, k+".partial", part))
				if e != nil && !os.IsNotExist(e) {
					return e
				}
				written += size
			}
			reserved += max(0, n-written)
			continue
		}
		if strings.HasSuffix(d.Name(), ".partial") {
			k := strings.TrimSuffix(d.Name(), ".partial")
			if (FileRef{SHA256: k}).validate() != nil {
				continue
			}
			lock, e := c.cache.tryLock(k + ".build")
			if e != nil {
				return e
			}
			if lock != nil {
				partial := filepath.Join(c.cache.Root, d.Name())
				if info, resumeErr := os.Lstat(filepath.Join(partial, "resume")); resumeErr == nil && info.Mode().IsRegular() {
					victims = append(victims, victim{d.Name(), info.ModTime().UnixNano()})
				} else {
					e = RemoveOwnedTree(partial)
				}
				unlockEnvironment(lock)
				if e != nil {
					return e
				}
			}
			continue
		}
		if !d.IsDir() || (FileRef{SHA256: d.Name()}).validate() != nil || d.Name() == key {
			continue
		}
		info, e := os.Stat(filepath.Join(c.cache.Root, d.Name(), "ready.json"))
		if e != nil {
			return e
		}
		victims = append(victims, victim{d.Name(), info.ModTime().UnixNano()})
	}
	sort.Slice(victims, func(i, j int) bool { return victims[i].used < victims[j].used })
	var cacheAvailable, diskAvailable, limit int64
	enough := func() (bool, error) {
		if c.beforeAdmissionMeasure != nil {
			c.beforeAdmissionMeasure()
		}
		used, e := c.cache.DiskUsage()
		if e != nil {
			return false, e
		}
		explicit := c.cache.Limit
		if c.automatic {
			explicit = 0
		}
		var free int64
		limit, free, e = inputCacheBudget(c.cache.Root, used, explicit, c.diskProbe, c.budget.foreignHeadroom(c.cache.Root))
		if e != nil {
			return false, e
		}
		if reserved > int64(^uint64(0)>>1)-need {
			return false, nil
		}
		projected := need + reserved
		cacheAvailable = max(0, limit-used-reserved)
		diskAvailable = free
		return projected <= limit-used && projected <= free, nil
	}
	for _, v := range victims {
		ok, e := enough()
		if e != nil {
			return e
		}
		if ok {
			return nil
		}
		if e = ctx.Err(); e != nil {
			return e
		}
		// A retained partial is protected by its writer's build lock, not a
		// published-entry use lock. Never unlink a detached writer's files.
		partial := strings.HasSuffix(v.name, ".partial")
		lockKey := v.name + ".use"
		if partial {
			lockKey = strings.TrimSuffix(v.name, ".partial") + ".build"
		}
		use, e := c.cache.tryLock(lockKey)
		if e != nil {
			return e
		}
		if use == nil {
			continue
		}
		pinned, e := sharedInputPinned(c.cache.Root, v.name)
		if e != nil || pinned {
			unlockEnvironment(use)
			if e != nil {
				return e
			}
			continue
		}
		path := filepath.Join(c.cache.Root, v.name)
		if c.budget != nil {
			key := v.name
			var recovery *sharedRecoverySource
			if partial {
				var saved sharedRecoverySource
				data, err := os.ReadFile(filepath.Join(path, "recovery.json"))
				if err != nil || json.Unmarshal(data, &saved) != nil || c.recoverable(ctx, &saved, path) != nil {
					unlockEnvironment(use)
					continue
				}
				data, err = os.ReadFile(filepath.Join(path, "resume"))
				if err != nil {
					unlockEnvironment(use)
					continue
				}
				key, recovery = string(data), &saved
			} else {
				// This gate protects cache capacity, outside the disk ledger.
				// Use the same completed-entry recovery proof as routine trim
				// so a missing legacy sidecar doesn't strand reclaimable space.
				var record sharedEntry
				data, err := os.ReadFile(filepath.Join(path, "ready.json"))
				if err != nil || json.Unmarshal(data, &record) != nil {
					unlockEnvironment(use)
					continue
				}
				recovery, err = c.verifySharedRecovery(ctx, path, key, record, budgetEviction)
				if err != nil {
					unlockEnvironment(use)
					continue
				}
			}
			referenced, err := c.queueReferenced(ctx, key, recovery)
			if err != nil || referenced {
				unlockEnvironment(use)
				continue
			}
		}
		if e = ctx.Err(); e == nil {
			e = RemoveOwnedTree(path)
		}
		unlockEnvironment(use)
		if e != nil {
			return e
		}
		c.mu.Lock()
		delete(c.verified, v.name)
		c.mu.Unlock()
	}
	ok, err := enough()
	if err != nil {
		return err
	}
	if !ok {
		if need > cacheAvailable {
			return &stagingCapacityError{required: need, available: min(cacheAvailable, max(0, diskAvailable-reserved)), limit: limit, capacity: "shared_input_cache"}
		}
		return &stagingCapacityError{required: need, available: max(0, diskAvailable-reserved), capacity: "disk_free_floor"}
	}
	return nil
}
func digestBytes(b []byte) string { h := sha256.Sum256(b); return hex.EncodeToString(h[:]) }
