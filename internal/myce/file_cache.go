package myce

import (
	"context"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"mycelium/internal/filestore"
)

// FileCache contains only reproducible store copies. Attempt folders hold private
// copies, so commands cannot mutate shared blobs and cache eviction cannot race use.
type FileCache struct {
	budget    *workerDiskBudget
	Root      string
	Limit     int64
	Clock     Clock
	Client    Client
	automatic bool
	diskProbe func(string) (DiskReading, error)
	mu        sync.Mutex
}

func (c *FileCache) copyTo(ctx context.Context, ref FileRef, dest string) (stageErr error) {
	if err := ref.validate(); err != nil {
		return err
	}
	finish := stagingMeasure(ctx, stageDiskBudget)
	defer func() { finish(stageErr) }()
	operation := "cache_admission"
	defer func() { stageErr = withStagingCause("", ref, operation, stageErr) }()
	// Reserve before any cache mutex: pressure collection only tries cache locks.
	release, err := c.budget.reserve(ctx, c.Root, uint64(ref.SizeBytes), 0)
	if err != nil {
		return err
	}
	defer release()
	releaseCopy, err := c.budget.reserve(ctx, filepath.Dir(dest), uint64(ref.SizeBytes), 0)
	if err != nil {
		return err
	}
	defer releaseCopy()
	operation = "cache_init"
	finish(nil)
	finish = stagingMeasure(ctx, stageCacheLock)
	c.mu.Lock()
	initErr := PrepareStateRoots(c.Root)
	c.mu.Unlock()
	finish(initErr)
	if initErr != nil {
		return initErr
	}
	if !c.automatic && c.Limit <= 0 {
		return errors.New("file exceeds local cache limit")
	}
	locks, key, err := c.collectionLockStorage()
	if err != nil {
		return err
	}
	finish = stagingMeasure(ctx, stageCollectionLock)
	// Old custodians and collection use this exclusive lock. Use shared mode
	// so a new custodian cannot race their eviction, while new custodians can
	// stage unrelated entries together.
	collection, err := locks.lock(ctx, key, syscall.LOCK_SH)
	if err != nil {
		return err
	}
	defer unlockEnvironment(collection)
	entryKey := key + "-" + ref.SHA256
	entry, err := locks.lock(ctx, entryKey, syscall.LOCK_EX)
	if err != nil {
		return err
	}
	defer unlockEnvironment(entry)
	finish(nil)
	finish = stagingMeasure(ctx, stageCacheLookup)
	root, err := filepath.EvalSymlinks(c.Root)
	if err != nil {
		return err
	}
	p := filepath.Join(root, ref.SHA256)
	store := filestore.Store{Dir: root}
	place := func() (bool, error) {
		done := stagingMeasure(ctx, stagePlacement)
		placed, err := store.Materialize(ctx, filestore.Ref(ref), dest, func(input io.Reader) io.Reader {
			return contextReader{ctx, input}
		})
		done(err)
		return placed, err
	}
	finish(nil)
	finish = func(error) {}
	operation = "copy"
	placed, err := place()
	if err != nil {
		return err
	}
	if placed {
		stagingCount(ctx, "hit")
		now := c.Clock.Now()
		return os.Chtimes(p, now, now)
	}
	stagingCount(ctx, "miss")
	// Never replace corrupt cache bytes as if they were complete. They are disposable
	// only after the durable authoritative copy has been checked.
	operation = "cache_verify"
	if err = c.Client.recoverInputTransfer(ctx, ref, operation, func(one Client) error { return one.HasFile(ctx, ref) }); err != nil {
		return err
	}
	finish = stagingMeasure(ctx, stageCacheEviction)
	operation = "cache_admission"
	reservation := filepath.Join(locks.Root, "locks", entryKey+".reservation")
	admission, err := locks.lock(ctx, key+".admission", syscall.LOCK_EX)
	if err != nil {
		return err
	}
	err = c.admitFile(ctx, locks, key, root, ref, reservation)
	unlockEnvironment(admission)
	if err != nil {
		return err
	}
	finish(nil)
	finish = func(error) {}
	operation = "cache_download"
	downloadErr := c.Client.recoverInputTransfer(ctx, ref, operation, func(one Client) error {
		return one.DownloadFile(ctx, ref, p+".partial")
	})
	if downloadErr == nil {
		finish = stagingMeasure(ctx, stageCachePublish)
	}
	// Serialize publication and the end of the reservation with scans. A
	// failed transfer keeps its partial for the next attempt to resume.
	admission, err = locks.lock(context.WithoutCancel(ctx), key+".admission", syscall.LOCK_EX)
	if err != nil {
		return errors.Join(downloadErr, err)
	}
	if downloadErr == nil {
		operation = "cache_publish"
		err = ctx.Err()
		if err == nil {
			err = os.Rename(p+".partial", p)
		}
	}
	removeErr := os.Remove(reservation)
	unlockEnvironment(admission)
	if err = errors.Join(downloadErr, err, removeErr); err != nil {
		return err
	}
	if err = syncWorkerDir(root); err != nil {
		return err
	}
	now := c.Clock.Now()
	if err = os.Chtimes(p, now, now); err != nil {
		return err
	}
	finish(nil)
	finish = func(error) {}
	operation = "copy"
	placed, err = place()
	if err == nil && !placed {
		err = filestore.ErrIntegrity
	}
	return err
}

// admitFile scans and evicts with the metadata lock held. It never waits for
// another entry owner. The reservation declares full logical size and protects
// the unreceived suffix across custodians with separate disk ledgers.
func (c *FileCache) admitFile(ctx context.Context, locks *EnvironmentCache, key, root string, ref FileRef, reservation string) error {
	p := filepath.Join(root, ref.SHA256)
	if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
		return err
	}
	type victim struct {
		name string
		size int64
		used int64
		hash string
	}
	var victims []victim
	entries, err := os.ReadDir(root)
	if err != nil {
		return err
	}
	used := int64(0)
	prefix := int64(0)
	reserved := int64(0)
	reservedGrowth := int64(0)
	for _, entry := range entries {
		if entry.Name() == FormatMarker || (entry.Name() == "shared-inputs" || entry.Name() == "model-snapshots") && entry.IsDir() {
			continue
		}
		info, e := entry.Info()
		if e != nil {
			return e
		}
		if !info.Mode().IsRegular() {
			return errors.New("invalid cache entry")
		}
		used += info.Size()
		if entry.Name() == ref.SHA256+".partial" {
			prefix = info.Size()
			continue
		}
		hash := strings.TrimSuffix(entry.Name(), ".partial")
		victims = append(victims, victim{entry.Name(), info.Size(), info.ModTime().UnixNano(), hash})
		if hash == entry.Name() || (FileRef{SHA256: hash}).validate() != nil {
			continue
		}
		reservationKey := key + "-" + hash
		reservationPath := filepath.Join(locks.Root, "locks", reservationKey+".reservation")
		data, err := os.ReadFile(reservationPath)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return err
		}
		owner, err := locks.tryLock(reservationKey)
		if err != nil {
			return err
		}
		if owner != nil {
			// A process may have exited without cleaning up its reservation.
			_ = os.Remove(reservationPath)
			current, err := entry.Info()
			unlockEnvironment(owner)
			if err != nil {
				return err
			}
			used += current.Size() - info.Size()
			victims[len(victims)-1].size = current.Size()
			continue
		}
		size, err := strconv.ParseInt(string(data), 10, 64)
		if err != nil || size < 0 || math.MaxInt64-reserved < size {
			return errors.New("invalid file cache reservation")
		}
		// Count the full reservation against free space. A resumed transfer
		// may truncate the prefix if the server returns a full response.
		reserved += size
		reservedGrowth += max(0, size-info.Size())
	}
	if prefix > ref.SizeBytes {
		return errors.New("file partial exceeds declared size")
	}
	explicit := c.Limit
	if c.automatic {
		explicit = 0
	}
	limit, free, err := inputCacheBudget(root, used, explicit, c.diskProbe, c.budget.foreignHeadroom(root))
	if err != nil {
		return err
	}
	need := ref.SizeBytes - prefix
	fits := func() bool { return need <= limit-used-reservedGrowth && need <= free-reserved }
	sort.Slice(victims, func(i, j int) bool {
		if victims[i].used == victims[j].used {
			return victims[i].name < victims[j].name
		}
		return victims[i].used < victims[j].used
	})
	for _, v := range victims {
		if fits() {
			break
		}
		if (FileRef{SHA256: v.hash}).validate() != nil {
			return errors.New("unknown file in cache; refusing eviction")
		}
		// These are disposable cache copies, never checkpoint/result custody.
		// Each attempt owns a private materialization. Queue expiry or a
		// transient HEAD failure for an unrelated victim must not block new
		// inputs. The requested blob was verified above before any eviction.
		owner, err := locks.tryLock(key + "-" + v.hash)
		if err != nil {
			return err
		}
		if owner == nil {
			continue
		}
		removeErr := os.Remove(filepath.Join(root, v.name))
		unlockEnvironment(owner)
		if removeErr != nil {
			return removeErr
		}
		stagingCount(ctx, "evicted")
		used -= v.size
		limit, free, err = inputCacheBudget(root, used, explicit, c.diskProbe, c.budget.foreignHeadroom(root))
		if err != nil {
			return err
		}
	}
	if !fits() {
		return &stagingCapacityError{required: need, available: max(0, min(limit-used-reservedGrowth, free-reserved)), limit: limit, capacity: "file_cache"}
	}
	// Make the partial visible to the next scan before dropping admission.
	partial, err := os.OpenFile(p+".partial", os.O_CREATE|os.O_RDONLY|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	if err = partial.Close(); err != nil {
		return err
	}
	return os.WriteFile(reservation, []byte(strconv.FormatInt(ref.SizeBytes, 10)), 0600)
}

func validateJobFiles(s Spec) error {
	if err := validateSharedInputs(s); err != nil {
		return err
	}
	if err := validateModelSnapshots(s); err != nil {
		return err
	}
	if err := s.Files.validate(); err != nil {
		return err
	}
	if len(s.Files) > 0 && (len(s.Inputs) > 0 || s.Run.Workdir != "") {
		return errors.New("stored files use a private working folder; cannot mix NAS inputs or workdir")
	}
	all := FileManifest{}
	for n, f := range s.Files {
		all[n] = f
	}
	for n, p := range s.Outputs {
		if !validOutputDeclaration(n) || !safeRelative(p) {
			return errors.New("outputs require clean relative names, folders (dir/) or globs, and prefixes")
		}
		if kind, _ := outputKind(n); kind != outputFile {
			if err := validateOutputPatternSpec(s); err != nil {
				return err
			}
			continue
		}
		if _, ok := all[n]; ok {
			return errors.New("input and output names overlap")
		}
		all[n] = FileRef{SHA256: strings.Repeat("0", 64)}
	}
	return all.validate()
}
