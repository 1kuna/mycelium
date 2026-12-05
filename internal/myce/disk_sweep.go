package myce

import (
	"context"
	"errors"
	"log"
	"math/bits"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"sync"
	"syscall"
	"time"
)

type CacheCollection struct {
	Bytes     int64  `json:"bytes"`
	Limit     int64  `json:"limit"`
	Reclaimed int64  `json:"reclaimed"`
	Busy      bool   `json:"busy,omitempty"`
	Protected bool   `json:"protected,omitempty"`
	Pending   bool   `json:"pending,omitempty"`
	Error     string `json:"error,omitempty"`
}

// The sweep's report on each check-in. FileCache and Environments are no longer
// filled; they stay for the previous release's strict decoder (MY-42).
type WorkerHygieneCollection struct {
	DiskBudget             []DiskBudgetVolume      `json:"disk_budget,omitempty"`
	Scratch                *AttemptFilesCollection `json:"scratch,omitempty"`
	CompilerWarning        string                  `json:"compiler_warning,omitempty"`
	UnmanagedCompilerBytes int64                   `json:"unmanaged_compiler_bytes,omitempty"`
	At                     time.Time               `json:"at"`
	NextAt                 time.Time               `json:"next_at"`
	FileCache              CacheCollection         `json:"file_cache"`
	Environments           CacheCollection         `json:"environments"`
	StagingError           string                  `json:"staging_error,omitempty"`
}

// One sweep per machine (MY-47, MY-58). It runs on the worker's serialized
// retention lane, never a heartbeat or queue transaction: after each release
// and at least every diskSweepInterval. In order it
//
//  1. applies the queue's release and retention authority to every attempt
//     folder, reclaiming released, superseded and expired ones at once;
//  2. removes installer staging that a finished or newer update left;
//  3. trims retired model copies with independent recovery and frees each
//     volume to its target (sweepTarget plus any disk the queue asks for)
//     from the caches, cheapest to rebuild first; only to hold the floor,
//     and only once the caches can't, retained failure folders go too,
//     oldest first, each rechecked with the queue just before removal;
//  4. at a measured cadence, inventories what Mycelium owns per volume.
//
// Writers that need space call the same eviction pass (workerDiskBudget.free)
// through admission.
type workerDiskSweep struct {
	mu     sync.Mutex
	w      Worker
	report WorkerHygieneCollection
}

const diskSweepInterval = time.Minute

func (s *workerDiskSweep) snapshot() *WorkerHygieneCollection {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := s.report
	return &r
}

func (s *workerDiskSweep) run(ctx context.Context, dir string, now time.Time) error {
	w, b := s.w, s.w.diskBudget
	started := w.Clock.Now()
	s.mu.Lock()
	r := s.report
	s.mu.Unlock()
	scratch, retainErr := w.retainWorkerFiles(ctx, dir, now)
	var stagingError string
	if w.ServiceConfig != nil {
		if err := collectFailedFleetStaging(ctx, *w.ServiceConfig, fleetCommand); err != nil {
			stagingError = "installer_staging_retained"
		}
	}
	if b != nil {
		need, store := w.queueDiskDemand(ctx)
		attempts, _ := b.probe(dir)
		inventory := !started.Before(r.NextAt)
		var volumes []DiskBudgetVolume
		for volume, roots := range b.volumes() {
			disk, err := b.probe(roots[0].path)
			if err != nil {
				continue
			}
			for _, root := range roots {
				if root.name == "models" {
					retainErr = errors.Join(retainErr, w.trimRetiredModelCache(ctx, root.path))
				}
			}
			// Only the floor may shrink retention. A waiting job or the queue's
			// own store frees rebuildable caches alone.
			var retained []diskBudgetCandidate
			if volume == attempts.Volume {
				retained = scratch.retained
			}
			floor := func(target uint64) {
				_ = b.free(ctx, volume, roots[0].path, evictionRequest{target: target, hard: b.hardTarget(disk, 0, 0), last: retained, whole: true})
			}
			floor(b.sweepTarget(disk))
			if n := need[volume]; n > 0 {
				placementFloor := diskFreeFloor(disk.TotalBytes)
				if volume == attempts.Volume {
					placementFloor = cacheFreeFloor(disk.TotalBytes)
				}
				required := addDiskBytes(placementFloor, n)
				_ = b.free(ctx, volume, roots[0].path, evictionRequest{target: b.reclaimTarget(disk, n, required), hard: required, whole: true})
			}
			if target := store[volume]; target > 0 {
				_ = b.free(ctx, volume, roots[0].path, evictionRequest{target: target})
			}
			if !inventory {
				continue
			}
			v, ok := b.inventory(ctx, volume, roots, disk.FreeBytes)
			if !ok {
				continue
			}
			if current, err := b.probe(roots[0].path); err == nil && current.FreeBytes < v.FloorBytes {
				floor(v.FloorBytes) // New foreign evidence raised the target: free for it now.
			}
			volumes = append(volumes, v)
		}
		if inventory {
			r = s.inventory(ctx, volumes)
			r.NextAt = w.Clock.Now().Add(max(diskSweepInterval, w.Clock.Now().Sub(started)*10))
		}
	}
	r.StagingError = stagingError
	if scratch != nil {
		r.Scratch = &scratch.report
		log.Printf("worker disk sweep: retained_bytes=%d reclaimed_bytes=%d retained_bytes_by_reason=%v", scratch.report.RetainedBytes, scratch.report.ReclaimedBytes, scratch.report.Reasons)
	}
	s.mu.Lock()
	s.report = r
	s.mu.Unlock()
	return retainErr
}

// The measured part of the sweep: per-volume ownership, compiler cache
// warnings and the local inventory file. A sweep that takes long backs off
// tenfold, so inventory uses at most 10% of the lane.
func (s *workerDiskSweep) inventory(ctx context.Context, volumes []DiskBudgetVolume) WorkerHygieneCollection {
	w, b := s.w, s.w.diskBudget
	r := WorkerHygieneCollection{At: w.Clock.Now()}
	sort.Slice(volumes, func(i, j int) bool { return volumes[i].ID < volumes[j].ID })
	r.DiskBudget = volumes
	if w.compilerCache != nil && w.compilerCache.external.Load() {
		r.CompilerWarning = "external_compiler_cache_unmanaged"
	}
	if w.compilerCache != nil {
		if bytes, err := w.compilerCache.externalUsage(ctx); err == nil && bytes > 0 {
			r.UnmanagedCompilerBytes = bytes
			r.CompilerWarning = "external_compiler_cache_unmanaged"
		}
	}
	// Freeing unrelated disk must wake cache-blocked placement without a
	// worker restart or a new attempt.
	if w.sharedInputs != nil {
		w.sharedInputs.refreshCapacity()
	}
	if b.inventoryDir != "" {
		type localRoot struct {
			Name string `json:"role"`
			Path string `json:"path"`
		}
		inventory := struct {
			Volumes []DiskBudgetVolume `json:"volumes"`
			Roots   []localRoot        `json:"roots"`
		}{Volumes: volumes}
		for _, root := range b.rootSnapshot() {
			inventory.Roots = append(inventory.Roots, localRoot{root.name, root.path})
		}
		_ = saveWorkerJSON(b.inventoryDir, "disk-inventory.json", inventory)
	}
	return r
}

// queueDiskDemand asks the queue what this machine's disk holds back: the
// smallest waiting job each volume can't admit, and the queue's own file
// store when it shares a volume with this worker. need is extra free space on
// top of the placement floor; store is the free space the queue store's volume
// must reach.
func (w Worker) queueDiskDemand(ctx context.Context) (need, store map[string]uint64) {
	b := w.diskBudget
	need, store = map[string]uint64{}, map[string]uint64{}
	path := "/api/workers/disk-demand"
	var storeVolume string
	var writeSlack uint64
	if w.compilerCache != nil {
		if disk, err := b.probe(w.compilerCache.cache.Root); err == nil && disk.Volume != "" {
			storeVolume = disk.Volume
			writeSlack = b.measureFileStoreWrites(disk)
			path += "?" + url.Values{"compiler_volume": {diskVolumeID(hostID(&w.Machine), storeVolume)}}.Encode()
		}
	}
	var demands []workerDiskDemand
	if err := w.Client.Call(ctx, "POST", path, workerDiskDemandRequest{Machine: w.Machine.ID, Session: w.Machine.Session}, &demands); err != nil {
		return need, store
	}
	paths := map[string]string{"data": b.inventoryDir}
	if w.fileCache != nil {
		paths["file-cache"] = w.fileCache.Root
	}
	if w.environmentCache != nil {
		paths["environment"] = w.environmentCache.Root
	}
	for _, root := range b.rootSnapshot() {
		if root.name == "models" {
			paths["model-cache"] = root.path
		}
	}
	for _, demand := range demands {
		if p := demand.FileStore; p != nil && storeVolume != "" && p.ShortfallBytes > 0 {
			disk, err := b.probe(w.compilerCache.cache.Root)
			if err != nil || disk.Volume != storeVolume || p.TargetFreeBytes > disk.TotalBytes {
				continue
			}
			target := p.TargetFreeBytes
			if p.BlockedWrite {
				target += min(writeSlack, disk.TotalBytes-target)
			}
			store[storeVolume] = max(store[storeVolume], target)
			continue
		}
		for _, role := range demand.Roots {
			if root := paths[role]; root != "" {
				if disk, err := b.probe(root); err == nil {
					need[disk.Volume] = max(need[disk.Volume], demand.Bytes)
				}
				break
			}
		}
	}
	return need, store
}

type fileStoreDiskSample struct {
	at   time.Time
	disk DiskReading
}

// Net free-space loss measures concurrent allocations on the queue store's
// volume, including writers outside the store. Project that rate over one
// sweep interval. Short samples cannot magnify a one-off burst.
func (b *workerDiskBudget) measureFileStoreWrites(disk DiskReading) uint64 {
	now := b.clock.Now()
	b.mu.Lock()
	old := b.fileStoreSample
	b.fileStoreSample = fileStoreDiskSample{now, disk}
	b.mu.Unlock()
	elapsed := now.Sub(old.at)
	if old.disk.Volume != disk.Volume || old.disk.TotalBytes != disk.TotalBytes ||
		elapsed <= 0 || disk.FreeBytes >= old.disk.FreeBytes {
		return 0
	}
	hi, lo := bits.Mul64(old.disk.FreeBytes-disk.FreeBytes, uint64(diskSweepInterval))
	slack, _ := bits.Div64(hi, lo, uint64(max(diskSweepInterval, elapsed)))
	return slack
}

func (w Worker) environmentReferenced(ctx context.Context, key string) (bool, error) {
	var state struct {
		Referenced bool `json:"referenced"`
	}
	err := w.Client.Call(ctx, "GET", "/api/environments/"+key+"/reference", nil, &state)
	return state.Referenced, err
}

func (c *FileCache) collectionLockPath() (*EnvironmentCache, string, error) {
	if err := PrepareStateRoots(c.Root); err != nil {
		return nil, "", err
	}
	root, err := filepath.EvalSymlinks(c.Root)
	if err != nil {
		return nil, "", err
	}
	root, err = filepath.Abs(root)
	if err != nil {
		return nil, "", err
	}
	parent := filepath.Dir(root)
	locks := filepath.Join(parent, "locks")
	if err := os.MkdirAll(locks, 0700); err != nil {
		return nil, "", err
	}
	if info, err := os.Lstat(locks); err != nil {
		return nil, "", err
	} else if !info.IsDir() {
		return nil, "", errors.New("cache lock root is not a real directory")
	}
	return &EnvironmentCache{Root: parent}, "file-cache-" + identityHash(root), nil
}

type collectionDeviceKey struct{}
type collectionRejectMountKey struct{}

func cacheEntryAllocation(ctx context.Context, path string) (int64, error) {
	info, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return 0, err
	}
	device := uint64(info.Sys().(*syscall.Stat_t).Dev)
	ctx = context.WithValue(ctx, collectionDeviceKey{}, device)
	ctx = context.WithValue(ctx, collectionRejectMountKey{}, true)
	return collectionAllocatedBytes(ctx, path)
}

func collectionAllocatedBytes(ctx context.Context, paths ...string) (int64, error) {
	seen := map[[2]uint64]bool{}
	var size int64
	for _, root := range paths {
		err := filepath.WalkDir(root, func(_ string, d os.DirEntry, err error) error {
			if e := ctx.Err(); e != nil {
				return e
			}
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			info, err := d.Info()
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			stat, ok := info.Sys().(*syscall.Stat_t)
			if !ok {
				return errors.New("environment disk accounting unavailable")
			}
			if device, limited := ctx.Value(collectionDeviceKey{}).(uint64); limited && uint64(stat.Dev) != device {
				if ctx.Value(collectionRejectMountKey{}) == true {
					return errors.New("cache entry crosses filesystems")
				}
				if d.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			id := [2]uint64{uint64(stat.Dev), uint64(stat.Ino)}
			if seen[id] && d.IsDir() {
				return filepath.SkipDir
			}
			if !seen[id] {
				size += stat.Blocks * 512
				seen[id] = true
			}
			return nil
		})
		if err != nil {
			return 0, err
		}
	}
	return size, nil
}

// The durable fleet receipt proves ownership of exactly one staging path.
// Never scan arbitrary binaries, recovery archives, rollback copies or unknown
// staging. A failed receipt is written by a helper that then exits, and every
// helper holds the update lock while it runs, so holding the lock proves none
// is writing.
func collectFailedFleetStaging(ctx context.Context, c ServiceConfig, command func(context.Context, string, ...string) ([]byte, error)) (result error) {
	unlock, err := commandLock(c.State, "fleet-update.lock", false)
	if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
		return nil
	}
	if err != nil {
		return err
	}
	defer unlock()
	if _, err := os.Lstat(filepath.Join(c.State, fleetUpdateReceiptFile)); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	r, err := readFleetReceipt(filepath.Join(c.State, fleetUpdateReceiptFile))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	superseded := collectSupersededFleetStaging(c, fleetStagingPath(c, r.Instruction))
	defer func() { result = errors.Join(result, superseded) }()
	if r.Phase != "failed" {
		return nil
	}
	// Config mismatch or a frozen recovery receipt belongs to its owner.
	_, hash, err := fleetConfig(c.Config)
	if err != nil || hash != r.ConfigSHA256 {
		return errors.New("installer state changed")
	}
	path := fleetStagingPath(c, r.Instruction)
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("installer staging is not a regular file")
	}
	return os.Remove(path)
}

var fleetStagingName = regexp.MustCompile(`^\.myce-fleet-[0-9a-f]{24}\.partial$`)

// A receipt naming a different operation proves this install moved on: an
// earlier operation's partial is rebuildable from its frozen release and has no
// writer, because helpers write staging only while holding the update lock the
// caller holds. Only a binary directory that also holds this install's config
// is exclusively this install's; a shared directory could hold another
// install's live staging, so it is never scanned. Links, directories and other
// names are never candidates.
func collectSupersededFleetStaging(c ServiceConfig, current string) error {
	dir := filepath.Dir(c.Binary)
	if filepath.Clean(dir) != filepath.Clean(filepath.Dir(c.Config)) {
		return nil
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	var result error
	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		if !fleetStagingName.MatchString(entry.Name()) || path == current || !entry.Type().IsRegular() {
			continue
		}
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			result = errors.Join(result, err)
		}
	}
	return result
}

// Worker diagnostics are untrusted even when the stock collector emits codes.
// Sanitize only the detached public view, preserving queue-owned evidence.
func publicWorkerCollection(m *Machine) {
	if m.HygieneCollection == nil {
		return
	}
	r := *m.HygieneCollection
	code := func(value, fallback string, allowed ...string) string {
		if value == "" || slices.Contains(allowed, value) {
			return value
		}
		return fallback
	}
	r.FileCache.Error = code(r.FileCache.Error, "file_cache_collect_failed", "file_cache_collect_failed", "file_cache_collect_interrupted", "file_cache_collect_changed", "file_cache_references_unavailable")
	r.Environments.Error = code(r.Environments.Error, "environment_collect_failed", "environment_collect_failed", "environment_collect_interrupted", "environment_references_unavailable")
	r.StagingError = code(r.StagingError, "installer_staging_retained", "installer_staging_retained")
	r.CompilerWarning = code(r.CompilerWarning, "external_compiler_cache_unmanaged", "external_compiler_cache_unmanaged")
	r.DiskBudget = slices.Clone(r.DiskBudget)
	for i := range r.DiskBudget {
		v := &r.DiskBudget[i]
		if !sha256Name.MatchString(v.ID) {
			v.ID = ""
		}
		v.Roots = slices.Clone(v.Roots)
		for j := range v.Roots {
			v.Roots[j] = code(v.Roots[j], "unknown", "attempts", "files", "shared_inputs", "model_snapshots", "environments", "models", "compiler")
		}
		v.Warning = code(v.Warning, "disk_inventory_unavailable", "foreign_disk_growth", "disk_inventory_unavailable")
		v.DeclineCause = code(v.DeclineCause, "", "owned_disk_growth", "foreign_disk_growth")
	}
	if r.Scratch != nil {
		s := *r.Scratch
		s.Reasons = map[string]int64{}
		for reason, bytes := range r.Scratch.Reasons {
			name := code(reason, "unknown", "unknown_job", "unresolved_custody", "pending_delivery", "unique_unreleased", "file_retention", "recoverable_attempt", "unknown_folder", "active", "pending_replay", "queue_unavailable", "local_custody", "collection_failed", "mount_boundary")
			s.Reasons[name] += bytes
		}
		r.Scratch = &s
	}
	m.HygieneCollection = &r
}
