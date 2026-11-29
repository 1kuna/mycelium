package myce

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"syscall"
	"time"
)

// Budget rebuildable files against the same physical scale as an install.
// Shared workers use their authored file-cache allowance to size the combined
// budget. Without one, use their share of the host's logical CPUs.
type workerCacheShare struct {
	allowed, total int
	ceiling        uint64
}

func (w Worker) cacheShare() workerCacheShare {
	m := w.Machine
	if m.SharedHost == nil {
		return workerCacheShare{allowed: 1, total: 1}
	}
	if w.FileCacheLimit > 0 {
		return workerCacheShare{allowed: 1, total: 1, ceiling: uint64(w.FileCacheLimit)}
	}
	allowed, _ := cpuCapacity(&m)
	if m.CapabilityProfile == nil || m.CapabilityProfile.LogicalCPUs <= 0 {
		return workerCacheShare{}
	}
	return workerCacheShare{allowed: allowed, total: m.CapabilityProfile.LogicalCPUs}
}

func (s workerCacheShare) limit(total uint64) uint64 {
	if s.total == 0 {
		return 0
	}
	limit := cacheFreeFloor(total) * uint64(s.allowed) / uint64(s.total)
	if s.ceiling > 0 {
		limit = min(limit, s.ceiling)
	}
	return limit
}

type workerCacheUsage struct {
	Volume                  string    `json:"volume"`
	At                      time.Time `json:"at"`
	LimitBytes              uint64    `json:"limit_bytes"`
	AllocatedBytes          uint64    `json:"allocated_bytes"`
	ReclaimedBytes          uint64    `json:"reclaimed_bytes"`
	RecoveryUnverifiedBytes uint64    `json:"recovery_unverified_bytes,omitempty"`
	ProtectedBytes          uint64    `json:"protected_bytes,omitempty"`
	InventoryUnavailable    bool      `json:"inventory_unavailable,omitempty"`
}

// The retention lane inventories and trims without locking admissions.
// The same per-entry locks and identity checks as operator prune fence eviction.
func (b *workerDiskBudget) collectCacheBudget(ctx context.Context, share workerCacheShare) {
	if b == nil || share.total == 0 {
		return
	}
	type volumeRoots struct {
		disk  DiskReading
		roots []diskBudgetRoot
	}
	volumes := map[string]*volumeRoots{}
	for _, root := range b.rootSnapshot() {
		switch root.name {
		case "files", "shared_inputs", "environments", "compiler":
		default:
			continue
		}
		disk, err := b.probe(root.path)
		if err != nil || disk.TotalBytes == 0 {
			continue
		}
		group := volumes[disk.Volume]
		if group == nil {
			group = &volumeRoots{disk: disk}
			volumes[disk.Volume] = group
		}
		group.roots = append(group.roots, root)
	}
	var report []workerCacheUsage
	for volume, group := range volumes {
		r := workerCacheUsage{Volume: identityHash(volume), At: b.clock.Now(), LimitBytes: share.limit(group.disk.TotalBytes)}
		r.trim(ctx, group.roots)
		report = append(report, r)
	}
	sort.Slice(report, func(i, j int) bool { return report[i].Volume < report[j].Volume })
	if ctx.Err() == nil && b.inventoryDir != "" {
		_ = saveWorkerJSON(b.inventoryDir, "cache-budget.json", report)
	}
}

func (r *workerCacheUsage) trim(ctx context.Context, roots []diskBudgetRoot) {
	measure := func() (uint64, error) {
		inventoryCtx := ctx
		var paths []string
		for _, root := range roots {
			info, err := os.Stat(root.path)
			if os.IsNotExist(err) {
				continue
			}
			if err != nil {
				return 0, err
			}
			inventoryCtx = context.WithValue(ctx, collectionDeviceKey{}, uint64(info.Sys().(*syscall.Stat_t).Dev))
			if root.name != "files" && root.name != "environments" {
				paths = append(paths, root.path)
				continue
			}
			entries, err := os.ReadDir(root.path)
			if err != nil {
				return 0, err
			}
			for _, entry := range entries {
				// Shared inputs have a separate registered root. Model snapshots
				// and package downloads have their own policies.
				if root.name == "files" && !entry.IsDir() || root.name == "environments" && entry.Name() != ".downloads" {
					paths = append(paths, filepath.Join(root.path, entry.Name()))
				}
			}
		}
		n, err := collectionAllocatedBytes(inventoryCtx, paths...)
		return uint64(max(0, n)), err
	}
	before, err := measure()
	if err != nil {
		r.InventoryUnavailable = true
		return
	}
	r.AllocatedBytes = before
	if before <= r.LimitBytes {
		return
	}
	var candidates []diskBudgetCandidate
	for _, root := range roots {
		if root.candidates == nil {
			continue
		}
		set, err := root.candidates(ctx)
		if set.close != nil {
			defer set.close()
		}
		if err != nil && !os.IsNotExist(err) {
			r.InventoryUnavailable = true
		}
		candidates = append(candidates, set.entries...)
	}
	sortDiskCandidates(candidates, false)
	remaining := before - r.LimitBytes
	for _, candidate := range candidates {
		if ctx.Err() != nil || remaining == 0 {
			break
		}
		if candidate.bulk {
			// Package downloads have their own measured budget and prune path.
			continue
		}
		size := candidate.bytes
		if candidate.tree {
			n, err := cacheEntryAllocation(ctx, candidate.path)
			if err != nil {
				r.InventoryUnavailable = true
				continue
			}
			size = uint64(max(0, n))
		}
		if size == 0 {
			continue
		}
		removed, err := candidate.evict(ctx, budgetEviction)
		switch {
		case removed:
			remaining -= min(size, remaining)
		case errors.Is(err, errSharedRecoveryUnverified):
			r.RecoveryUnverifiedBytes = addDiskBytes(r.RecoveryUnverifiedBytes, size)
		default:
			r.ProtectedBytes = addDiskBytes(r.ProtectedBytes, size)
		}
	}
	after, err := measure()
	if err != nil {
		r.InventoryUnavailable = true
		return
	}
	r.AllocatedBytes = after
	r.ReclaimedBytes = before - min(before, after)
}
