package myce

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"syscall"
	"time"
)

type diskCacheEviction uint8

const (
	pressureEviction diskCacheEviction = iota
	budgetEviction
	previewPrune
	applyPrune
)

// Preview observes the same locks without creating lock files. If the lock
// doesn't exist, a later apply will create it and check again.
func (mode diskCacheEviction) lock(cache *EnvironmentCache, key string) (func(), error) {
	return mode.lockKind(cache, key, syscall.LOCK_EX)
}

func (mode diskCacheEviction) lockKind(cache *EnvironmentCache, key string, kind int) (func(), error) {
	flags := os.O_CREATE | os.O_RDWR
	if mode == previewPrune {
		flags = os.O_RDONLY
	}
	lock, err := cache.tryLockFile(key, flags, kind)
	if mode == previewPrune && errors.Is(err, os.ErrNotExist) {
		return func() {}, nil
	}
	if err != nil || lock == nil {
		return nil, err
	}
	return func() { unlockEnvironment(lock) }, nil
}

type WorkerCachePruneEntry struct {
	Cache   string `json:"cache"`
	Entry   string `json:"entry"`
	Bytes   uint64 `json:"bytes"`
	Removed bool   `json:"removed"`
}

type WorkerCachePruneReport struct {
	Apply            bool                    `json:"apply"`
	Entries          []WorkerCachePruneEntry `json:"entries"`
	ReclaimableBytes uint64                  `json:"reclaimable_bytes"`
	ReclaimedBytes   uint64                  `json:"reclaimed_bytes"`
	Warnings         []string                `json:"warnings,omitempty"`
	Error            string                  `json:"error,omitempty"`
}

func (b *workerDiskBudget) prune(ctx context.Context, apply bool) (report WorkerCachePruneReport) {
	report.Apply = apply
	report.Entries = []WorkerCachePruneEntry{}
	if !b.pruneMu.TryLock() {
		report.Error = "a worker cache prune is already in progress"
		return report
	}
	defer b.pruneMu.Unlock()
	if err := ctx.Err(); err != nil {
		report.Error = err.Error()
		return report
	}

	mode := previewPrune
	if apply {
		mode = applyPrune
	}
	type volumeSample struct {
		path string
		free uint64
	}
	before := map[string]volumeSample{}
	if apply {
		defer func() {
			for volume, sample := range before {
				disk, err := b.probe(sample.path)
				if err != nil || disk.Volume != volume {
					report.Warnings = append(report.Warnings, "could not measure free space after prune on a cache volume")
					continue
				}
				if disk.FreeBytes > sample.free {
					report.ReclaimedBytes = addDiskBytes(report.ReclaimedBytes, disk.FreeBytes-sample.free)
				}
			}
		}()
	}
	// Borrow the live cache owners. Per-entry locks serialize against ordinary
	// trimming and readers without holding the disk admission ledger for the pass.
	for _, root := range b.rootSnapshot() {
		if !root.cacheFloor || root.candidates == nil {
			continue
		}
		if err := b.pruneRoot(ctx, root, mode, &report, func() error {
			if !apply {
				return nil
			}
			disk, err := b.probe(root.path)
			if err != nil {
				return err
			}
			if _, ok := before[disk.Volume]; !ok {
				before[disk.Volume] = volumeSample{path: root.path, free: disk.FreeBytes}
			}
			return nil
		}); err != nil {
			report.Warnings = append(report.Warnings, fmt.Sprintf("%s: %v", root.name, err))
		}
		if err := ctx.Err(); err != nil {
			report.Error = err.Error()
			break
		}
	}
	return report
}

func (b *workerDiskBudget) pruneRoot(ctx context.Context, root diskBudgetRoot, mode diskCacheEviction, report *WorkerCachePruneReport, measure func() error) error {
	inventory := root.candidates
	if root.pruneCandidates != nil {
		inventory = root.pruneCandidates
	}
	set, err := inventory(ctx)
	if set.close != nil {
		defer set.close()
	}
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(set.entries) > 0 {
		if err := measure(); err != nil {
			return err
		}
	}
	sortDiskCandidates(set.entries, false)
	for _, candidate := range set.entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Package managers choose their own victims and cannot produce a
		// comparable per-entry preview.
		if candidate.bulk {
			continue
		}
		key := filepath.Base(candidate.path)
		bytes := candidate.bytes
		if candidate.tree {
			err = checkOwnedTreeMounts(candidate.path)
			if err == nil {
				var n int64
				n, err = cacheEntryAllocation(ctx, candidate.path)
				bytes = uint64(max(0, n))
			}
			if err != nil {
				report.Warnings = append(report.Warnings, fmt.Sprintf("%s/%s: %v", root.name, key, err))
				continue
			}
		}
		eligible, err := candidate.evict(ctx, mode)
		if err != nil {
			report.Warnings = append(report.Warnings, fmt.Sprintf("%s/%s: %v", root.name, key, err))
			continue
		}
		if eligible {
			report.Entries = append(report.Entries, WorkerCachePruneEntry{Cache: root.name, Entry: key, Bytes: bytes, Removed: mode == applyPrune})
			if mode == previewPrune {
				report.ReclaimableBytes = addDiskBytes(report.ReclaimableBytes, bytes)
			}
		}
	}
	return nil
}

func workerCachePruneSocket(stateDir string) string {
	return filepath.Join(stateDir, "ops", "prune.sock")
}

// The live worker owns worker.lock for the listener's lifetime. Mode 0700
// restricts the socket to the worker account even on platforms that ignore
// socket file permissions.
func (b *workerDiskBudget) serveCachePrune(ctx context.Context, stateDir string) (func(), error) {
	path := workerCachePruneSocket(stateDir)
	dir := filepath.Dir(path)
	if err := os.Mkdir(dir, 0700); err != nil && !os.IsExist(err) {
		return nil, err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if !info.IsDir() || info.Mode().Perm() != 0700 || int(info.Sys().(*syscall.Stat_t).Uid) != os.Geteuid() {
		return nil, errors.New("worker operations directory must be private and owned by the worker account")
	}
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return nil, errors.New("worker prune endpoint already exists and is not a socket")
		}
		if err := os.Remove(path); err != nil {
			return nil, err
		}
	} else if !os.IsNotExist(err) {
		return nil, err
	}
	listener, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /prune", func(w http.ResponseWriter, r *http.Request) {
		apply := r.URL.Query().Get("apply")
		if apply != "true" && apply != "false" {
			http.Error(w, "apply must be true or false", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(b.prune(r.Context(), apply == "true"))
	})
	ctx, cancel := context.WithCancel(ctx)
	server := &http.Server{
		Handler: mux, BaseContext: func(net.Listener) context.Context { return ctx },
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() { _ = server.Serve(listener) }()
	return func() {
		cancel()
		_ = server.Close()
		// Keep worker.lock until any active eviction has released its cache
		// locks, including the in-process model cache lock.
		b.pruneMu.Lock()
		b.pruneMu.Unlock()
	}, nil
}

func PruneWorkerCache(ctx context.Context, stateDir string, apply bool) (WorkerCachePruneReport, error) {
	var report WorkerCachePruneReport
	transport := &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", workerCachePruneSocket(stateDir))
	}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}
	req, err := http.NewRequestWithContext(ctx, "POST", fmt.Sprintf("http://worker/prune?apply=%t", apply), nil)
	if err != nil {
		return report, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return report, fmt.Errorf("connect to live worker cache prune endpoint: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return report, fmt.Errorf("worker cache prune: %s", resp.Status)
	}
	if err := json.NewDecoder(resp.Body).Decode(&report); err != nil {
		return report, err
	}
	if report.Error != "" {
		return report, errors.New(report.Error)
	}
	return report, nil
}
