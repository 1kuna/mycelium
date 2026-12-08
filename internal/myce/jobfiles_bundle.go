package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"mycelium/internal/jobfiles"
)

func stageJobFileBundle(ctx context.Context, c *SharedInputCache, input SharedInput, nasRoot string) (_ string, stageErr error) {
	key := input.key()
	t := traffic(ctx, "input")
	l := c.Client.transferLedger
	if t.miss == 0 {
		t = l.cacheMiss(t, key)
	}
	via := "queue_store"
	switch {
	case t.via != "":
		via = t.via
	case input.NAS != "":
		via = "nas"
	}
	ctx = context.WithValue(ctx, sharedInputTraceKey{}, &sharedInputTrace{detail: StagingCause{Operation: "shared_input", Stage: "prepare", PathClass: "cache"}})
	traceSharedFile(ctx, input.ref())
	defer func() {
		if stageErr != nil {
			c.mu.Lock()
			delete(c.verified, key)
			c.mu.Unlock()
		}
		stageErr = tracedSharedError(ctx, stageErr)
	}()
	bundle := jobFileBundle(c, input, nasRoot)
	if input.model != nil {
		var err error
		bundle.Recovery, err = json.Marshal(cachedSnapshot{Input: input, Model: input.model})
		if err != nil {
			return "", err
		}
	}
	cache := jobfiles.BundleCache{
		Cache: jobfiles.Cache{Dir: c.cache.Root, LockDir: filepath.Join(c.cache.Root, "locks"), Now: c.cache.Clock.Now},
		Fetch: func(ctx context.Context, name string, ref jobfiles.Ref, dest string) error {
			return stageJobBundleFile(ctx, c, input, nasRoot, name, ref, dest)
		},
		Admit: func(ctx context.Context, bundle jobfiles.Bundle, stage string) (func(), error) {
			return c.admitJobBundle(ctx, bundle, stage)
		},
		Progress: sharedInputProgress,
		BeforeBuild: func(ctx context.Context) error {
			if c.beforeStage != nil {
				c.beforeStage(ctx)
			}
			return ctx.Err()
		},
		BeforeCommit: func(ctx context.Context) error {
			if c.beforePublish != nil {
				c.beforePublish()
			}
			traceSharedInput(ctx, "publish", "cache")
			return sharedInputProgress(ctx)
		},
		DiscardTree: func(_ context.Context, path string) error {
			return removeOwnedTreeBelow(c.cache.Root, path)
		},
		CheckChanged: func() error {
			traceSharedInput(ctx, "verify", "cache")
			pinned, err := sharedInputPinned(c.cache.Root, key)
			if pinned {
				return errors.New("shared input cache changed while an attempt retains custody")
			}
			if err == nil && c.beforeVerify != nil {
				c.beforeVerify()
			}
			return err
		},
		OnReady: func(warm bool, files jobfiles.Manifest) {
			var bytes int64
			if input.Archive != "" || len(files) == 0 || input.ManifestFile != "" {
				bytes = input.SizeBytes
			}
			if input.Archive == "" {
				for _, ref := range files {
					bytes += ref.SizeBytes
				}
			}
			l.cacheReady(t, via, bytes, warm)
			c.mu.Lock()
			defer c.mu.Unlock()
			if c.verified == nil {
				c.verified = map[string]string{}
			}
			c.verified[key] = key
			if warm {
				c.hits++
				return
			}
			c.misses++
			if input.NAS != "" {
				bytes := uint64(input.SizeBytes)
				if input.ManifestFile != "" || len(input.Manifest) > 0 {
					for _, ref := range files {
						bytes = addDiskBytes(bytes, uint64(ref.SizeBytes))
					}
				}
				c.nasBytes = addDiskBytes(c.nasBytes, bytes)
			}
		},
	}
	return c.watchBundle(ctx, key, func(ctx context.Context) (string, error) {
		ctx = context.WithValue(ctx, trafficKey{}, t)
		ctx = jobfiles.WithCopyProgress(ctx, ctx.Value(ioProgressKey{}).(func()))
		dest, release, err := cache.AcquireBundle(ctx, bundle)
		if err != nil {
			return "", err
		}
		defer release() // The caller still holds the attempt's shared use lock.
		return dest, nil
	})
}

func jobFileBundle(c *SharedInputCache, input SharedInput, nasRoot string) jobfiles.Bundle {
	bundle := jobfiles.Bundle{Key: input.key(), Files: input.Manifest, Source: jobfiles.Ref(input.ref()),
		Archive: input.Archive, UnpackedBytes: input.UnpackedBytes}
	if input.ManifestFile != "" {
		bundle.LoadManifest = func(ctx context.Context) (jobfiles.Manifest, error) {
			return jobBundleManifest(ctx, c, input, nasRoot)
		}
	}
	return bundle
}

func stagePrivateJobBundle(ctx context.Context, w Worker, input SharedInput, nasRoot, ownerRoot, path string) (string, error) {
	sources := SharedInputCache{Client: w.Client}
	cache := jobfiles.BundleCache{
		Cache:    jobfiles.Cache{Dir: filepath.Dir(path), Now: w.Client.clock().Now},
		Progress: sharedInputProgress,
		Fetch: func(ctx context.Context, name string, ref jobfiles.Ref, dest string) error {
			return stageJobBundleFile(ctx, &sources, input, nasRoot, name, ref, dest)
		},
		Admit: func(ctx context.Context, bundle jobfiles.Bundle, path string) (func(), error) {
			need, err := bundleSize(bundle)
			if err != nil {
				return nil, err
			}
			return w.diskBudget.reserve(ctx, path, uint64(need), 0)
		},
		DiscardTree: func(_ context.Context, target string) error { return removeOwnedTreeBelow(ownerRoot, target) },
	}
	return cache.PreparePrivate(ctx, jobFileBundle(&sources, input, nasRoot), filepath.Base(path))
}

func jobBundleManifest(ctx context.Context, c *SharedInputCache, input SharedInput, root string) (_ jobfiles.Manifest, readErr error) {
	path, err := c.nasPathContext(ctx, root, input.ManifestFile)
	if err != nil {
		return nil, err
	}
	defer func() { observeStorageContext(ctx, readErr) }()
	manifest, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer manifest.Close()
	var data bytes.Buffer
	l := c.Client.transferLedger
	var source io.Reader = manifest
	if l != nil {
		counted := &transferReader{Reader: source}
		source = counted
		defer func() { l.record(traffic(ctx, "input").record("nas", "in", input.SHA256, counted.n.Load())) }()
	}
	actual, err := jobfiles.Copy(ctx, &data, source, input.SizeBytes)
	if err != nil {
		return nil, err
	}
	if actual != jobfiles.Ref(input.ref()) {
		return nil, jobfiles.ErrIntegrity
	}
	var files jobfiles.Manifest
	if err := json.Unmarshal(data.Bytes(), &files); err != nil {
		return nil, err
	}
	sizes, err := jobfiles.ValidateManifest(files)
	if err != nil || len(files) == 0 || sizes > input.UnpackedBytes {
		return nil, errors.Join(errors.New("shared manifest is empty or exceeds unpacked_bytes"), err)
	}
	return files, nil
}

func stageJobBundleFile(ctx context.Context, c *SharedInputCache, input SharedInput, root, name string, ref jobfiles.Ref, dest string) error {
	if err := sharedInputProgress(ctx); err != nil {
		return err
	}
	source := input.sources[name]
	switch {
	case source == "" && input.fetch != nil:
		return input.fetch(ctx, name, dest, FileRef(ref))
	case source == "" && input.NAS == "":
		return c.Client.recoverInputTransfer(ctx, FileRef(ref), "shared_input", func(one Client) error {
			return one.DownloadFile(ctx, FileRef(ref), dest)
		})
	case source == "":
		path, err := c.nasPathContext(ctx, root, filepath.ToSlash(filepath.Join(input.NAS, name)))
		if err != nil {
			return err
		}
		source = path
	}
	converted := FileRef(ref)
	client := c.Client
	if traffic(ctx, "input").via == "upstream" {
		// Small hub files are placed from local scratch after downloading.
		client.transferLedger = nil
	}
	return copyNASInput(ctx, client, source, dest, &converted, c.readNAS)
}

func bundleSize(bundle jobfiles.Bundle) (int64, error) {
	if len(bundle.Files) != 0 {
		return jobfiles.ValidateManifest(bundle.Files)
	}
	size := addDiskBytes(uint64(bundle.Source.SizeBytes), uint64(bundle.UnpackedBytes))
	if size > math.MaxInt64 {
		return 0, errors.New("shared input size overflow")
	}
	return int64(size), nil
}

func (c *SharedInputCache) admitJobBundle(ctx context.Context, bundle jobfiles.Bundle, stage string) (func(), error) {
	need, err := bundleSize(bundle)
	if err != nil {
		return nil, err
	}
	var written int64
	for _, name := range []string{"archive", "data"} {
		size, err := environmentSize(filepath.Join(stage, name))
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		written += size
	}
	required := max(0, need-written)
	floor, _ := ctx.Value(diskBudgetFloorKey{}).(uint64)
	traceSharedInput(ctx, "admission", "cache")
	reservation := strings.TrimSuffix(stage, ".partial") + ".reservation"
	reserved, err := c.budget.reserve(ctx, c.cache.Root, uint64(required), floor)
	var capacity *stagingCapacityError
	if errors.As(err, &capacity) {
		// The shared ledger reclaimed what it could. This cache's own pass
		// names the entries and jobs still holding the room.
		if named := c.commitBundleReservation(ctx, reservation, required, need); named != nil {
			return nil, named
		}
		_ = os.Remove(reservation)
	}
	if err != nil {
		return nil, err
	}
	if err := c.commitBundleReservation(ctx, reservation, required, need); err != nil {
		reserved()
		return nil, err
	}
	c.refreshCapacityIfTracked()
	return func() {
		gate, err := c.cache.lock(context.WithoutCancel(ctx), "admission", syscall.LOCK_EX)
		if err == nil {
			_ = os.Remove(reservation)
			unlockEnvironment(gate)
		}
		reserved()
	}, nil
}

func (c *SharedInputCache) commitBundleReservation(ctx context.Context, path string, required, total int64) error {
	reserve := func() error {
		gate, err := c.cache.lock(ctx, "admission", syscall.LOCK_EX)
		if err != nil {
			return err
		}
		defer unlockEnvironment(gate)
		if path != "" {
			if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				return err
			}
		}
		limit, available, free, err := c.sharedSpace(ctx)
		if err != nil {
			return err
		}
		if required > available {
			return &stagingCapacityError{required: required, available: max(0, min(available, free)), limit: limit, capacity: "shared_input_cache"}
		}
		if required > free {
			return &stagingCapacityError{required: required, available: max(0, free), capacity: "disk_free_floor"}
		}
		if path == "" {
			return nil
		}
		return os.WriteFile(path, []byte(strconv.FormatInt(total, 10)), 0600)
	}
	var capacity *stagingCapacityError
	err := reserve()
	if !errors.As(err, &capacity) {
		return err
	}
	candidates, err := c.budgetCandidates(ctx)
	if err != nil {
		return err
	}
	sortDiskCandidates(candidates.entries)
	var reclaim CacheReclaimEvidence
	stage := strings.TrimSuffix(path, ".reservation") + ".partial"
	for _, candidate := range candidates.entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if path != "" && candidate.path == stage {
			continue // Its prefix and remaining bytes belong to this admission.
		}
		bytes, sizeErr := cacheEntryAllocation(ctx, candidate.path)
		removed, err := candidate.evict(ctx, budgetEviction)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		reclaim.record(candidate.path, uint64(max(0, bytes)), removed, errors.Join(err, sizeErr))
		if removed {
			err := reserve()
			if !errors.As(err, &capacity) {
				return err
			}
		}
	}
	capacity.reclaim = &reclaim
	return capacity
}

// Shared admission accounts predecessor reservations. Active partials can only
// grow, so reading their logical size before the allocation/free scan is safe.
func (c *SharedInputCache) bundleReservations(ctx context.Context, entries []os.DirEntry) (uint64, error) {
	var held uint64
	for _, entry := range entries {
		key, ok := strings.CutSuffix(entry.Name(), ".reservation")
		if !ok || (jobfiles.Ref{SHA256: key}).Validate() != nil {
			continue
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		path := filepath.Join(c.cache.Root, entry.Name())
		build, err := c.cache.tryLock(key + ".build")
		if err != nil {
			return 0, err
		}
		if build != nil {
			err := os.Remove(path)
			unlockEnvironment(build)
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return 0, err
			}
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return 0, err
		}
		total, err := strconv.ParseUint(string(data), 10, 63)
		if err != nil {
			return 0, err
		}
		var written uint64
		for _, part := range []string{"data", "archive"} {
			size, err := environmentSize(filepath.Join(c.cache.Root, key+".partial", part))
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				return 0, err
			}
			written = addDiskBytes(written, uint64(size))
		}
		held = addDiskBytes(held, total-min(total, written))
	}
	return held, nil
}

func (c *SharedInputCache) sharedSpace(ctx context.Context) (limit, available, free int64, err error) {
	entries, err := os.ReadDir(c.cache.Root)
	if err != nil {
		return 0, 0, 0, err
	}
	held, err := c.bundleReservations(ctx, entries)
	if err != nil {
		return 0, 0, 0, err
	}
	if c.beforeAdmissionMeasure != nil {
		c.beforeAdmissionMeasure()
	}
	used, err := c.cache.DiskUsage()
	if err != nil {
		return 0, 0, 0, err
	}
	explicit := c.cache.Limit
	if c.automatic {
		explicit = 0
	}
	limit, free, err = inputCacheBudget(c.cache.Root, used, explicit, c.diskProbe, c.budget.foreignHeadroom(c.cache.Root))
	reserved := int64(min(held, math.MaxInt64))
	// Keep a negative value for an already overfull cache.
	return limit, max(-math.MaxInt64+reserved, limit-used) - reserved, free - reserved, err
}
