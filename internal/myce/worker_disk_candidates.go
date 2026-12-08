package myce

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"
)

func (c *FileCache) budgetCandidates(ctx context.Context) (diskBudgetCandidateSet, error) {
	entries, err := os.ReadDir(c.Root)
	if err != nil {
		return diskBudgetCandidateSet{}, err
	}
	var out []diskBudgetCandidate
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return diskBudgetCandidateSet{}, err
		}
		name := entry.Name()
		if name == FormatMarker || entry.IsDir() && (name == "shared-inputs" || name == "model-snapshots") {
			continue
		}
		hash, _ := strings.CutSuffix(name, ".partial")
		info, err := entry.Info()
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return diskBudgetCandidateSet{}, err
		}
		if !info.Mode().IsRegular() || (FileRef{SHA256: hash}).Validate() != nil {
			continue
		}
		path := filepath.Join(c.Root, entry.Name())
		stat := info.Sys().(*syscall.Stat_t)
		var bytes uint64
		if stat.Nlink == 1 && stat.Blocks > 0 {
			bytes = uint64(stat.Blocks) * 512
		}
		// The queue store keeps every blob, so a cached copy is always
		// refetchable: nobody's need ranks it.
		out = append(out, diskBudgetCandidate{path: path, used: info.ModTime(), bytes: bytes, evict: func(ctx context.Context) (bool, error) {
			if !c.mu.TryLock() {
				return false, nil
			}
			cache, key, err := c.collectionLockPath()
			c.mu.Unlock()
			if err != nil {
				return false, err
			}
			compatibility, err := cacheLock(cache, key, syscall.LOCK_SH)
			if err != nil || compatibility == nil {
				return false, err
			}
			defer compatibility()
			entryLock, err := cacheLock(cache, key+"-"+hash, syscall.LOCK_EX)
			if err != nil || entryLock == nil {
				return false, err
			}
			defer entryLock()
			admission, err := cacheLock(cache, key+".admission", syscall.LOCK_EX)
			if err != nil || admission == nil {
				return false, err
			}
			defer admission()
			current, err := os.Lstat(path)
			if err != nil {
				return false, err
			}
			if !os.SameFile(info, current) || !current.ModTime().Equal(info.ModTime()) || current.Size() != info.Size() {
				return false, nil
			}
			if err := ctx.Err(); err != nil {
				return false, err
			}
			return true, os.Remove(path)
		}})
	}
	return diskBudgetCandidateSet{entries: out}, nil
}

func (c *SharedInputCache) budgetCandidates(ctx context.Context) (diskBudgetCandidateSet, error) {
	entries, err := os.ReadDir(c.cache.Root)
	if err != nil {
		return diskBudgetCandidateSet{}, err
	}
	var out []diskBudgetCandidate
	for _, entry := range entries {
		buildKey, partial := strings.CutSuffix(entry.Name(), ".partial")
		if !entry.IsDir() || !sha256Name.MatchString(buildKey) {
			continue
		}
		path := filepath.Join(c.cache.Root, entry.Name())
		marker, class := "ready.json", transferDiskCache
		if partial {
			marker, class = "resume", disposableDiskCache
		}
		info, _ := os.Lstat(filepath.Join(path, marker))
		var need func(context.Context) (diskNeed, error)
		if !partial {
			need = func(ctx context.Context) (diskNeed, error) {
				state, err := c.cacheUse(ctx, path, buildKey, false)
				return parseDiskNeed(state.Need), err
			}
		}
		out = append(out, diskBudgetCandidate{path: path, used: sharedCandidateAge(info), class: class, tree: true, need: need,
			evict: func(ctx context.Context) (bool, error) {
				build, err := c.reclaimLock(buildKey+".build", reclaimLocalBuild)
				if err != nil {
					return false, c.reclaimBlock(ctx, path, buildKey, partial, err)
				}
				defer build()
				key := buildKey
				if partial {
					data, err := os.ReadFile(filepath.Join(path, marker))
					if err != nil {
						return false, err
					}
					key = string(data)
					if !sha256Name.MatchString(key) {
						return false, errors.New("unknown partial owner")
					}
				}
				use, err := c.reclaimLock(key+".use", reclaimLocalUse)
				if err != nil {
					return false, c.reclaimBlock(ctx, path, key, partial, err)
				}
				defer use()
				current, err := os.Lstat(filepath.Join(path, marker))
				if err := checkSharedCandidate(info, current, err); err != nil {
					return false, err
				}
				pinned, err := sharedInputPinned(c.cache.Root, key)
				if err != nil {
					return false, err
				}
				if pinned {
					return false, c.reclaimBlock(ctx, path, key, partial, cacheReclaimBlock(reclaimPin))
				}
				if err := c.checkReclaimReferences(ctx, path, key, partial); err != nil {
					return false, err
				}
				if err := ctx.Err(); err != nil {
					return false, err
				}
				if err := removeOwnedTreeBelow(c.cache.Root, path); err != nil {
					return true, err // Removal may have freed part of the tree.
				}
				if !partial {
					c.mu.Lock()
					delete(c.verified, key)
					c.mu.Unlock()
				}
				return true, nil
			}})
	}
	return diskBudgetCandidateSet{entries: out}, nil
}

func sharedCandidateAge(info os.FileInfo) time.Time {
	if info == nil {
		return time.Time{}
	}
	return info.ModTime()
}

func checkSharedCandidate(before, after os.FileInfo, err error) error {
	if errors.Is(err, os.ErrNotExist) || err == nil && !after.Mode().IsRegular() {
		return cacheReclaimBlock(reclaimChanged)
	}
	if err != nil {
		return err
	}
	if before == nil || !os.SameFile(before, after) || !before.ModTime().Equal(after.ModTime()) {
		return cacheReclaimBlock(reclaimChanged)
	}
	return nil
}

func (c *SharedInputCache) reclaimLock(key string, blocked cacheReclaimBlock) (func(), error) {
	lock, err := cacheLock(&c.cache, key, syscall.LOCK_EX)
	if err == nil && lock == nil {
		err = blocked
	}
	return lock, err
}

// Name the jobs holding an entry even when a local lock or pin already
// prevents deletion, so a refusal says who holds the room.
func (c *SharedInputCache) reclaimBlock(ctx context.Context, path, key string, partial bool, block error) error {
	if partial {
		data, _ := os.ReadFile(filepath.Join(path, "resume"))
		if sha256Name.Match(data) {
			key = string(data)
		}
	}
	checked := c.checkReclaimReferences(ctx, path, key, partial)
	var jobs cacheReclaimJobs
	errors.As(checked, &jobs)
	if pinned := sharedInputPinJobs(c.cache.Root, key); len(pinned) != 0 {
		jobs = append(jobs, pinned...)
	}
	if len(jobs) > 0 {
		slices.Sort(jobs)
		return errors.Join(block, slices.Compact(jobs))
	}
	return block
}

func (c *SharedInputCache) checkReclaimReferences(ctx context.Context, path, key string, partial bool) error {
	if c.Client.URL == "" && !c.modelSnapshots && c.budget == nil {
		return nil // Standalone cache has no queue.
	}
	state, err := c.cacheUse(ctx, path, key, partial)
	if err != nil {
		return err
	}
	if state.Referenced || len(state.JobIDs) > 0 {
		return errors.Join(cacheReclaimBlock(reclaimReferenced), cacheReclaimJobs(state.JobIDs))
	}
	if state.JobIDs == nil {
		// A predecessor's negative reply cannot check exact manifest keys.
		return cacheReclaimBlock(reclaimQueueError)
	}
	return nil
}

// cacheUse asks the queue who holds an entry now and who needs it next.
func (c *SharedInputCache) cacheUse(ctx context.Context, path, key string, partial bool) (cacheReferenceResponse, error) {
	request := cacheReferenceRequest{Key: key}
	if c.modelSnapshots {
		var declaration cachedSnapshot
		if partial {
			_ = readCustodianJSON(path, "recovery.json", &declaration)
		} else {
			var ready sharedEntry
			if readCustodianJSON(path, "ready.json", &ready) == nil && ready.Recovery != nil {
				declaration = *ready.Recovery
			}
			files, err := os.ReadDir(path)
			if err != nil {
				return cacheReferenceResponse{}, errors.Join(cacheReclaimBlock(reclaimQueueError), err)
			}
			for _, file := range files {
				name := file.Name()
				if name != legacyModelSnapshotRecordName && !(strings.HasPrefix(name, "snapshot-") && strings.HasSuffix(name, ".json")) {
					continue
				}
				var record modelSnapshotRecord
				if readCustodianJSON(path, name, &record) == nil && record.Input.key() == key {
					request.Aliases = append(request.Aliases, record.Snapshot)
				}
			}
		}
		request.Model = declaration.Model
		request.UnknownModel = request.Model == nil && len(request.Aliases) == 0
	}
	var state cacheReferenceResponse
	if err := c.Client.Call(ctx, "POST", "/api/workers/cache-reference", request, &state); err != nil {
		return state, errors.Join(cacheReclaimBlock(reclaimQueueError), err)
	}
	return state, nil
}

func (c *EnvironmentCache) budgetCandidates(ctx context.Context) (diskBudgetCandidateSet, error) {
	entries, err := c.evictionCandidates("")
	if err != nil {
		return diskBudgetCandidateSet{}, err
	}
	out, err := c.retiredBudgetCandidates(ctx)
	if err != nil {
		return diskBudgetCandidateSet{}, err
	}
	for _, entry := range entries {
		key := entry.Key
		ready := filepath.Join(c.Root, key, "ready.json")
		info, err := os.Lstat(ready)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		need := func(ctx context.Context) (diskNeed, error) {
			if c.references == nil {
				return diskNeedUnknown, errors.New("environment references unavailable")
			}
			use, err := c.references(ctx, key)
			return parseDiskNeed(use.Need), err
		}
		out = append(out, diskBudgetCandidate{path: filepath.Join(c.Root, key), used: info.ModTime(), class: preparedDiskCache, tree: true, need: need, evict: func(ctx context.Context) (bool, error) {
			if c.references == nil {
				return false, errors.New("environment references unavailable")
			}
			var gate func()
			defer func() {
				if gate != nil {
					gate()
				}
			}()
			removed, err := c.evict(key, func() (bool, error) {
				use, err := c.references(ctx, key)
				if err != nil || use.Referenced {
					return false, err
				}
				gate, err = cacheLock(c, "admission", syscall.LOCK_EX)
				if err != nil || gate == nil {
					return false, err
				}
				current, err := os.Lstat(ready)
				return err == nil && os.SameFile(info, current) && info.ModTime().Equal(current.ModTime()), errors.Join(err, ctx.Err())
			})
			if removed && err == nil {
				_, err = c.purgeRetiredKey(key)
			}
			return removed, err
		}})
	}
	// Use package managers' supported pruning, under their existing exclusive
	// download lock. Never unlink shared wheels behind active builders.
	out = append(out, diskBudgetCandidate{path: filepath.Join(c.Root, ".downloads"), bulk: true, evict: func(ctx context.Context) (bool, error) {
		lock, err := cacheLock(c, "downloads", syscall.LOCK_EX)
		if err != nil || lock == nil {
			return false, err
		}
		defer lock()
		run := c.Run
		if run == nil {
			run = c.runBuild
		}
		env := append(environmentList(buildEnvironmentFrom(os.Environ())), "UV_CACHE_DIR="+c.downloadCache("uv"), "PIXI_CACHE_DIR="+c.downloadCache("pixi"))
		for _, tool := range []string{"uv", "pixi"} {
			if _, err := os.Stat(c.downloadCache(tool)); os.IsNotExist(err) {
				continue
			}
			args := []string{"uv", "cache", "prune", "--ci"}
			if tool == "pixi" {
				args = []string{"pixi", "clean", "cache", "--yes"}
			}
			if err := run(ctx, args, c.Root, env, io.Discard, io.Discard); err != nil {
				return false, err
			}
		}
		return true, nil
	}})
	return diskBudgetCandidateSet{entries: out}, nil
}

func (c *EnvironmentCache) retiredBudgetCandidates(ctx context.Context) ([]diskBudgetCandidate, error) {
	root := filepath.Join(c.Root, ".Trash")
	entries, err := os.ReadDir(root)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []diskBudgetCandidate
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := retiredEnvironmentKey(entry.Name())
		path := filepath.Join(root, entry.Name())
		if key == "" || !entry.IsDir() {
			continue
		}
		out = append(out, diskBudgetCandidate{path: path, tree: true, evict: func(ctx context.Context) (bool, error) {
			gate, err := cacheLock(c, "admission", syscall.LOCK_EX)
			if err != nil || gate == nil {
				return false, err
			}
			defer gate()
			if err := ctx.Err(); err != nil {
				return false, err
			}
			return c.purgeRetiredPath(path, key)
		}})
	}
	return out, nil
}
