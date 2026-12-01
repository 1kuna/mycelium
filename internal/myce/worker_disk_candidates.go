package myce

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

var (
	errFileCacheReferences = errors.New("file cache reference lookup failed")
	errFileCacheChanged    = errors.New("file cache entry changed")
)

func (c *FileCache) budgetCandidates(ctx context.Context) (diskBudgetCandidateSet, error) {
	set, _, err := c.cacheCandidates(ctx, false)
	return set, err
}

func (c *FileCache) cacheCandidates(ctx context.Context, timed bool) (diskBudgetCandidateSet, CacheCollection, error) {
	var report CacheCollection
	entries, err := os.ReadDir(c.Root)
	if err != nil {
		return diskBudgetCandidateSet{}, report, err
	}
	var out []diskBudgetCandidate
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return diskBudgetCandidateSet{}, report, err
		}
		name := entry.Name()
		if name == FormatMarker || entry.IsDir() && (name == "shared-inputs" || name == "model-snapshots") {
			continue
		}
		hash, partial := strings.CutSuffix(name, ".partial")
		info, err := entry.Info()
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			return diskBudgetCandidateSet{}, report, err
		}
		regular := info.Mode().IsRegular()
		if regular {
			report.Bytes += info.Size()
		}
		if !regular || timed && partial || (FileRef{SHA256: hash}).validate() != nil {
			report.Protected = true
			continue
		}
		path := filepath.Join(c.Root, entry.Name())
		stat := info.Sys().(*syscall.Stat_t)
		var bytes uint64
		if stat.Nlink == 1 && stat.Blocks > 0 {
			bytes = uint64(stat.Blocks) * 512
		}
		out = append(out, diskBudgetCandidate{path: path, used: info.ModTime(), bytes: bytes, logicalBytes: info.Size(), evict: func(ctx context.Context, mode diskCacheEviction) (bool, error) {
			// Queue reference checks can wait for I/O. Take no shared lock
			// while checking them, then revalidate the local candidate.
			if mode != pressureEviction && (c.budget != nil || mode != budgetEviction) {
				referenced, err := c.Client.fileCacheReferenced(ctx, hash)
				if err != nil {
					return false, errors.Join(errFileCacheReferences, err)
				}
				if referenced {
					return false, nil
				}
			}
			if !c.mu.TryLock() {
				return false, nil
			}
			cache, key, err := c.collectionLockPath(mode != previewPrune)
			c.mu.Unlock()
			if err != nil {
				return false, err
			}
			compatibility, err := mode.lockKind(cache, key, syscall.LOCK_SH)
			if err != nil || compatibility == nil {
				return false, err
			}
			defer compatibility()
			entryLock, err := mode.lock(cache, key+"-"+hash)
			if err != nil || entryLock == nil {
				return false, err
			}
			defer entryLock()
			admission, err := mode.lock(cache, key+".admission")
			if err != nil || admission == nil {
				return false, err
			}
			defer admission()
			current, err := os.Lstat(path)
			if err != nil {
				return false, err
			}
			if !os.SameFile(info, current) || !current.ModTime().Equal(info.ModTime()) || current.Size() != info.Size() {
				if timed {
					return false, errFileCacheChanged
				}
				return false, nil
			}
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if mode == previewPrune {
				return true, nil
			}
			return true, os.Remove(path)
		}})
	}
	return diskBudgetCandidateSet{entries: out}, report, nil
}

// Local-only provenance accompanies the existing integrity record. This is
// never sent in worker status; a missing old record preserves the last copy.
type sharedRecoverySource struct {
	Input   SharedInput       `json:"input"`
	Root    string            `json:"root,omitempty"`
	Sources map[string]string `json:"sources,omitempty"`
	Model   *ModelSnapshot    `json:"model,omitempty"`
	// Fetched from the model hub at an exact revision: re-fetchable on demand.
	Hub bool `json:"hub,omitempty"`
}

func (c *SharedInputCache) recoverable(ctx context.Context, source *sharedRecoverySource, victims ...string) error {
	if source == nil {
		return errors.New("cache source unknown")
	}
	if source.Hub && source.Model != nil {
		return nil
	}
	s := source.Input
	if s.ManifestFile != "" && len(s.Manifest) == 0 {
		path, err := c.nasPath(source.Root, s.ManifestFile)
		if err != nil {
			return err
		}
		if !independentCacheSource(path, victims...) {
			return errors.New("manifest source is the cache copy")
		}
		if err = verifyFile(ctx, path, s.ref()); err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if digestBytes(data) != s.SHA256 {
			return errors.New("manifest source changed")
		}
		if err = json.Unmarshal(data, &s.Manifest); err != nil {
			return err
		}
		if len(s.Manifest) == 0 {
			return errors.New("empty manifest source")
		}
	}
	if len(s.Manifest) > 0 {
		for name, ref := range s.Manifest {
			path := source.Sources[name]
			if path == "" {
				var err error
				path, err = c.nasPath(source.Root, filepath.ToSlash(filepath.Join(s.NAS, name)))
				if err != nil {
					return err
				}
			}
			if !independentCacheSource(path, victims...) {
				return errors.New("source is the cache copy")
			}
			if err := verifyFile(ctx, path, ref); err != nil {
				return err
			}
		}
		return nil
	}
	if s.NAS != "" {
		path, err := c.nasPath(source.Root, s.NAS)
		if err != nil {
			return err
		}
		if !independentCacheSource(path, victims...) {
			return errors.New("source is the cache copy")
		}
		return verifyFile(ctx, path, s.ref())
	}
	return c.Client.verifySharedInputBlob(ctx, s.ref())
}

func (c *SharedInputCache) budgetCandidates(ctx context.Context) (diskBudgetCandidateSet, error) {
	entries, err := os.ReadDir(c.cache.Root)
	if err != nil {
		return diskBudgetCandidateSet{}, err
	}
	var out []diskBudgetCandidate
	for _, entry := range entries {
		key := entry.Name()
		if entry.IsDir() && strings.HasSuffix(key, ".partial") {
			stageKey := strings.TrimSuffix(key, ".partial")
			if (FileRef{SHA256: stageKey}).validate() != nil {
				continue
			}
			path := filepath.Join(c.cache.Root, key)
			info, err := os.Stat(filepath.Join(path, "resume"))
			if err != nil {
				continue
			}
			out = append(out, diskBudgetCandidate{path: path, used: info.ModTime(), tree: true, evict: func(ctx context.Context, mode diskCacheEviction) (bool, error) {
				build, err := mode.lock(&c.cache, stageKey+".build")
				if err != nil || build == nil {
					return false, err
				}
				defer build()
				current, err := os.Lstat(filepath.Join(path, "resume"))
				if err != nil || !os.SameFile(info, current) || !info.ModTime().Equal(current.ModTime()) {
					return false, err
				}
				data, err := os.ReadFile(filepath.Join(path, "resume"))
				if err != nil {
					return false, err
				}
				key := string(data)
				if (FileRef{SHA256: key}).validate() != nil {
					return false, errors.New("unknown partial owner")
				}
				use, err := mode.lock(&c.cache, key+".use")
				if err != nil || use == nil {
					return false, err
				}
				defer use()
				pinned, err := sharedInputPinned(c.cache.Root, key)
				if err != nil || pinned {
					return false, err
				}
				if c.budget != nil || mode != budgetEviction {
					data, err = os.ReadFile(filepath.Join(path, "recovery.json"))
					if err != nil {
						return false, err
					}
					var recovery sharedRecoverySource
					if err = json.Unmarshal(data, &recovery); err != nil {
						return false, err
					}
					if err = c.recoverable(ctx, &recovery, path); err != nil {
						return false, err
					}
					if c.budget != nil || mode != pressureEviction {
						referenced, err := c.queueReferenced(ctx, key, &recovery)
						if err != nil || referenced {
							return false, err
						}
					}
				}
				if err := ctx.Err(); err != nil {
					return false, err
				}
				if mode == previewPrune {
					return true, nil
				}
				return true, removeOwnedTreeBelow(c.cache.Root, path)
			}})
			continue
		}
		if !entry.IsDir() || (FileRef{SHA256: key}).validate() != nil {
			continue
		}
		path := filepath.Join(c.cache.Root, key)
		info, err := os.Stat(filepath.Join(path, "ready.json"))
		if err != nil {
			continue
		}
		out = append(out, diskBudgetCandidate{path: path, used: info.ModTime(), class: transferDiskCache, tree: true, evict: func(ctx context.Context, mode diskCacheEviction) (bool, error) {
			use, err := mode.lock(&c.cache, key+".use")
			if err != nil || use == nil {
				return false, err
			}
			defer use()
			build, err := mode.lock(&c.cache, key+".build")
			if err != nil || build == nil {
				return false, err
			}
			defer build()
			pinned, err := sharedInputPinned(c.cache.Root, key)
			if err != nil || pinned {
				return false, err
			}
			current, err := os.Stat(filepath.Join(path, "ready.json"))
			if err != nil {
				return false, err
			}
			if !os.SameFile(info, current) || !info.ModTime().Equal(current.ModTime()) {
				return false, nil
			}
			if c.budget != nil || mode != budgetEviction {
				data, err := os.ReadFile(filepath.Join(path, "ready.json"))
				if err != nil {
					return false, err
				}
				var record sharedEntry
				if err = json.Unmarshal(data, &record); err != nil {
					return false, err
				}
				recovery, err := c.verifySharedRecovery(ctx, path, key, record, mode)
				if err != nil {
					return false, err
				}
				if c.budget != nil || mode != pressureEviction {
					referenced, err := c.queueReferenced(ctx, key, recovery)
					if err != nil || referenced {
						return false, err
					}
				}
			}
			if mode == previewPrune {
				return true, nil
			}
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if err = removeOwnedTreeBelow(c.cache.Root, path); err != nil {
				return true, err // Removal may have freed part of the tree.
			}
			c.mu.Lock()
			delete(c.verified, key)
			c.mu.Unlock()
			return true, nil
		}})
	}
	return diskBudgetCandidateSet{entries: out}, nil
}

func (c *EnvironmentCache) budgetCandidates(ctx context.Context) (diskBudgetCandidateSet, error) {
	entries, err := c.evictionCandidates("")
	if err != nil {
		return diskBudgetCandidateSet{}, err
	}
	var out []diskBudgetCandidate
	for _, entry := range entries {
		key := entry.Key
		ready := filepath.Join(c.Root, key, "ready.json")
		info, err := os.Lstat(ready)
		if err != nil || !info.Mode().IsRegular() {
			continue
		}
		out = append(out, diskBudgetCandidate{path: filepath.Join(c.Root, key), used: info.ModTime(), class: preparedDiskCache, tree: true, evict: func(ctx context.Context, mode diskCacheEviction) (bool, error) {
			if c.references == nil {
				return false, errors.New("environment references unavailable")
			}
			var gate func()
			defer func() {
				if gate != nil {
					gate()
				}
			}()
			reason := "filesystem_pressure"
			if mode == budgetEviction {
				reason = "automatic_budget"
			}
			removed, err := c.evictWithMode(key, reason, mode, func() (bool, error) {
				referenced, err := c.references(ctx, key)
				if err != nil || referenced {
					return false, err
				}
				gate, err = mode.lock(c, "admission")
				if err != nil || gate == nil {
					return false, err
				}
				current, err := os.Lstat(ready)
				return err == nil && os.SameFile(info, current) && info.ModTime().Equal(current.ModTime()), errors.Join(err, ctx.Err())
			})
			if mode == pressureEviction && removed && err == nil {
				_, err = c.purgeRetiredKey(key)
			}
			return removed, err
		}})
	}
	// Use package managers' supported pruning, under their existing exclusive
	// download lock. Never unlink shared wheels behind active builders.
	out = append(out, diskBudgetCandidate{path: filepath.Join(c.Root, ".downloads"), bulk: true, evict: func(ctx context.Context, mode diskCacheEviction) (bool, error) {
		lock, err := mode.lock(c, "downloads")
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

func (c *ModelCache) budgetCandidates(ctx context.Context) (diskBudgetCandidateSet, error) {
	entries, err := os.ReadDir(c.Root)
	if err != nil {
		return diskBudgetCandidateSet{}, err
	}
	var out []diskBudgetCandidate
	for _, entry := range entries {
		key := strings.TrimSuffix(entry.Name(), ".partial")
		m, ok := c.knownModels.Load(key)
		if !ok {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		path := filepath.Join(c.Root, entry.Name())
		out = append(out, diskBudgetCandidate{path: path, used: info.ModTime(), class: transferDiskCache, tree: true, evict: func(ctx context.Context, mode diskCacheEviction) (bool, error) {
			release := c.claimEviction(key)
			if release == nil {
				return false, nil
			}
			defer release()
			if mode != pressureEviction && c.references == nil {
				return false, errors.New("model references unavailable")
			}
			model := m.(Model)
			var err error
			if model.FileStore {
				if c.FileClient == nil {
					return false, errors.New("model source unavailable")
				}
				if len(model.Files) == 0 {
					err = c.FileClient.HasFile(ctx, FileRef{model.SHA256, model.SizeBytes})
				} else {
					for _, file := range model.Files {
						if err = c.FileClient.HasFile(ctx, FileRef{file.SHA256, file.SizeBytes}); err != nil {
							break
						}
					}
				}
			} else {
				source, e := c.source(model)
				err = e
				if err == nil && !independentCacheSource(source, path) {
					return false, errors.New("source is the cache copy")
				}
				if err == nil {
					err = verifyModelContext(ctx, source, model)
				}
			}
			if err != nil {
				return false, err
			}
			current, err := os.Lstat(path)
			if err != nil {
				return false, err
			}
			if !os.SameFile(info, current) || !current.ModTime().Equal(info.ModTime()) {
				return false, nil
			}
			if c.references != nil {
				referenced, err := c.references(ctx, model.Name)
				if err != nil || referenced {
					return false, err
				}
			}
			if err := ctx.Err(); err != nil {
				return false, err
			}
			if c.Protected != nil && c.Protected(key) {
				return false, nil
			}
			if mode == previewPrune {
				return true, nil
			}
			if err = RemoveOwnedTree(path); err != nil {
				return true, err // Removal may have freed part of the tree.
			}
			c.verified.Delete(key)
			c.progress.Delete(key)
			return true, nil
		}})
	}
	return diskBudgetCandidateSet{entries: out}, nil
}

func independentCacheSource(source string, victims ...string) bool {
	resolved, err := filepath.EvalSymlinks(source)
	if err != nil {
		return false
	}
	for _, victim := range victims {
		root, err := filepath.EvalSymlinks(victim)
		if err != nil || withinNAS(root, resolved) {
			return false
		}
	}
	return true
}
