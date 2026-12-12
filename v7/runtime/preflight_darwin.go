package runtime

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"mycelium/v7/contract"
)

// A managed cache entry can require a search grant below the common cache
// parents. Recheck that host path after a launch discovers it. The common
// layout is probed from disk even when a worker has just started.
type darwinPlainJobLayout struct {
	mu    sync.Mutex
	fault *darwinUnsafeJobGrant
}

func (h darwinHost) classifyPlainJobGrant(err error, sharedDirect, sharedSearch []string) error {
	var unsafe *darwinUnsafeJobGrant
	if !errors.As(err, &unsafe) {
		return err
	}
	// A missing private barrier is unsafe even without any input-specific grant.
	hostFault := unsafe.path == "" || slices.Contains(sharedDirect, unsafe.path)
	if !unsafe.direct && !hostFault {
		hostFault = slices.ContainsFunc(sharedSearch, func(path string) bool {
			return darwinContains(unsafe.path, filepath.Dir(path))
		})
	}
	if !hostFault {
		return &contract.CauseError{Cause: contract.Cause{
			Operation: "launch", Class: "job", Code: contract.CauseDarwinJobSearchGrant,
			Reason: "an unsafe job input grant: " + unsafe.Error(),
		}, Err: unsafe}
	}
	if h.plainLayout != nil {
		h.plainLayout.mu.Lock()
		h.plainLayout.fault = unsafe
		h.plainLayout.mu.Unlock()
	}
	return &contract.CauseError{Cause: contract.Cause{
		Operation: "launch", Class: "host", Code: contract.CauseDarwinPlainJobIsolation, Reason: unsafe.Error(),
	}, Err: unsafe}
}

// DarwinPlainJobFault verifies the layout without changing ACLs or leasing
// a slot. The worker only calls it for an installed plain-job pool.
func (r *Runner) DarwinPlainJobFault(readRoots []string) string {
	const unproven = "could not verify the macOS plain-job layout"
	if err := r.init(); err != nil {
		return unproven
	}
	h := r.host.(darwinHost)
	if h.plainLayout == nil {
		return ""
	}
	cfg := r.cfg
	dirs := []string{cfg.StateRoot, filepath.Join(cfg.StateRoot, "attempts"), cfg.InputCache}
	if cfg.EnvironmentCache != "" {
		dirs = append(dirs, cfg.EnvironmentCache, filepath.Join(cfg.EnvironmentCache, "python"))
		dirs = append(dirs, cfg.EnvironmentEntryParents...)
	}

	h.plainLayout.mu.Lock()
	fault := h.plainLayout.fault
	h.plainLayout.mu.Unlock()
	if fault != nil {
		if fault.direct {
			readRoots = append(slices.Clone(readRoots), fault.path)
		} else {
			dirs = append(dirs, fault.path)
		}
	}
	direct := compact([]string{r.exe, canonical(cfg.PublicImages)})
	paths := []string{r.exe}
	for _, path := range canonicalAll(dirs) {
		switch info, err := os.Stat(path); {
		case errors.Is(err, os.ErrNotExist):
			continue
		case err != nil || !info.IsDir():
			return unproven
		}
		// A job file under this directory needs search on the directory itself.
		paths = append(paths, filepath.Join(path, ".myce-probe"))
	}
	for _, path := range canonicalAll(readRoots) {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			direct = append(direct, path)
			paths = append(paths, path)
		}
	}
	hidden := hideTargets(canonicalAll(cfg.Hide), canonicalAll([]string{cfg.StateRoot, r.exe}))
	hidden = compact(append(hidden, canonicalAll(cfg.Credentials)...))
	if cfg.PrivateWheelCache != "" {
		hidden = append(hidden, canonical(cfg.PrivateWheelCache))
	}
	if _, err := darwinCheckPlainJobGrants(hidden, direct, paths); err != nil {
		var unsafe *darwinUnsafeJobGrant
		if errors.As(err, &unsafe) {
			return unsafe.Error()
		}
		return unproven
	}
	return ""
}
