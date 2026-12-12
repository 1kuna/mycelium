package runtime

import (
	"errors"
	"os"
	"path/filepath"
	"slices"

	"mycelium/v7/contract"
)

func classifyDarwinPlainJobGrant(err error, sharedDirect, sharedSearch []string) error {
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
	return &contract.CauseError{Cause: contract.Cause{
		Operation: "launch", Class: "host", Code: contract.CauseDarwinPlainJobIsolation, Reason: unsafe.Error(),
	}, Err: unsafe}
}

// DarwinPlainJobFault verifies the layout without changing ACLs or leasing
// a slot. The worker only calls it for an installed plain-job pool.
func (r *Runner) DarwinPlainJobFault(readRoots []string) string {
	const unproven = "could not verify the macOS plain-job layout"
	if !r.cfg.Installed || r.cfg.StateRoot == "" {
		return ""
	}
	if err := r.init(); err != nil {
		return unproven
	}
	cfg := r.cfg
	dirs := []string{cfg.StateRoot, filepath.Join(cfg.StateRoot, "attempts"), cfg.InputCache}
	if cfg.EnvironmentCache != "" {
		dirs = append(dirs, cfg.EnvironmentCache, filepath.Join(cfg.EnvironmentCache, "python"))
		dirs = append(dirs, cfg.EnvironmentEntryParents...)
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
