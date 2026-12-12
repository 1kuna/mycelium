package runtime

import (
	"errors"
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
func (r *Runner) DarwinPlainJobFault(dirs contract.AttemptDirs, readRoots, execRoots []string, published func() ([]string, error)) string {
	const unproven = "could not verify the macOS plain-job layout"
	if !r.cfg.Installed || r.cfg.StateRoot == "" {
		return ""
	}
	if err := r.init(); err != nil {
		return unproven
	}
	h := r.host.(darwinHost)
	check := func(act contract.Activation, retain bool, inputs []string) string {
		spec := contract.ProcessSpec{Command: []string{r.exe}, Dirs: dirs, PlainPayload: true, InputPaths: inputs}
		spec.SetLaunchRoots(readRoots, execRoots, r.cfg.EnvironmentCache, act, retain, false)
		p, err := buildPlan(spec, r.cfg, r.exe, h.renumbers)
		if err != nil {
			return unproven
		}
		if _, _, err = h.plainJobGrants(p); err == nil {
			return ""
		}
		var unsafe *darwinUnsafeJobGrant
		if errors.As(err, &unsafe) {
			return unsafe.Error()
		}
		return unproven
	}
	if fault := check(contract.Activation{}, false, nil); fault != "" {
		return fault
	}

	// Ordinary activations and sidecars may use any currently published
	// directory. One shape can check their union since each grant is checked
	// independently. Attempt-local views add no host roots.
	var act contract.Activation
	if published != nil {
		roots, err := published()
		if err != nil {
			return unproven
		}
		if len(roots) > 0 {
			act.Dir, act.SidecarRoots = roots[0], roots[1:]
			if fault := check(act, false, nil); fault != "" {
				return fault
			}
		}
	}
	// A retained activation can grant the cache only once an environment is available.
	if act.Dir != "" && r.cfg.EnvironmentCache != "" {
		if fault := check(act, true, nil); fault != "" {
			return fault
		}
	}
	inputs := append(darwinInputGrantPaths(r.cfg.InputCache), darwinInputGrantPaths(filepath.Join(dirs.Scratch, "inputs"))...)
	return check(contract.Activation{}, false, inputs)
}

// The stager grants an individual file or tree, so only their common cache
// directories are part of the host layout. The actual input is job-specific.
func darwinInputGrantPaths(root string) []string {
	if root == "" {
		return nil
	}
	return []string{filepath.Join(root, "files", ".myce-layout-probe"), filepath.Join(root, "trees", ".myce-layout-probe")}
}
