package contract

import (
	"path/filepath"
	"slices"
)

// SetLaunchRoots computes the read and execute roots used by a worker launch.
// The macOS layout probe uses it with representative activations.
func (s *ProcessSpec) SetLaunchRoots(read, exec []string, cache string, act Activation, retain, npm bool) {
	s.ReadRoots = append(withLaunchRoot(slices.Clone(read), act.Dir), act.SidecarRoots...)
	s.ExecRoots = append(withLaunchRoot(slices.Clone(exec), act.Dir), act.SidecarRoots...)
	if act.Overlay != nil || len(act.SidecarOverlays) > 0 {
		// The overlay's one writable view is mounted over its lower path.
		s.ReadOnly = []string{cache}
	}
	if retain && act.View == nil {
		python := filepath.Join(cache, "python")
		s.ReadRoots = append(s.ReadRoots, python)
		s.ExecRoots = append(s.ExecRoots, python)
		s.ReadOnly = []string{cache, act.Dir}
	}
	s.ReadRoots = withLaunchRoot(s.ReadRoots, act.ExtensionRoot)
	if npm {
		s.ReadOnly = append(s.ReadOnly, act.Dir)
	}
}

func withLaunchRoot(roots []string, dir string) []string {
	if dir == "" {
		return roots
	}
	return append(roots, dir)
}
