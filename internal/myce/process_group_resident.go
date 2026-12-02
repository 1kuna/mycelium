package myce

// A process execs in the launch root itself. Unlike control-anchor accounting,
// include that root's RSS via the existing group inventory, with birth checks
// on both sides so a recycled group identity cannot supply memory evidence.
func verifiedProcessGroupResident(probe *processMemoryProbe, roots map[int]string, birthOf func(int) (string, error)) (uint64, int, error) {
	groups := map[int]bool{}
	check := func() error {
		for pid, saved := range roots {
			birth, err := birthOf(pid)
			if err != nil || saved == "" || birth != saved {
				return errLivenessUnavailable
			}
			groups[pid] = true
		}
		return nil
	}
	if err := check(); err != nil {
		return 0, 0, err
	}
	bytes, members, err := probe.Resident(groups)
	if err != nil {
		return 0, 0, err
	}
	if err := check(); err != nil {
		return 0, 0, err
	}
	return bytes, members, nil
}
