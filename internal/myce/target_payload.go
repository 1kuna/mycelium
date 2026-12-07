package myce

import "errors"

// ValidateTargetPortability checks the author's declaration, never payload bytes
// or input locations. Explicit-arch targets retain their existing behavior.
func ValidateTargetPortability(s Spec) error {
	for _, target := range s.Targets {
		if target.Arch == "" {
			return rejectFieldRule("job_placement_invalid", errors.New("targets must name the arch; omit targets to run on every machine that fits"))
		}
	}
	return nil
}
