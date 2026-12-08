package worker

import (
	"path/filepath"
	"time"

	"mycelium/v7/contract"
)

// Local adapters for three facts the contract doesn't carry yet. Each names
// the contract change that replaces it (listed in the P5 handoff); at
// integration the change lands and this file goes.

// ownerPause is the owner's measured usual pause (MY-65): how long a frozen
// attempt waits for the owner to leave before a saving job moves. Wanted:
// contract.OwnerPresence.Pause. Until then a prober that measures it offers
// OwnerPause(); with no pause measured, a saving job stays frozen until the
// owner leaves, as a non-saving one does.
func ownerPause(p contract.Prober) time.Duration {
	if m, ok := p.(interface{ OwnerPause() time.Duration }); ok {
		return m.OwnerPause()
	}
	return 0
}

// cachedKeys lists the machine's input cache keys for Checkin.Cached.
// Wanted: Cached() []string on contract.Stager.
func cachedKeys(s contract.Stager) []string {
	if c, ok := s.(interface{ Cached() []string }); ok {
		return c.Cached()
	}
	return nil
}

// inputBinding is where the stager places shared input or model snapshot
// NAME inside the work folder, given to the job as $MYCE_INPUT_NAME or
// $MYCE_MODEL_NAME. Wanted: Stager.Stage returning these bindings, so the
// stager alone decides the layout.
func inputBinding(work, kind, name string) string {
	return filepath.Join(work, ".myce", kind, name)
}
