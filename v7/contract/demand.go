package contract

import "context"

// The expiry deadline is part of the version, even for an empty index.
type DemandVersion struct {
	Root string
	Next int64
}
type DemandProof struct {
	Version DemandVersion
	Digest  string
}

type DemandPair struct{ Key, ProtectionKey string }

const DemandBatch = 32

// EvictionPermit serializes the final identity/hold check and unlink
// with loss of authority. A nil permit protects the whole batch.
type EvictionPermit func(int, func() error) error
type EvictionGuard func(context.Context, []DemandPair) EvictionPermit
type GuardedSweeper interface{ SetEvictionGuard(EvictionGuard) }
