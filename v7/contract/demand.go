package contract

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
)

// The expiry deadline is part of the version, even for an empty index.
type DemandVersion struct {
	Root string
	Next int64
}
type DemandProof struct {
	Version DemandVersion
	Digest  string
}
type DemandManifest struct {
	DemandProof
	Pages, Bytes int64
}
type DemandEntry struct{ Key, Class string }
type DemandPage struct {
	Ordinal  int64
	Entries  []DemandEntry
	Checksum string
}
type DemandReply struct {
	Manifest DemandManifest
	Page     *DemandPage
	Pending  bool
}

const DemandPageLimit = 64 << 10

func DemandDigest(v DemandVersion) string {
	raw, _ := json.Marshal(v)
	return VersionOf(raw).Digest
}

// Chain framed pages so a durable cursor needs only one digest.
func (p DemandPage) Digest(previous string) string {
	h := sha256.New()
	h.Write([]byte(previous))
	h.Write(binary.BigEndian.AppendUint64(nil, uint64(p.Ordinal)))
	raw, _ := json.Marshal(p.Entries)
	h.Write(raw)
	return hex.EncodeToString(h.Sum(nil))
}

type DemandPair struct{ Key, ProtectionKey string }
type DemandRequest struct {
	Binding CheckinBinding
	ID      string
	Keys    []DemandPair
}
type DemandAnswer struct {
	ID      string
	Index   uint64
	Version DemandVersion
	Held    []bool
	Digest  string
}

const DemandBatch = 32

func (a DemandAnswer) Checksum(r DemandRequest) string {
	a.Digest = ""
	raw, _ := json.Marshal(struct {
		Request DemandRequest
		Answer  DemandAnswer
	}{r, a})
	return VersionOf(raw).Digest
}

// EvictionPermit serializes the final identity/hold check and unlink
// with loss of authority. A nil permit protects the whole batch.
type EvictionPermit func(int, func() error) error
type EvictionGuard func(context.Context, []DemandPair) EvictionPermit
type GuardedSweeper interface{ SetEvictionGuard(EvictionGuard) }
