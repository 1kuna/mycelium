package store

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
)

// JobReferences is reserved in the maintenance namespace. Row zero
// identifies seeds that already include the compact read projection.
const JobReferences = 8

func JobLinksKey(row int64) paged.Key {
	return paged.Key{Space: paged.Maintenance, Owner: JobReferences, Seq: uint64(row)}
}

func JobWaitKey(row int64) paged.Key {
	k := JobLinksKey(row)
	k.Ordinal = 1
	return k
}

// Immutable fields used by wait and delivery but absent from the bounded control
// projection. Only the activation pass reads an imported source.
type JobWaitFields struct {
	NoLogs          bool                 `json:"no_logs,omitempty"`
	Deadline        *time.Time           `json:"deadline,omitempty"`
	ExpectedMinutes float64              `json:"expected_minutes,omitempty"`
	Reason          string               `json:"reason,omitempty"`
	NeedsYou        string               `json:"needs_you,omitempty"`
	Diagnostic      string               `json:"diagnostic_code,omitempty"`
	LastHold        *contract.Hold       `json:"last_hold,omitempty"`
	PieceHolds      []contract.PieceHold `json:"piece_holds,omitempty"`
	StartBuildWait  *BuildWait           `json:"start_build_wait,omitempty"`
}

type JobLinks [3][sha256.Size]byte

func References(j *PagedJob, supersedes string) JobLinks {
	var dependency string
	if j.Spec.After != nil {
		dependency = j.Spec.After.Job
	}
	return JobLinks{sha256.Sum256([]byte(j.Parent)), sha256.Sum256([]byte(dependency)), sha256.Sum256([]byte(supersedes))}
}

func PutLinks(b *paged.Batch, row int64, links JobLinks) error {
	var raw [3 * sha256.Size]byte
	for i, digest := range links {
		copy(raw[i*sha256.Size:], digest[:])
	}
	return b.Put(JobLinksKey(row), 0, int64(len(raw)), bytes.NewReader(raw[:]))
}

func PutJobFacts(b *paged.Batch, row int64, links JobLinks, w JobWaitFields) error {
	raw, err := json.Marshal(w)
	if err != nil {
		return err
	}
	if err := b.Put(JobWaitKey(row), 0, int64(len(raw)), bytes.NewReader(raw)); err != nil {
		return err
	}
	return PutLinks(b, row, links)
}
