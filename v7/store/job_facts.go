package store

import (
	"bytes"
	"crypto/sha256"

	"mycelium/v7/internal/paged"
)

// JobReferences is reserved in the maintenance namespace.
const JobReferences = 8

func JobLinksKey(row int64) paged.Key {
	return paged.Key{Space: paged.Maintenance, Owner: JobReferences, Seq: uint64(row)}
}

// SeedExpiryKey records that the seed was converted by a release that
// publishes only atomic family expiry.
func SeedExpiryKey() paged.Key { return JobLinksKey(0) }

type JobLinks [3][sha256.Size]byte

func References(j *PagedJob, supersedes string) JobLinks {
	// Resident recipes cannot supersede a job. Use that reference slot
	// to keep their pipeline alive through the last resident release.
	if j.Pipeline != nil && j.Pipeline.Launch != nil {
		supersedes = j.Pipeline.Pipeline
	}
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
