package core

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func linkDigest(id string) string {
	digest := sha256.Sum256([]byte(id))
	return string(digest[:])
}

func readLinks(v *paged.View, row int64) (store.JobLinks, error) {
	var raw bytes.Buffer
	if err := v.Copy(store.JobLinksKey(row), &raw); err != nil {
		return store.JobLinks{}, err
	}
	var links store.JobLinks
	if raw.Len() != len(links)*sha256.Size {
		return links, paged.ErrCorrupt
	}
	for i := range links {
		copy(links[i][:], raw.Next(sha256.Size))
	}
	return links, nil
}

func liveReferences(v *paged.View) (jobNames, error) {
	named := jobNames{}
	var delivery deliveryIndex
	err := store.LookupRows(v, store.Jobs, "live", int64(1), func(row int64) error {
		links, err := readLinks(v, row)
		if errors.Is(err, paged.ErrMissing) {
			// Read the serving control and its immutable spec for rows
			// written before compact references existed.
			id, err := deliveryColumn(v, store.Jobs, row, "id")
			if err != nil {
				return err
			}
			j, err := loadControl(v, id)
			if err != nil {
				return err
			}
			spec, err := delivery.report(v, j)
			if err != nil {
				return err
			}
			links = store.References((*store.PagedJob)(j), spec.Spec.Supersedes)
		} else if err != nil {
			return err
		}
		for _, id := range links {
			named[string(id[:])] = true
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return named, nil
}

type uncertainExpiry struct{ reason string }

func (u uncertainExpiry) Error() string { return u.reason }

// The old paged pruner removed an attempt's slots and then its row before
// touching the oldest ledger entry. For a native job, a surviving creation
// entry plus every granted identity rules out those missing prefixes. An
// imported counter alone gives no evidence about the seed's attempt set.
func expiryHistory(v *paged.View, j *pagedJob, row int64, attempts map[int]bool) error {
	seedOwner := store.Column(store.Jobs, row, "data").Seq
	if j.SpecRef == seedOwner {
		key := store.SeedExpiryKey()
		marker, err := v.Seek(key)
		if err != nil && err != io.EOF {
			return err
		}
		if marker.Key == key {
			// This projection was built with atomic expiry. No live
			// record has been exposed to the destructive paged pruner.
			return nil
		}
		var evidence retentionWitness
		err = readJSON(v, historyEvidenceKey(j.ID), &evidence)
		if err == nil {
			if evidence.ID != j.ID || evidence.Row != row {
				return uncertainExpiry{"conversion evidence refers to a different job row"}
			}
			return nil
		}
		if !errors.Is(err, paged.ErrMissing) {
			return err
		}
		return uncertainExpiry{"missing verified conversion attempt and ledger baseline"}
	}
	high := max(j.Attempt, j.LastGranted)
	if high != len(attempts) {
		return uncertainExpiry{fmt.Sprintf("missing grant identities: found %d, expected %d", len(attempts), high)}
	}
	for number := range attempts {
		if number < 1 || number > high {
			return uncertainExpiry{fmt.Sprintf("unexpected grant identity %d", number)}
		}
	}
	return nativeCreationHistory(v, j, row)
}

func nativeCreationHistory(v *paged.View, j *pagedJob, row int64) error {
	if j.SpecRef == 0 {
		origin := store.JobLinksKey(row)
		marker, err := v.Seek(origin)
		if err != nil && err != io.EOF {
			return err
		}
		if marker.Key != origin {
			return uncertainExpiry{"missing native creation or verified conversion evidence"}
		}
	}
	return creationHistory(v, j)
}

func creationHistory(v *paged.View, j *pagedJob) error {
	first, err := firstRow(v, store.Ledger, "job", j.ID)
	if err != nil {
		return err
	}
	if first == 0 {
		return uncertainExpiry{"missing creation ledger entry"}
	}
	var entry contract.LedgerEntry
	if err := readJSON(v, store.Column(store.Ledger, first, "data"), &entry); err != nil {
		return err
	}
	if !entry.At.Equal(j.Queued) || entry.Kind != "state" {
		return uncertainExpiry{"missing creation ledger prefix"}
	}
	return nil
}

// compareConversionHistory is used by the isolated reader audit. The
// conversion checksum proves the starting rows, while the surviving
// high-water and exact grant identities establish the post-seed suffix.
func compareConversionHistory(v *paged.View, j *pagedJob, attempts map[int]bool, baseline store.JobHistory) error {
	for _, id := range baseline.Attempts {
		if _, err := store.PagedData(v, store.Attempts, id); err != nil {
			return fmt.Errorf("missing conversion attempt %q: %w", id, err)
		}
	}
	high := max(j.Attempt, j.LastGranted)
	if high < baseline.AttemptHigh || j.Revision < baseline.Revision {
		return uncertainExpiry{"current job predates the conversion evidence"}
	}
	later := 0
	for number := range attempts {
		if number > high {
			return uncertainExpiry{fmt.Sprintf("grant %d exceeds current counter %d", number, high)}
		}
		if number > baseline.AttemptHigh {
			later++
		}
	}
	if later != high-baseline.AttemptHigh {
		return uncertainExpiry{fmt.Sprintf("missing later grants: found %d after %d, expected %d", later, baseline.AttemptHigh, high-baseline.AttemptHigh)}
	}
	for row, digest := range baseline.Ledger {
		key := store.Column(store.Ledger, row, "data")
		record, err := v.Seek(key)
		if err != nil && err != io.EOF {
			return err
		}
		if record.Key != key || record.Digest != digest {
			return uncertainExpiry{fmt.Sprintf("missing or changed conversion ledger row %d", row)}
		}
		job, err := deliveryColumn(v, store.Ledger, row, "job")
		if err != nil || job != j.ID {
			return uncertainExpiry{fmt.Sprintf("unconfirmed ownership of conversion ledger row %d", row)}
		}
	}
	if len(baseline.Ledger) == 0 && j.Revision != baseline.Revision {
		return uncertainExpiry{"conversion ledger was empty and the first post-conversion entry is unproven"}
	}
	return nil
}
