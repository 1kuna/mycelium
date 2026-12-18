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
// The conversion sets SpecRef to the source row's key. Pre-upgrade native
// inline jobs have no spec reference and may lack a compact links record.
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
	if pipelineTask(&j.Job) {
		if len(attempts) != 0 || j.Attempt != len(j.Pipeline.Attempts) {
			return uncertainExpiry{"logical task lease history disagrees"}
		}
		return nativeExpiryHistory(v, j, row)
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
	return nativeExpiryHistory(v, j, row)
}

func nativeExpiryHistory(v *paged.View, j *pagedJob, row int64) error {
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
	if !entry.At.Equal(j.Queued) || entry.Kind != "state" || entry.Attempt != 0 {
		return uncertainExpiry{"missing creation ledger prefix"}
	}
	if entry.State == string(contract.StateQueued) {
		return nil
	}
	// The current native writer can collapse creation and a terminal
	// transition into one entry. Its atomic creation marker proves the
	// entry only when it matches that terminal state and decision time.
	if j.FinishedAt != nil && j.FinishedAt.Equal(j.Queued) && entry.State == string(j.State) {
		if _, err := readLinks(v, row); !errors.Is(err, paged.ErrMissing) {
			return err
		}
	}
	return uncertainExpiry{"missing creation ledger prefix"}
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
