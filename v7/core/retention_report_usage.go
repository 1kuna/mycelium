package core

import (
	"errors"
	"io"
	"log"
	"math"

	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func reportProjectionUsage(v *paged.View) error {
	root := v.Root()
	remaining := paged.Usage{Keys: root.Count, ValueBytes: root.Bytes}
	printUsage := func(kind string, values, aliases paged.Usage) {
		log.Printf("queue retention report: root=%x phase=projection kind=%s keys=%d referenced_value_bytes=%d lookup_keys=%d lookup_referenced_bytes=%d packed_entry_bytes=%d",
			root.Digest, kind, values.Keys, values.ValueBytes, aliases.Keys, aliases.ValueBytes, values.EntryBytes()+aliases.EntryBytes())
		remaining.Keys -= values.Keys + aliases.Keys
		remaining.ValueBytes -= values.ValueBytes + aliases.ValueBytes
	}
	if err := store.ProjectionTableUsage(v, func(table string, cells, indexes paged.Usage) {
		printUsage(table, cells, indexes)
	}); err != nil {
		return err
	}
	for _, kind := range []struct {
		name   string
		spaces []paged.Space
	}{
		{"events", []paged.Space{paged.Event}},
		{"attempt_payloads", []paged.Space{paged.Attempt}},
		{"log_payloads", []paged.Space{paged.Log}},
		{"manifests", []paged.Space{paged.Manifest, paged.SharedInput, paged.LaunchFiles, paged.Shadow}},
		{"job_specs", []paged.Space{paged.JobSpec}},
		{"outputs_and_checkpoints", []paged.Space{paged.Output, paged.Checkpoint}},
	} {
		var usage paged.Usage
		for _, space := range kind.spaces {
			n, err := v.PrefixUsage(space, 0, math.MaxUint64)
			if err != nil {
				return err
			}
			usage.Add(n)
		}
		printUsage(kind.name, usage, paged.Usage{})
	}
	if remaining.Keys < 0 || remaining.ValueBytes < 0 {
		return paged.ErrCorrupt
	}
	printUsage("other", remaining, paged.Usage{})
	unique, err := v.UniquePayloadBytes()
	if err != nil {
		return err
	}
	log.Printf("queue retention report: root=%x phase=projection scope=pinned_root keys=%d referenced_bytes=%d unique_payload_bytes=%d packed_entry_bytes=%d",
		root.Digest, root.Count, root.Bytes, unique, (paged.Usage{Keys: root.Count}).EntryBytes())

	size, allocated, free, err := v.PageUsage()
	if err != nil {
		return err
	}
	// The free list is a current database-wide sample, independent of the
	// logical pin. Neither aliases nor old generations can be apportioned
	// to physical SQLite pages by the logical directory.
	log.Printf("queue retention report: root=%x phase=projection scope=sqlite_current page_size=%d allocated_pages=%d allocated_bytes=%d free_pages=%d free_bytes=%d used_bytes=%d",
		root.Digest, size, allocated, size*allocated, free, size*free, size*(allocated-free))
	return nil
}

type familyUsage struct {
	rowBytes, indexBytes, ownedPayloadBytes int64
}

// Estimate existing bytes removed by detachment and its cleanup. Count
// packed directory entries for every key, and do not count lookup aliases
// as payload. Values shared through other aliases can still be counted
// more than once or survive cleanup, so these are logical bytes.
func expiryFamilyUsage(v *paged.View, image *retentionControl, x *jobExpiry) (familyUsage, error) {
	var usage familyUsage
	payloadKeys := make(map[paged.Key]bool)
	prefixes := make(map[paged.Key]bool)
	row := func(table string, n int64) error {
		if n == 0 {
			return nil
		}
		cells, indexes, err := store.ProjectionRowUsage(v, table, n)
		usage.rowBytes += cells.ValueBytes
		usage.indexBytes += cells.EntryBytes() + indexes.EntryBytes()
		return err
	}
	if err := row(store.Submissions, x.root.binding); err != nil {
		return usage, err
	}
	if err := row(store.CompletionDeliveries, x.root.completion); err != nil {
		return usage, err
	}
	for _, n := range x.family {
		j := image.jobs[n].job
		if err := row(store.Jobs, n); err != nil {
			return usage, err
		}
		d := detachedJob{row: n, Ranges: payloadRanges(j, 0)}
		d.addRowRanges()
		for _, k := range d.Ranges {
			prefixes[k] = true
		}
		payloadKeys[historyEvidenceKey(j.ID)] = true
		payloadKeys[store.JobLinksKey(n)] = true
		prefix := maintenanceKey(jobAssets, uint64(n))
		r, err := v.Seek(prefix)
		for err == nil && r.Space == prefix.Space && r.Owner == prefix.Owner && r.Seq == prefix.Seq {
			payloadKeys[r.Key] = true
			var owned []paged.Key
			if err := readJSON(v, r.Key, &owned); err != nil {
				return usage, err
			}
			for _, k := range owned {
				prefixes[paged.Key{Space: k.Space, Owner: k.Owner}] = true
			}
			r, err = v.Next(r.Key)
		}
		if err != nil && err != io.EOF {
			return usage, err
		}
		for _, table := range []string{store.Attempts, store.Logs, store.Ledger} {
			if err := store.LookupRows(v, table, "job", j.ID, func(related int64) error {
				if err := row(table, related); err != nil {
					return err
				}
				switch table {
				case store.Attempts:
					a, err := attemptRow(v, related)
					if err != nil {
						return err
					}
					prefixes[paged.Key{Space: paged.Attempt, Owner: store.Column(store.Attempts, related, "data").Seq}] = true
					if a.KeptFiles != 0 {
						prefixes[paged.Key{Space: paged.Attempt, Owner: a.KeptFiles}] = true
					}
					id, err := deliveryColumn(v, store.Attempts, related, "id")
					if err != nil {
						return err
					}
					for _, k := range attemptCleanupKeys(id) {
						payloadKeys[k] = true
					}
					receipt, err := store.PagedData(v, "receipts", completePrefix+id)
					if errors.Is(err, paged.ErrMissing) {
						return nil
					}
					if err != nil {
						return err
					}
					return row("receipts", store.RowNumber(receipt))
				case store.Ledger:
					ref, err := ledgerPause(v, related)
					if err == nil && ref != 0 && ref < 1<<63 {
						payloadKeys[paged.Key{Space: paged.Pause, Owner: ref}] = true
					}
					return err
				}
				return nil
			}); err != nil {
				return usage, err
			}
		}
	}
	for key := range payloadKeys {
		if prefixes[paged.Key{Space: key.Space, Owner: key.Owner}] {
			continue
		}
		record, err := v.Seek(key)
		if err != nil && err != io.EOF {
			return usage, err
		}
		if record.Key == key {
			usage.ownedPayloadBytes += record.Size
			usage.indexBytes += (paged.Usage{Keys: 1}).EntryBytes()
		}
	}
	for key := range prefixes {
		n, err := v.PrefixUsage(key.Space, key.Owner, key.Owner)
		if err != nil {
			return usage, err
		}
		usage.ownedPayloadBytes += n.ValueBytes
		usage.indexBytes += n.EntryBytes()
	}
	return usage, nil
}
