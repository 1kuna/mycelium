package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"

	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// Links are immutable for the life of the job. Even an unbounded historical
// ID costs one digest. Only the live index decides whether they protect it.
type jobLinks [3][sha256.Size]byte

func references(j *pagedJob, supersedes string) jobLinks {
	var dependency string
	if j.Spec.After != nil {
		dependency = j.Spec.After.Job
	}
	return jobLinks{sha256.Sum256([]byte(j.Parent)), sha256.Sum256([]byte(dependency)), sha256.Sum256([]byte(supersedes))}
}

func linkDigest(id string) string {
	digest := sha256.Sum256([]byte(id))
	return string(digest[:])
}

func putLinks(b *paged.Batch, row int64, links jobLinks) error {
	var raw [3 * sha256.Size]byte
	for i, digest := range links {
		copy(raw[i*sha256.Size:], digest[:])
	}
	return b.Put(maintenanceKey(jobReferences, uint64(row)), 0, int64(len(raw)), bytes.NewReader(raw[:]))
}

func readLinks(v *paged.View, row int64) (jobLinks, error) {
	var raw bytes.Buffer
	if err := v.Copy(maintenanceKey(jobReferences, uint64(row)), &raw); err != nil {
		return jobLinks{}, err
	}
	var links jobLinks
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
	err := store.LookupRows(v, store.Jobs, "live", int64(1), func(row int64) error {
		links, err := readLinks(v, row)
		if err != nil {
			return err
		}
		for _, id := range links {
			named[string(id[:])] = true
		}
		return nil
	})
	return named, err
}

// Upgrade the existing live set in bounded decisions. The first cursor
// activates dual writes in job creation, so a new row behind the cursor
// is covered too. A zero cursor is the durable completion fence.
type referenceBatch struct {
	after   paged.Key
	entries []referenceEntry
	done    bool
}

type referenceEntry struct {
	id    string
	row   int64
	links jobLinks
}

func (x *referenceBatch) load(v *paged.View, j *pagedJob) (jobLinks, error) {
	// A superseded proposal may have read large imported sources. Links
	// are immutable by job ID. Recheck membership and row at the new root.
	if x != nil {
		for _, entry := range x.entries {
			if entry.id == j.ID {
				return entry.links, nil
			}
		}
	}
	if j.SpecRef == 0 {
		return references(j, j.Spec.Supersedes), nil
	}
	type header struct {
		Supersedes string `json:"supersedes"`
	}
	key := paged.Key{Space: paged.JobSpec, Owner: j.SpecRef}
	var spec header
	if j.SpecRef >= 1<<63 {
		key.Seq = 2
		var source struct {
			Spec header `json:"spec"`
		}
		if err := readJSON(v, key, &source); err != nil {
			return jobLinks{}, err
		}
		spec = source.Spec
	} else if err := readJSON(v, key, &spec); err != nil {
		return jobLinks{}, err
	}
	return references(j, spec.Supersedes), nil
}

func (a *adminCommand) prepareReferences(ctx context.Context, e *executor, base paged.Root) error {
	prepared, _ := ctx.Value(proposalKey{}).(proposal)
	previous, _ := prepared.value.(*referenceBatch)
	x := new(referenceBatch)
	a.value = x
	return e.data.ReadControl(ctx, func(v *paged.View) error {
		if v.Root() != base {
			return paged.ErrBase
		}
		err := readJSON(v, maintenanceKey(detachedExpiryVersion, 0), &x.after)
		if err == nil && x.after == (paged.Key{}) {
			x.done = true
			return nil
		}
		if err != nil && !errors.Is(err, paged.ErrMissing) {
			return err
		}
		for range pruneDecision {
			next, data, err := store.NextLiveJob(v, x.after)
			if err == io.EOF {
				x.after = paged.Key{}
				break
			}
			if err != nil {
				return err
			}
			x.after = next
			if data == (paged.Key{}) {
				continue
			}
			var j pagedJob
			if err := readJSON(v, data, &j); err != nil {
				return err
			}
			links, err := previous.load(v, &j)
			if err != nil {
				return err
			}
			x.entries = append(x.entries, referenceEntry{id: j.ID, row: int64(next.Ordinal ^ (1 << 63)), links: links})
		}
		return nil
	})
}

func (a *adminCommand) indexReferences(t *store.PagedTx, c *paged.Cursor, r *pruneResult, finish func() (bool, error)) (bool, error) {
	x := a.value.(*referenceBatch)
	if x.done {
		return finish()
	}
	if c.Ordinal < uint64(len(x.entries)) {
		entry := x.entries[c.Ordinal]
		c.Ordinal++
		return false, putLinks(t.Batch(), entry.row, entry.links)
	}
	if err := putJSON(t.Batch(), maintenanceKey(detachedExpiryVersion, 0), x.after); err != nil {
		return false, err
	}
	if x.after != (paged.Key{}) {
		r.Next = 1
	}
	return finish()
}
