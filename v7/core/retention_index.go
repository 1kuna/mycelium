package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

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

type activationRow struct {
	id       string
	children []string
	row      int64
	links    store.JobLinks

	assets []paged.Key
}

// Legacy prune could commit between individual payload removals. Never infer
// that a damaged historical attempt authorizes deleting today's job.
type partialRecords []string

func (ids partialRecords) Error() string {
	return fmt.Sprintf("queue: activation refused, legacy_partial=%d jobs=%s", len(ids), strings.Join(ids[:min(5, len(ids))], ", "))
}

type activation struct {
	live, finished, attempts int
	rows                     []activationRow
}

// Validate the complete candidate index before writing its first key.
// A reference may point forward in row order. The empty link is the
// representation of an absent optional reference.
func (x *activation) checkReferences(attempts map[string]int, partial jobNames) {
	empty := sha256.Sum256(nil)
	jobs := make(map[[sha256.Size]byte]bool, len(x.rows))
	parents := map[string][sha256.Size]byte{}
	for _, job := range x.rows {
		digest := sha256.Sum256([]byte(job.id))
		jobs[digest] = true
		for _, child := range job.children {
			if _, exists := parents[child]; exists {
				partial[job.id] = true
			}
			parents[child] = digest
		}
	}
	for _, job := range x.rows {
		for _, target := range job.links {
			if target != empty && !jobs[target] {
				partial[job.id] = true
			}
		}
		for _, child := range job.children {
			if !jobs[sha256.Sum256([]byte(child))] {
				partial[job.id] = true
			}
		}
		parent, listed := parents[job.id]
		if listed && parent != job.links[0] || !listed && job.links[0] != empty {
			partial[job.id] = true
		}
	}
	for id := range attempts {
		if !jobs[sha256.Sum256([]byte(id))] {
			partial[id] = true
		}
	}
}

func (a *adminCommand) prepareReferences(ctx context.Context, e *executor, base paged.Root) error {
	x := new(activation)
	a.value = x
	return e.data.ReadActivation(ctx, func(v *paged.View) error {
		if v.Root() != base {
			return paged.ErrBase
		}
		if active, err := hasJobFacts(v); err != nil || active {
			return err
		}
		return x.scan(v)
	})
}

func (x *activation) scan(v *paged.View) error {
	partial := map[string]bool{}
	counts := map[string]int{}
	err := planRows(v, store.Attempts, func(v *paged.View, row int64) error {
		a, err := attemptRow(v, row)
		if err != nil {
			return err
		}
		counts[a.Ref.Job]++
		x.attempts++
		if a.KeptRef != 0 {
			for _, slot := range []uint64{1, 3} {
				key := paged.Key{Space: paged.Attempt, Owner: a.KeptRef, Seq: slot}
				found, err := v.Seek(key)
				if err != nil && err != io.EOF {
					return err
				}
				if found.Key != key {
					partial[a.Ref.Job] = true
				}
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	err = planRows(v, store.Jobs, func(v *paged.View, row int64) error {
		key, err := store.LiveJobData(v, row)
		if err != nil {
			return err
		}
		var j pagedJob
		if err := readJSON(v, key, &j); err != nil {
			return err
		}
		if j.State.Terminal() {
			x.finished++
		} else {
			x.live++
		}
		if j.Spec.SubmissionKey != "" && j.Parent == "" {
			binding, err := submissionRow(v, &j)
			if err != nil && !errors.Is(err, paged.ErrMissing) {
				return err
			}
			if binding == 0 {
				partial[j.ID] = true
			}
		}
		if max(j.Attempt, j.LastGranted) > counts[j.ID] {
			partial[j.ID] = true
		}
		// Deleting slot 1 exposes the original column. A native inline
		// job has no seed slots or embedded file dictionaries.
		if j.SpecRef == 0 {
			worker := paged.Key{Space: paged.JobSpec, Owner: store.Column(store.Jobs, row, "data").Seq, Seq: 2}
			found, err := v.Seek(worker)
			if err != nil && err != io.EOF {
				return err
			}
			if found.Key == worker || len(j.Outputs) > 0 || len(j.Spec.Files) > 0 || len(j.Spec.SharedInputs) > 0 {
				partial[j.ID] = true
				return nil
			}
		}
		links, err := originalLinks(v, &j)
		if errors.Is(err, paged.ErrMissing) {
			partial[j.ID] = true
			return nil
		}
		if err != nil {
			return err
		}
		x.rows = append(x.rows, activationRow{id: j.ID, children: j.Children, row: row, assets: payloadRanges(&j, 0), links: links})
		return nil
	})
	if err != nil {
		return err
	}
	x.checkReferences(counts, partial)
	if len(partial) > 0 {
		ids := make(partialRecords, 0, len(partial))
		for id := range partial {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		return ids
	}
	return nil
}

// Old prune erased these ranges from their lowest key up. The immutable
// imported record is the inventory until its own removal at the very end.
func checkRange(v *paged.View, space paged.Space, owner uint64, want int) error {
	if owner < 1<<63 || want == 0 {
		return nil
	}
	for r, err := v.Seek(paged.Key{Space: space, Owner: owner}); want > 0; r, err = v.Next(r.Key) {
		if err != nil && err != io.EOF {
			return err
		}
		if err == io.EOF || r.Space != space || r.Owner != owner {
			return paged.ErrMissing
		}
		want--
	}
	return nil
}

// Only the exclusive upgrade reads immutable source inventories.
func originalLinks(v *paged.View, j *pagedJob) (store.JobLinks, error) {
	type specFields struct {
		Files        map[string]json.RawMessage
		SharedInputs map[string]struct{ SHA256, NAS string } `json:"shared_inputs"`
		Supersedes   string                                  `json:"supersedes"`
	}
	var err error
	var source struct {
		Outputs    map[string]json.RawMessage
		Checkpoint struct {
			Files  map[string]json.RawMessage
			Marker json.RawMessage
		}
		Dependency struct{ Files map[string]json.RawMessage }
		Spec       specFields `json:"spec"`
	}
	source.Spec.Supersedes = j.Spec.Supersedes
	if j.SpecRef != 0 {
		k := paged.Key{Space: paged.JobSpec, Owner: j.SpecRef}
		if j.SpecRef >= 1<<63 {
			err = readJSON(v, k, &source)
			if err == nil {
				k.Seq = 2
				r, e := v.Seek(k)
				if e != nil && e != io.EOF {
					err = e
				} else if r.Key != k {
					err = paged.ErrMissing
				}
			}
			if err == nil && j.ManifestRef == 0 {
				n := len(source.Spec.Files)
				for _, shared := range source.Spec.SharedInputs {
					if shared.NAS == "" && shared.SHA256 != "" {
						n++
					}
				}
				err = checkRange(v, paged.Manifest, j.SpecRef, n)
			}
			if err == nil {
				err = checkRange(v, paged.Output, j.OutputRef, len(source.Outputs))
			}
			if err == nil {
				err = checkRange(v, paged.Dependency, j.DependencyRef, len(source.Dependency.Files))
			}
			if err == nil {
				n := len(source.Checkpoint.Files)
				if len(source.Checkpoint.Marker) > 0 {
					n++
				}
				err = checkRange(v, paged.Checkpoint, j.CheckpointRef, n)
			}
		} else {
			err = readJSON(v, k, &source.Spec)
		}
	}
	return store.References((*store.PagedJob)(j), source.Spec.Supersedes), err
}

func (a *adminCommand) indexReferences(t *store.PagedTx, c *paged.Cursor, r *pruneResult, finish func() (bool, error)) (bool, error) {
	x := a.value.(*activation)
	b := t.Batch()
	r.Removed = 0
	if c.Ordinal < uint64(len(x.rows)) {
		entry := x.rows[c.Ordinal]
		if err := store.PutLinks(b, entry.row, entry.links); err != nil {
			return false, err
		}
		if len(entry.assets) > 0 {
			if err := putJSON(b, maintenanceKey(jobAssets, uint64(entry.row)), entry.assets); err != nil {
				return false, err
			}
		}
		c.Ordinal++
		return false, nil
	}
	if err := b.Put(store.JobLinksKey(0), 0, 1, strings.NewReader("1")); err != nil {
		return false, err
	}
	return finish()
}
