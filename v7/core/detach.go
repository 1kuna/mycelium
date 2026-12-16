package core

import (
	"context"
	"io"
	"slices"
	"time"

	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// Each detached job owns one durable cursor. The first remaining key of
// each range is its offset. Losing a reply, leader or in-memory scan never
// requires loading a value already removed by an earlier decision.
type detachedJob struct {
	ID      string
	Ranges  []paged.Key
	row     int64  // encoded in the cursor key
	binding string // used only in the detaching transaction
}

// Each immutable payload belongs to a row or to the decision that
// created it. Record the entire prefix, including companion indexes,
// when publishing its owner. Seed rows and older publications use the
// same registry when converted to a detached record.
type payloadGroup struct {
	owner  uint64
	spaces []paged.Space
}

func jobPayloads(j *pagedJob) []payloadGroup {
	groups := []payloadGroup{
		{j.PauseRef, []paged.Space{paged.Pause}},
		{j.OutputRef, []paged.Space{paged.Output, paged.Name}},
		{j.CheckpointRef, []paged.Space{paged.Checkpoint, paged.LaunchFiles}},
	}
	if j.Parent == "" {
		groups = append(groups,
			payloadGroup{j.SpecRef, []paged.Space{paged.JobSpec, paged.Manifest, paged.SharedInput, paged.Shadow, paged.Mapping, paged.Source, paged.Declaration, paged.LaunchFiles}},
			payloadGroup{j.DependencyRef, []paged.Space{paged.Dependency, paged.LaunchFiles}},
			payloadGroup{j.FamilyRef, []paged.Space{paged.Family}},
			payloadGroup{j.ProjectRef, []paged.Space{paged.Target}},
			payloadGroup{j.TargetRef, []paged.Space{paged.Target}})
	}
	return groups
}

func payloadRanges(j *pagedJob, sequence uint64) []paged.Key {
	var keys []paged.Key
	for _, group := range jobPayloads(j) {
		if group.owner == 0 || group.owner >= 1<<63 || sequence != 0 && sequence != group.owner {
			continue
		}
		for _, space := range group.spaces {
			key := paged.Key{Space: space, Owner: group.owner}
			if !slices.Contains(keys, key) {
				keys = append(keys, key)
			}
		}
	}
	return keys
}

// Keep the old owners too, so overwriting a checkpoint or resuming a
// pause cannot orphan its bytes. Each publication writes at most one
// small record per affected job, independently of dictionary size.
func (s *jobStep) recordPayloads(j *pagedJob) error {
	seq := s.f.Sequence + 1
	ranges := payloadRanges(j, seq)
	if len(ranges) == 0 {
		return nil
	}
	active, err := detachedExpiryActive(s.v)
	if err != nil || !active {
		return err
	}
	key, err := store.PagedData(s.v, store.Jobs, j.ID)
	if err != nil {
		return err
	}
	prefix := maintenanceKey(jobAssets, uint64(store.RowNumber(key)))
	prefix.Ordinal = seq
	return putJSON(s.tx.Batch(), prefix, ranges)
}

func detachRecord(v *paged.View, j *pagedJob, row int64) (detachedJob, error) {
	d := detachedJob{ID: j.ID, row: row, Ranges: payloadRanges(j, 0)}
	owner := store.Column(store.Jobs, row, "data").Seq
	// Row-based keys remain reserved by the cursor, including a seed
	// already missing its immutable spec. Delivery rows have a separate
	// allocator and lifetime, even if their row number happens to match.
	for _, space := range []paged.Space{paged.Piece, paged.History, paged.JobSpec, paged.Manifest, paged.Output, paged.Name, paged.Checkpoint, paged.Dependency, paged.Shadow, paged.SharedInput, paged.Mapping, paged.Source, paged.Declaration, paged.Pause, paged.Target, paged.LaunchFiles} {
		d.Ranges = append(d.Ranges, paged.Key{Space: space, Owner: owner})
	}
	if j.Spec.SubmissionKey != "" {
		project := j.Spec.Project
		if j.ProjectRef != 0 {
			if err := readJSON(v, store.ProjectKey(j.ProjectRef, true), &project); err != nil {
				return d, err
			}
		}
		key := store.SubmissionID(project, j.Spec.SubmissionKey)
		var sub store.Submission
		found, err := pagedRow(v, store.Submissions, key, &sub)
		if err != nil {
			return d, err
		}
		if found && sub.Job == j.ID {
			d.binding = key
		}
	}
	return d, nil
}

func detachedExpiryActive(v *paged.View) (bool, error) {
	key := maintenanceKey(detachedExpiryVersion, 0)
	found, err := v.Seek(key)
	if err == io.EOF {
		return false, nil
	}
	return found.Key == key, err
}

func (a *adminCommand) prepareDetach(ctx context.Context, e *executor, base paged.Root) error {
	return e.data.ReadControl(ctx, func(v *paged.View) error {
		if v.Root() != base {
			return paged.ErrBase
		}
		var cursor paged.Key
		if err := readJSON(v, maintenanceKey(detachedExpiryVersion, 0), &cursor); err != nil {
			return err
		}
		if cursor != (paged.Key{}) {
			return paged.ErrBase
		}
		x := &jobExpiry{}
		a.value = x
		key := store.DetachedJob(0)
		first, err := v.Seek(key)
		if err != nil && err != io.EOF {
			return err
		}
		if err == nil && first.Space == key.Space && first.Owner == key.Owner {
			d := &detachedJob{row: int64(first.Seq)}
			if err := readJSON(v, first.Key, d); err != nil {
				return err
			}
			x.jobs = []expiringJob{{row: d.row, detached: d}}
			x.next = max(1, a.event.Ordinal)
			return nil
		}
		var named jobNames
		names := func() (jobNames, error) {
			if named != nil {
				return named, nil
			}
			var err error
			named, err = liveReferences(v)
			return named, err
		}
		cutoff := time.Unix(0, a.event.Cutoff)
		x.next, err = scanRows(v, store.Jobs, a.event.Ordinal, func(n int64) (bool, error) {
			j, ok, err := eligibleRow(v, n, cutoff, names, "", true)
			if err != nil || !ok {
				return false, err
			}
			parent, err := detachRecord(v, j, n)
			if err != nil {
				return false, err
			}
			family := []detachedJob{parent}
			// A parent and every piece disappear together. A late release or
			// deletion acknowledgement on any piece protects the entire family.
			for _, id := range j.Children {
				data, err := store.PagedData(v, store.Jobs, id)
				if err != nil {
					return false, err
				}
				row := store.RowNumber(data)
				child, ok, err := eligibleRow(v, row, cutoff, names, j.ID, true)
				if err != nil || !ok {
					return false, err
				}
				if child.Parent != j.ID {
					return false, paged.ErrCorrupt
				}
				piece, err := detachRecord(v, child, row)
				if err != nil {
					return false, err
				}
				family = append(family, piece)
			}
			x.family = family
			return true, nil
		})
		return err
	})
}

func (a *adminCommand) detach(v *paged.View, t *store.PagedTx, c *paged.Cursor, r *pruneResult, finish func() (bool, error)) (bool, error) {
	x := a.value.(*jobExpiry)
	if len(x.jobs) > 0 {
		return a.pruneJobs(v, t, c, r, finish)
	}
	if c.Ordinal == uint64(len(x.family)) {
		r.Next = x.next
		return finish()
	}
	d := x.family[c.Ordinal]
	if d.binding != "" {
		if err := t.Expire(store.Submissions, d.binding); err != nil {
			return false, err
		}
	}
	if err := putJSON(t.Batch(), store.DetachedJob(d.row), d); err != nil {
		return false, err
	}
	ref := maintenanceKey(jobReferences, uint64(d.row))
	found, err := v.Seek(ref)
	if err != nil && err != io.EOF {
		return false, err
	}
	if found.Key == ref {
		if err := t.Batch().Delete(ref); err != nil {
			return false, err
		}
	}
	c.Ordinal++
	return false, t.PruneRow(store.Jobs, d.row)
}
