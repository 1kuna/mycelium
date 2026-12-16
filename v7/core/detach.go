package core

import (
	"context"
	"errors"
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
	row     int64 // encoded in the cursor key
	binding int64 // used only in the detaching transaction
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
	active, err := hasJobFacts(s.v)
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

var jobSpaces = []paged.Space{paged.Family, paged.Piece, paged.History, paged.JobSpec, paged.Manifest, paged.Output, paged.Name, paged.Checkpoint, paged.Dependency, paged.Shadow, paged.SharedInput, paged.Mapping, paged.Source, paged.Declaration, paged.Pause, paged.Target, paged.LaunchFiles}

func detachRecord(v *paged.View, j *pagedJob, row int64) (detachedJob, error) {
	d := detachedJob{ID: j.ID, row: row, Ranges: payloadRanges(j, 0)}
	owner := store.Column(store.Jobs, row, "data").Seq
	// Row-based keys remain reserved by the cursor. Delivery rows have a separate
	// allocator and lifetime, even if their row number happens to match.
	for _, space := range jobSpaces {
		d.Ranges = append(d.Ranges, paged.Key{Space: space, Owner: owner})
	}
	var err error
	d.binding, err = submissionRow(v, j)
	return d, err
}

// Resolve and compare the entire key on the pinned base. In the decision
// only the verified row number is needed, even for multi-page project IDs.
func submissionRow(v *paged.View, j *pagedJob) (int64, error) {
	if j.Spec.SubmissionKey == "" {
		return 0, nil
	}
	project := j.Spec.Project
	if j.ProjectRef != 0 {
		if err := readJSON(v, store.ProjectKey(j.ProjectRef, true), &project); err != nil {
			return 0, err
		}
	}
	key, err := store.PagedData(v, store.Submissions, store.SubmissionID(project, j.Spec.SubmissionKey))
	if errors.Is(err, paged.ErrMissing) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	var sub struct{ Job string }
	if err := readJSON(v, key, &sub); err != nil {
		return 0, err
	}
	if sub.Job != j.ID {
		return 0, nil
	}
	return store.RowNumber(key), nil
}

func hasJobFacts(v *paged.View) (bool, error) {
	key := store.JobLinksKey(0)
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
		if active, err := hasJobFacts(v); err != nil {
			return err
		} else if !active {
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
	c.Ordinal++
	return false, retireRow(t, d)
}

func retireRow(t *store.PagedTx, d detachedJob) error {
	if err := t.Batch().Delete(store.JobWaitKey(d.row)); err != nil {
		return err
	}
	if err := t.Batch().Delete(store.JobLinksKey(d.row)); err != nil {
		return err
	}
	if d.binding != 0 {
		if err := t.PruneRow(store.Submissions, d.binding); err != nil {
			return err
		}
	}
	if err := putJSON(t.Batch(), store.DetachedJob(d.row), d); err != nil {
		return err
	}
	return t.PruneRow(store.Jobs, d.row)
}
