package core

import (
	"context"
	"io"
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

func (d *detachedJob) own(owner uint64, spaces ...paged.Space) {
	if owner == 0 {
		return
	}
	for _, space := range spaces {
		d.Ranges = append(d.Ranges, paged.Key{Space: space, Owner: owner})
	}
}

func detachRecord(v *paged.View, j *pagedJob, row int64) (detachedJob, error) {
	d := detachedJob{ID: j.ID, row: row, Ranges: ownedRanges(row, false)}
	owner := store.Column(store.Jobs, row, "data").Seq
	// Imported dictionaries use the source row even if an older expiry
	// pass already erased the spec. Native dictionaries use the sequence.
	d.own(owner, paged.JobSpec, paged.Manifest, paged.Output, paged.Name,
		paged.Checkpoint, paged.Dependency, paged.Shadow, paged.SharedInput,
		paged.Mapping, paged.Source, paged.Declaration, paged.Pause, paged.Target,
		paged.LaunchFiles)
	if j.Parent == "" {
		if j.SpecRef < 1<<63 {
			d.own(j.SpecRef, paged.JobSpec, paged.Manifest, paged.SharedInput,
				paged.Shadow, paged.Mapping, paged.Source, paged.Declaration, paged.LaunchFiles)
		}
		if j.DependencyRef < 1<<63 {
			d.own(j.DependencyRef, paged.Dependency, paged.LaunchFiles)
		}
		d.own(j.FamilyRef, paged.Family)
		// Both project encodings and the receiver use the same target owner.
		if j.ProjectRef < 1<<63 {
			d.own(j.ProjectRef, paged.Target)
		}
		if j.TargetRef != j.ProjectRef && j.TargetRef < 1<<63 {
			d.own(j.TargetRef, paged.Target)
		}
	}
	if j.PauseRef < 1<<63 {
		d.own(j.PauseRef, paged.Pause)
	}
	if j.OutputRef < 1<<63 {
		d.own(j.OutputRef, paged.Output, paged.Name)
	}
	if j.CheckpointRef < 1<<63 {
		d.own(j.CheckpointRef, paged.Checkpoint, paged.LaunchFiles)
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

// Old seeds omitted supersession from the control row, and the source
// may still embed a large archive. Decode once outside admission. A
// snapshot with different contents cannot hit the same digest.
func (e *executor) supersededJob(v *paged.View, owner uint64) (string, error) {
	type header struct {
		Supersedes string `json:"supersedes"`
	}
	key := paged.Key{Space: paged.JobSpec, Owner: owner}
	var spec header
	if owner >= 1<<63 {
		key.Seq = 2
		digest, err := store.DataDigest(v, key)
		if err != nil {
			return "", err
		}
		if id, ok := e.seedLinks.Load(digest); ok {
			return id.(string), nil
		}
		var source struct {
			Spec header `json:"spec"`
		}
		if err := readJSON(v, key, &source); err != nil {
			return "", err
		}
		e.seedLinks.Store(digest, source.Spec.Supersedes)
		return source.Spec.Supersedes, nil
	}
	err := readWorkerJSON(v, key, &spec)
	return spec.Supersedes, err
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
		active, err := detachedExpiryActive(v)
		if err != nil {
			return err
		}
		x := &jobExpiry{activate: !active}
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
			named = jobNames{}
			// Parent and dependency IDs are in the control row. Only
			// Supersedes lives exclusively in an external spec. Read its header
			// once per owner without following any file dictionary.
			seen := map[uint64]bool{}
			err := visitLiveJobs(v, func(j *pagedJob) error {
				namedByLive(&j.Job, named)
				if j.SpecRef == 0 || seen[j.SpecRef] {
					return nil
				}
				seen[j.SpecRef] = true
				id, err := e.supersededJob(v, j.SpecRef)
				if id != "" {
					named[id] = true
				}
				return err
			})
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
		// The activation and its first effects share one log position.
		if x.activate {
			if err := putJSON(t.Batch(), maintenanceKey(detachedExpiryVersion, 0), true); err != nil {
				return false, err
			}
		}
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
	c.Ordinal++
	return false, t.PruneRow(store.Jobs, d.row)
}
