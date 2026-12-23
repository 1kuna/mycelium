package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"slices"
	"time"

	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// Only a moved root should retry a prepared expiry turn.
var errExpiryBaseMoved = fmt.Errorf("expiry preparation root moved: %w", paged.ErrBase)

type expiryScanMoved struct{ next uint64 }

func (expiryScanMoved) Error() string { return errExpiryBaseMoved.Error() }
func (expiryScanMoved) Unwrap() error { return errExpiryBaseMoved }

// Each detached job owns one durable cursor. The first remaining key of
// each range is its offset. Losing a reply, leader or in-memory scan never
// requires loading a value already removed by an earlier decision.
type detachedJob struct {
	ID         string
	Ranges     []paged.Key
	row        int64 // encoded in the cursor key
	binding    int64 // used only in the detaching transaction
	completion int64 // used only in the detaching transaction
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
	if j.Parent == "" || pipelineTask(&j.Job) {
		groups = append(groups,
			payloadGroup{j.SpecRef, []paged.Space{paged.JobSpec, paged.Manifest, paged.SharedInput, paged.Shadow, paged.Mapping, paged.Source, paged.Declaration, paged.LaunchFiles}},
			payloadGroup{j.DependencyRef, []paged.Space{paged.Dependency, paged.LaunchFiles}},
			payloadGroup{j.FamilyRef, []paged.Space{paged.Family}})
	}
	if j.Parent == "" && !pipelineResident(&j.Job) {
		groups = append(groups,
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
	d.addRowRanges()
	var err error
	d.binding, err = submissionRow(v, j)
	if err != nil {
		return d, err
	}
	completion, err := store.PagedData(v, store.CompletionDeliveries, j.ID)
	if errors.Is(err, paged.ErrMissing) {
		return d, nil
	}
	if err != nil {
		return d, err
	}
	d.completion = store.RowNumber(completion)
	return d, nil
}

func (d *detachedJob) addRowRanges() {
	owner := store.Column(store.Jobs, d.row, "data").Seq
	// Row-based keys remain reserved by the cursor. Delivery rows have a separate
	// allocator and lifetime, even if their row number happens to match.
	for _, space := range jobSpaces {
		d.Ranges = append(d.Ranges, paged.Key{Space: space, Owner: owner})
	}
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

func (a *adminCommand) prepareDetach(ctx context.Context, e *executor, base paged.Root) error {
	x := &jobExpiry{}
	a.value = x
	return e.data.Read(ctx, func(v *paged.View) error {
		if v.Root() != base {
			return errExpiryBaseMoved
		}
		hidden, err := store.ReadDetachingRows(v)
		if err != nil {
			return err
		}
		if len(hidden.Jobs) != 0 {
			x.retire, x.next = hidden, max(1, a.event.Ordinal)
			for _, row := range hidden.Jobs[hidden.Next:min(hidden.Next+pruneDecision, len(hidden.Jobs))] {
				key, err := store.LiveJobData(v, row)
				if err != nil {
					return err
				}
				j := new(pagedJob)
				if err := readJSON(v, key, j); err != nil {
					return err
				}
				d := detachedJob{ID: j.ID, row: row, Ranges: payloadRanges(j, 0)}
				d.addRowRanges()
				x.rows = append(x.rows, d)
			}
			return nil
		}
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
			x.cleanup = d
			x.next = max(1, a.event.Ordinal)
			return nil
		}
		cutoff := time.Unix(0, a.event.Cutoff)
		if e.retention.image.Load() != nil {
			return x.selectFamily(v, a.event.Ordinal, func(row int64) (*pagedJob, []int64, error) {
				return e.retention.familyAt(base, row, cutoff, nil)
			})
		}
		// Replay and isolated storage tools reconstruct the same facts
		// when they open a root without a serving image.
		image, err := retentionControlAt(v)
		if err != nil {
			return err
		}
		return x.selectFamily(v, a.event.Ordinal, func(row int64) (*pagedJob, []int64, error) {
			return image.candidate(row, cutoff, nil)
		})
	})
}

func (x *jobExpiry) selectFamily(v *paged.View, start uint64, candidate func(int64) (*pagedJob, []int64, error)) error {
	var err error
	x.next, err = scanRows(v, store.Jobs, start, func(row int64) (bool, error) {
		x.examined++
		root, family, err := candidate(row)
		if err != nil {
			if root == nil {
				return false, err
			}
			return false, x.retainUncertain(root.ID, err)
		}
		if len(family) == 0 {
			return false, nil
		}
		// A terminal family still owns any manifests queued for renewal.
		// Leaving it visible preserves the entire family until those cursors
		// drain while allowing unrelated families to advance.
		for _, member := range family {
			pinned, err := jobHasFileRenewal(v, member)
			if pinned {
				x.pinned++
			}
			if err != nil || pinned {
				return false, err
			}
		}
		d, err := detachRecord(v, root, row)
		if err != nil {
			return false, x.retainUncertain(root.ID, err)
		}
		x.root, x.family = d, family
		return true, nil
	})
	if errors.Is(err, errExpiryBaseMoved) {
		return expiryScanMoved{x.next}
	}
	return err
}

func (p *retentionControl) candidate(row int64, cutoff time.Time, witnesses map[int64]string) (*pagedJob, []int64, error) {
	fact, ok := p.jobs[row]
	if !ok {
		return nil, nil, nil
	}
	root := fact.job
	if root.Parent != "" {
		if p.byID[root.Parent] == 0 && pastJobRetention(&root.Job, cutoff) {
			return root, nil, uncertainExpiry{fmt.Sprintf("missing parent %q", root.Parent)}
		}
		return root, nil, nil
	}
	rows, err := p.family(row, cutoff, witnesses)
	return root, rows, err
}

func (p *retentionControl) family(row int64, cutoff time.Time, witnesses map[int64]string) ([]int64, error) {
	blocker, err := p.expiryBlocker(row, "", cutoff, witnesses)
	if err != nil || blocker != "" {
		return nil, err
	}
	root := p.jobs[row].job
	if p.children[root.ID] != len(root.Children) {
		return nil, uncertainExpiry{"parent and piece inventories disagree"}
	}
	rows := []int64{row}
	seen := map[int64]bool{row: true}
	for _, id := range root.Children {
		n, ok := p.byID[id]
		if !ok || seen[n] {
			return nil, uncertainExpiry{fmt.Sprintf("missing or duplicate piece %q", id)}
		}
		if blocker, err := p.expiryBlocker(n, root.ID, cutoff, witnesses); err != nil || blocker != "" {
			if err != nil {
				err = fmt.Errorf("piece %q: %w", id, err)
			}
			return nil, err
		}
		// Only roots have submission and completion bindings. An imported
		// piece with its own binding needs separate custody evidence.
		if len(p.completion[id]) != 0 || p.jobs[n].job.Spec.SubmissionKey != "" {
			return nil, uncertainExpiry{fmt.Sprintf("piece %q has an independent receipt or submission binding", id)}
		}
		seen[n] = true
		rows = append(rows, n)
	}
	slices.Sort(rows)
	return rows, nil
}

type retainedFamily struct {
	id     string
	reason error
}

func (x *jobExpiry) logFindings() {
	for _, f := range x.findings {
		log.Printf("queue retention: retained family id=%q reason=%q", f.id, f.reason)
	}
}

func isUncertainExpiry(err error) bool {
	var uncertain uncertainExpiry
	var syntax *json.SyntaxError
	var shape *json.UnmarshalTypeError
	var date *time.ParseError
	return errors.As(err, &uncertain) || errors.As(err, &syntax) || errors.As(err, &shape) ||
		errors.As(err, &date) || errors.Is(err, paged.ErrMissing) || errors.Is(err, paged.ErrCorrupt)
}

func (x *jobExpiry) retainUncertain(id string, err error) error {
	if isUncertainExpiry(err) {
		x.findings = append(x.findings, retainedFamily{id, err})
		return nil
	}
	return err
}

func detachingFamily(v *paged.View, row int64, cutoff time.Time, names func() (jobNames, error), proof func(*pagedJob, int64, map[int]bool) error) ([]detachedJob, error) {
	j, ok, err := eligibleRow(v, row, cutoff, names, "", proof)
	if err != nil || !ok {
		return nil, err
	}
	parent, err := detachRecord(v, j, row)
	if err != nil {
		return nil, err
	}
	family := []detachedJob{parent}
	pieces := map[string]bool{j.ID: true}
	for _, id := range j.Children {
		if pieces[id] {
			return nil, uncertainExpiry{fmt.Sprintf("duplicate family member %q", id)}
		}
		pieces[id] = true
		data, err := store.PagedData(v, store.Jobs, id)
		if err != nil {
			return nil, fmt.Errorf("missing evidence for piece %q: %w", id, err)
		}
		n := store.RowNumber(data)
		child, ok, err := eligibleRow(v, n, cutoff, names, j.ID, proof)
		if err != nil {
			return nil, fmt.Errorf("piece %q: %w", id, err)
		}
		if !ok {
			return nil, nil
		}
		piece, err := detachRecord(v, child, n)
		if err != nil {
			return nil, err
		}
		family = append(family, piece)
	}
	return family, nil
}

func (a *adminCommand) detach(v *paged.View, t *store.PagedTx, c *paged.Cursor, r *pruneResult, finish func() (bool, error)) (bool, error) {
	x := a.value.(*jobExpiry)
	if x.cleanup != nil {
		r.Next = x.next
		return cleanupDetached(v, t, c, r, x.cleanup, finish)
	}
	r.Next = x.next
	if len(x.retire.Jobs) != 0 {
		if c.Ordinal < uint64(len(x.rows)) {
			d := x.rows[c.Ordinal]
			c.Ordinal++
			return false, retireRow(t, d)
		}
		if c.Phase == 1 {
			c.Phase++
			next := x.retire
			next.Next += len(x.rows)
			if next.Next == len(next.Jobs) {
				return false, t.Batch().Delete(store.DetachingFamily)
			}
			return false, putJSON(t.Batch(), store.DetachingFamily, next)
		}
		return finish()
	}
	if len(x.family) != 0 && c.Phase == 1 {
		c.Phase++
		r.Next = max(1, x.next)
		if err := retireBindings(t, x.root); err != nil {
			return false, err
		}
		return false, putJSON(t.Batch(), store.DetachingFamily, store.DetachingRows{Jobs: x.family})
	}
	if len(x.family) != 0 {
		r.Next = max(1, x.next)
	}
	return finish()
}

func retireBindings(t *store.PagedTx, d detachedJob) error {
	if d.binding != 0 {
		if err := t.PruneRow(store.Submissions, d.binding); err != nil {
			return err
		}
	}
	if d.completion != 0 {
		return t.Delete(store.CompletionDeliveries, d.ID)
	}
	return nil
}

func retireRow(t *store.PagedTx, d detachedJob) error {
	for _, key := range []paged.Key{historyEvidenceKey(d.ID), store.JobLinksKey(d.row)} {
		rec, err := t.Batch().View().Seek(key)
		if err != nil && err != io.EOF {
			return err
		}
		if rec.Key == key {
			if err := t.Batch().Delete(key); err != nil {
				return err
			}
		}
	}
	if err := putJSON(t.Batch(), store.DetachedJob(d.row), d); err != nil {
		return err
	}
	return t.PruneRow(store.Jobs, d.row)
}
