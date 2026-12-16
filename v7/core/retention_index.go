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
	"time"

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

// Cutover imports the current state at revision one, with no ledger and
// only the attempts that own kept files. Anchor that history to the
// immutable seed, never to counters changed by subsequent decisions.
type seedHistory struct {
	ID          string
	Queued      time.Time
	Revision    uint64
	State       contract.JobState
	Attempt     int
	LastGranted int `json:"last_granted"`
}

// Import runs in a single transaction against an empty store and never
// appends a ledger entry. When the first commit is still retained it also
// identifies jobs changed by standalone v7 before conversion to pages.
func cutoverHistory(v *paged.View) (map[string]seedHistory, error) {
	history := map[string]seedHistory{}
	var next int64
	err := planRows(v, "changes", func(v *paged.View, row int64) error {
		seq, err := readInt(v, "changes", row, "seq")
		if err != nil {
			return err
		}
		if seq != 1 {
			return errFirst
		}
		n, err := readInt(v, "changes", row, "n")
		if err != nil {
			return err
		}
		if n != next {
			// Only a suffix of the first commit remains.
			clear(history)
			return errFirst
		}
		next++
		table, err := deliveryColumn(v, "changes", row, "tbl")
		if err != nil {
			return err
		}
		switch table {
		case store.Ledger:
			clear(history)
			return errFirst
		case store.Jobs:
			var source seedHistory
			if err := readJSON(v, store.Column("changes", row, "data"), &source); err != nil {
				return err
			}
			history[source.ID] = source
		}
		return nil
	})
	if errors.Is(err, errFirst) {
		err = nil
	}
	return history, err
}

type activationRow struct {
	seed     seedHistory
	id       string
	children []string
	row      int64
	links    store.JobLinks

	assets   []paged.Key
	finished *time.Time
}

// Legacy prune could commit between individual payload removals. Never infer
// that a damaged historical attempt authorizes deleting today's job.
type partialRecords []string

func (ids partialRecords) Error() string {
	return fmt.Sprintf("queue: activation refused, legacy_partial=%d jobs=%s", len(ids), strings.Join(ids, ", "))
}

type activation struct {
	live, finished, attempts int
	rows                     []activationRow
	expiry                   activationExpiry
	approval                 json.RawMessage
	failures                 activationFailures
}

// Validate the complete candidate index before writing its first key.
// A reference may point forward in row order. The empty link is the
// representation of an absent optional reference.
func (x *activation) checkReferences(attempts map[contract.AttemptRef]bool, partial activationFailures) {
	empty := sha256.Sum256(nil)
	jobs := make(map[[sha256.Size]byte]bool, len(x.rows))
	parents := map[string][sha256.Size]byte{}
	for _, job := range x.rows {
		digest := sha256.Sum256([]byte(job.id))
		jobs[digest] = true
		for _, child := range job.children {
			if _, exists := parents[child]; exists {
				partial.add(job.id, "Children", fmt.Errorf("multiple parents claim %q", child))
			}
			parents[child] = digest
		}
	}
	for _, job := range x.rows {
		for i, target := range job.links {
			if target != empty && !jobs[target] {
				partial.add(job.id, "Reference", fmt.Errorf("unresolved %s digest %x", [...]string{"parent", "dependency", "supersedes"}[i], target))
			}
		}
		for _, child := range job.children {
			if !jobs[sha256.Sum256([]byte(child))] {
				partial.add(job.id, "Children", fmt.Errorf("missing child %q", child))
			}
		}
		parent, listed := parents[job.id]
		if listed && parent != job.links[0] || !listed && job.links[0] != empty {
			partial.add(job.id, "Parent", errors.New("parent and child indexes disagree"))
		}
	}
	for ref := range attempts {
		id := ref.Job
		if !jobs[sha256.Sum256([]byte(id))] {
			partial.add(id, "AttemptOwner", fmt.Errorf("missing owner of attempt %d", ref.Attempt))
		}
	}
}

func (a *adminCommand) prepareReferences(ctx context.Context, e *executor, base paged.Root) error {
	x := new(activation)
	if a.event.Digest != ([32]byte{}) {
		raw, ok := ctx.Value(offlineRelease{}).([]byte)
		if !ok || sha256.Sum256(raw) != a.event.Digest {
			return paged.ErrBase
		}
		x.approval = raw
	}
	a.value = x
	return e.data.ReadActivation(ctx, func(v *paged.View) error {
		if v.Root() != base {
			return paged.ErrBase
		}
		if active, err := hasJobFacts(v); err != nil || active {
			return err
		}
		if err := x.scan(v, time.Unix(0, a.event.Cutoff).UTC()); err != nil {
			return fmt.Errorf("queue: offline validation: %w", err)
		}
		return nil
	})
}

func (x *activation) scan(v *paged.View, now time.Time) error {
	// Only payload checks on records selected for deletion may be
	// discarded. Identity, custody and age evidence always gate publication.
	partial := activationFailures{}
	x.failures = partial
	payload := activationFailures{}
	keep := map[string]bool{}
	cutoff := now.Add(-RecordRetention)
	attempts := map[contract.AttemptRef]bool{}
	highest := map[string]int{}
	history, err := cutoverHistory(v)
	if err != nil {
		return err
	}
	err = partial.rows(v, store.Attempts, "Attempt", func(v *paged.View, row int64) error {
		a, err := attemptRow(v, row)
		if err != nil {
			return err
		}
		id, err := deliveryColumn(v, store.Attempts, row, "id")
		if err != nil || id != store.AttemptID(a.Ref) || a.Ref.Job == "" {
			return paged.ErrCorrupt
		}
		if a.KeptRef != 0 && a.Deletion == nil {
			a.Deletion, err = store.SeedAttemptDeletion(v, row)
			if err != nil {
				partial.add(a.Ref.Job, "DeletionReceipt", err)
				keep[a.Ref.Job] = true
			}
		}
		if a.EndedAt == nil || a.Deletion != nil && a.Deletion.At.IsZero() || !expiredAttempt(&a.Attempt, cutoff) {
			keep[a.Ref.Job] = true
		}
		if attempts[a.Ref] || a.Ref.Attempt <= 0 {
			keep[a.Ref.Job] = true
			partial.add(a.Ref.Job, "AttemptIDs", fmt.Errorf("invalid or duplicate attempt %d", a.Ref.Attempt))
		}
		attempts[a.Ref] = true
		highest[a.Ref.Job] = max(highest[a.Ref.Job], a.Ref.Attempt)
		x.attempts++
		// The imported control can still refer to the full grant even
		// when the job reader uses the original inline attempt column.
		if a.KeptRef != 0 {
			full := a
			if err := restoreAttempt(v, &full, 1); err != nil || full.Ref != a.Ref {
				payload.add(a.Ref.Job, "Attempt", errors.Join(fmt.Errorf("cannot restore attempt %d", a.Ref.Attempt), err))
			}
		}
		current, found, err := readCustodyAttempt(v, a.Ref)
		if err != nil || !found || current.Ref != a.Ref {
			payload.add(a.Ref.Job, "CustodyAttempt", errors.Join(fmt.Errorf("cannot resolve custody for attempt %d", a.Ref.Attempt), err))
		}
		return nil
	})
	if err != nil {
		return err
	}
	err = partial.rows(v, store.Jobs, "Job", func(v *paged.View, row int64) error {
		key, err := store.LiveJobData(v, row)
		if err != nil {
			return err
		}
		var j pagedJob
		if err := readJSON(v, key, &j); err != nil {
			return err
		}
		id, err := deliveryColumn(v, store.Jobs, row, "id")
		if err != nil || id == "" || id != j.ID {
			return paged.ErrCorrupt
		}
		if !pastJobRetention(&j.Job, cutoff) || j.FinishedAt.IsZero() {
			keep[j.ID] = true
		}
		if j.State.Terminal() {
			x.finished++
		} else {
			x.live++
		}
		if j.Spec.SubmissionKey != "" && j.Parent == "" {
			binding, err := submissionRow(v, &j)
			if err != nil || binding == 0 {
				payload.add(j.ID, "Binding", errors.Join(errors.New("missing submission binding"), err))
			}
		}
		links, seed, err := originalLinks(v, &j, history)
		if err != nil {
			payload.add(j.ID, "Inventory", err)
		}
		high := max(j.Attempt, j.LastGranted)
		if highest[j.ID] > high || seed.Attempt > high {
			keep[j.ID] = true
			partial.add(j.ID, "AttemptIDs", fmt.Errorf("attempt %d exceeds job high water %d", max(highest[j.ID], seed.Attempt), high))
		}
		for number := seed.Attempt + 1; number <= high; number++ {
			if !attempts[contract.AttemptRef{Job: j.ID, Attempt: number}] {
				// The old pruner could erase an imported attempt without
				// checking its deletion receipt. Job finish time cannot
				// bound that receipt, so protect the entire family.
				keep[j.ID] = true
				partial.add(j.ID, "AttemptIDs", fmt.Errorf("missing grant %d of %d (seed counter %d)", number, high, seed.Attempt))
				break
			}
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
				payload.add(j.ID, "Seed", errors.New("missing seed control"))
			}
		}
		if a := j.Spec.After; a != nil && a.Piece != "" {
			producer, err := loadControl(v, a.Job)
			if err != nil || !slices.ContainsFunc(producer.Children, func(id string) bool {
				child, err := loadControl(v, id)
				return err == nil && child.Piece == a.Piece
			}) {
				payload.add(j.ID, "DependencyPiece", errors.Join(fmt.Errorf("missing piece %q of %q", a.Piece, a.Job), err))
			}
		}
		x.rows = append(x.rows, activationRow{seed: seed, id: j.ID, children: j.Children, row: row, assets: payloadRanges(&j, 0), links: links, finished: j.FinishedAt})
		return nil
	})
	if err != nil {
		return err
	}
	if err := x.observations(v, partial, keep, cutoff); err != nil {
		partial.add("observations", "Fold", err)
	}
	if err := x.classify(v, keep, attempts); err != nil {
		return err
	}
	for id, readers := range payload {
		if !x.expiry.deleted[id] {
			for reader, reasons := range readers {
				for _, reason := range reasons {
					partial.add(id, reader, reason)
				}
			}
		}
	}
	x.checkReferences(attempts, partial)
	// The cleanup program reads ledger ownership even for expired jobs.
	// Validate those inputs with the very same decoder before publication.
	for id := range x.expiry.deleted {
		if err := store.LookupRows(v, store.Ledger, "job", id, func(row int64) error {
			_, err := ledgerPause(v, row)
			return err
		}); err != nil {
			partial.add(id, "Ledger", err)
		}
	}
	err = x.readRecords(v, partial, now)
	if ctxErr := v.Context().Err(); ctxErr != nil {
		return ctxErr
	}
	return errors.Join(partial.err(), err)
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
func originalLinks(v *paged.View, j *pagedJob, history map[string]seedHistory) (store.JobLinks, seedHistory, error) {
	type specFields struct {
		Files        map[string]json.RawMessage
		SharedInputs map[string]struct{ SHA256, NAS string } `json:"shared_inputs"`
		Supersedes   string                                  `json:"supersedes"`
	}
	var err error
	var source struct {
		seedHistory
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
			if err == nil && (source.ID != j.ID || !source.Queued.Equal(j.Queued)) {
				err = fmt.Errorf("seed identity or queue time differs from control")
			}
			if original, ok := history[j.ID]; ok && original.Queued.Equal(j.Queued) {
				source.seedHistory = original
			}
			if err != nil || source.Revision != 1 || source.LastGranted != 0 || source.State == contract.StateRunning || source.State == contract.StateStopping {
				source.seedHistory = seedHistory{}
			}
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
	return store.References((*store.PagedJob)(j), source.Spec.Supersedes), source.seedHistory, err
}

func (a *adminCommand) indexReferences(t *store.PagedTx, c *paged.Cursor, r *pruneResult, finish func() (bool, error)) (bool, error) {
	x := a.value.(*activation)
	b := t.Batch()
	r.Removed = 0
	// Each step edits the same unpublished generation. Reuse the normal
	// cleanup program without publishing its intermediate cursors.
	if c.Phase <= expireRow {
		done, err := pruneJobSteps(b.View(), t, c, r, &jobExpiry{jobs: x.expiry.jobs}, pruneReferences, func() (bool, error) {
			c.Phase, c.Ordinal = expireRow+1, 0
			return false, c.SaveProgram(expireProgram{})
		})
		if err != nil {
			return false, fmt.Errorf("queue: retiring expired records in phase %d: %w", c.Phase, err)
		}
		return done, nil
	}
	i := int(c.Ordinal)
	if i < len(x.expiry.fold.rows) {
		c.Ordinal++
		return false, t.PruneRow(store.Observations, x.expiry.fold.rows[i])
	}
	i -= len(x.expiry.fold.rows)
	if i < len(x.expiry.bindings) {
		c.Ordinal++
		return false, t.PruneRow(store.Submissions, x.expiry.bindings[i])
	}
	i -= len(x.expiry.bindings)
	if i < len(x.expiry.deliveries) {
		c.Ordinal++
		d := x.expiry.deliveries[i]
		if d.table == store.SubmissionDeliveries {
			return false, t.DeleteDelivery(d.row)
		}
		return false, t.Delete(d.table, d.id)
	}
	i -= len(x.expiry.deliveries)
	if i < len(x.rows) {
		entry := x.rows[i]
		if err := t.RestoreJobFinish(entry.row, entry.finished); err != nil {
			return false, err
		}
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
	i -= len(x.rows)
	for _, setting := range []struct {
		key   string
		value json.RawMessage
	}{{learnedSetting, x.expiry.fold.state}, {contract.SettingRelease, x.approval}} {
		if len(setting.value) == 0 {
			continue
		}
		if i > 0 {
			i--
			continue
		}
		a.key = setting.key
		done, err := a.write(t, c, store.Settings, setting.value)
		if err != nil || !done {
			return false, err
		}
		a.literal = ""
		*c = paged.Cursor{Phase: expireRow + 1, Ordinal: c.Ordinal + 1, Change: c.Change}
		return false, nil
	}
	if err := b.Put(store.JobLinksKey(0), 0, 1, strings.NewReader("1")); err != nil {
		return false, err
	}
	return finish()
}
