package core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"time"

	"mycelium/v7/internal/launch"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

func hasJobFacts(v *paged.View) (bool, error) {
	key := store.JobLinksKey(0)
	found, err := v.Seek(key)
	if err != nil && err != io.EOF {
		return false, err
	}
	if found.Key == key {
		return true, nil
	}
	return detachedExpiryActive(v)
}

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

func restoreWait(w store.JobWaitFields, j *pagedJob) {
	j.Spec.Deadline, j.Spec.ExpectedMinutes = w.Deadline, w.ExpectedMinutes
	if w.NoLogs {
		j.Spec.Logs = "none"
	}
	if j.OriginalReason {
		j.Reason = w.Reason
	}
	if j.OriginalNeeds {
		j.NeedsYou = w.NeedsYou
	}
	if j.OriginalDiagnostic {
		j.Diagnostic = w.Diagnostic
	}
	if !j.WorkerUpdated && j.SpecRef >= 1<<63 {
		j.LastHold, j.PieceHolds = w.LastHold, w.PieceHolds
		if j.StartBuildWait != nil {
			j.StartBuildWait = w.StartBuildWait
		}
	}
}

type activationRow struct {
	row     int64
	links   store.JobLinks
	wait    string
	assets  []paged.Key
	partial *detachedJob
}

// One private, replayable decision. The activation marker and all rows
// publish together. No traffic observes a partially indexed generation.
type activation struct {
	rows     []activationRow
	obsolete []paged.Key
	orphans  []paged.Key
}

func (a *adminCommand) prepareReferences(ctx context.Context, e *executor, base paged.Root) error {
	x := new(activation)
	a.value = x
	return e.data.ReadActivation(ctx, func(v *paged.View) error {
		if v.Root() != base {
			return paged.ErrBase
		}
		if active, err := detachedExpiryActive(v); err != nil || active {
			return err
		}
		scan := activationScan{
			activation: x,
			owned:      map[paged.Key]bool{}, attempts: map[string]bool{},
			partial: map[string]bool{}, launches: map[string][]uint64{},
			jobOwners: map[uint64]bool{},
		}
		if err := scan.scanAttempts(v); err != nil {
			return err
		}
		if err := scan.scanWorkerKeys(v); err != nil {
			return err
		}
		if err := scan.scanJobs(v); err != nil {
			return err
		}
		if err := scan.scanLedger(v); err != nil {
			return err
		}
		return scan.findObsolete(v)
	})
}

type activationScan struct {
	*activation
	owned     map[paged.Key]bool
	attempts  map[string]bool
	partial   map[string]bool
	launches  map[string][]uint64
	jobOwners map[uint64]bool
}

func (x *activationScan) scanAttempts(v *paged.View) error {
	// The previous prune deleted source slots before the control row.
	// Check both consumers: detail reads slot 1, check-in reads slot 3.
	return planRows(v, store.Attempts, func(v *paged.View, row int64) error {
		a, err := attemptRow(v, row)
		if err != nil {
			return err
		}
		x.attempts[store.AttemptID(a.Ref)] = true
		for _, owner := range []uint64{store.Column(store.Attempts, row, "data").Seq, a.KeptRef, a.KeptFiles} {
			if owner != 0 {
				x.owned[paged.Key{Space: paged.Attempt, Owner: owner}] = true
			}
		}
		if a.KeptRef != 0 {
			for _, slot := range []uint64{1, 3} {
				key := paged.Key{Space: paged.Attempt, Owner: a.KeptRef, Seq: slot}
				found, err := v.Seek(key)
				if err != nil && err != io.EOF {
					return err
				}
				if found.Key != key {
					x.partial[a.Ref.Job] = true
				}
			}
		}
		return nil
	})
}

func (x *activationScan) scanWorkerKeys(v *paged.View) error {
	// Worker keys outlive old attempt rows. Recover their identities from
	// the values, since the physical key contains only a hash.

	for _, kind := range []uint64{workerLaunch, workerLog, workerReceipt} {
		for r, err := v.Seek(paged.Key{Space: paged.Worker, Owner: kind}); ; r, err = v.Next(r.Key) {
			if err == io.EOF || err == nil && (r.Space != paged.Worker || r.Owner != kind) {
				break
			}
			if err != nil {
				return err
			}
			var id string
			switch kind {
			case workerLaunch:
				var desc launchRecord
				if err := readJSON(v, r.Key, &desc); err != nil {
					return err
				}
				ref := desc.Header.Launch.Ref
				id = store.AttemptID(ref)
				if x.attempts[id] {
					x.launches[ref.Job] = append(x.launches[ref.Job], desc.Keys[launch.Checkpoint].Owner)
				}
			case workerLog:
				var log logPosition
				if err := readJSON(v, r.Key, &log); err != nil {
					return err
				}
				id = store.AttemptID(log.Ref)
			case workerReceipt:
				var receipt struct{ ID []byte }
				if err := readJSON(v, r.Key, &receipt); err != nil {
					return err
				}
				var ok bool
				id, ok = strings.CutPrefix(string(receipt.ID), completePrefix)
				if !ok {
					continue
				}
			}
			if !x.attempts[id] {
				x.orphans = append(x.orphans, r.Key)
				if end := strings.LastIndexByte(id, '/'); end > 0 {
					x.partial[id[:end]] = true
				}
			}
		}
	}

	return nil
}

// Existing voters can project the same immutable facts until their
// next single-writer activation. The source may be a seed or a native spec.
func originalFacts(v *paged.View, j *pagedJob) (store.JobLinks, store.JobWaitFields, error) {
	type specFields struct {
		Logs            string     `json:"logs"`
		Supersedes      string     `json:"supersedes"`
		Deadline        *time.Time `json:"deadline"`
		ExpectedMinutes float64    `json:"expected_minutes"`
	}
	var err error
	var source struct {
		store.JobWaitFields
		Spec specFields `json:"spec"`
	}
	source.Spec = specFields{j.Spec.Logs, j.Spec.Supersedes, j.Spec.Deadline, j.Spec.ExpectedMinutes}
	if j.SpecRef != 0 {
		k := paged.Key{Space: paged.JobSpec, Owner: j.SpecRef}
		if j.SpecRef >= 1<<63 {
			err = readJSON(v, k, &source)
		} else {
			err = readJSON(v, k, &source.Spec)
		}
	}
	source.Deadline, source.ExpectedMinutes = source.Spec.Deadline, source.Spec.ExpectedMinutes
	source.NoLogs = source.Spec.Logs == "none"
	return store.References((*store.PagedJob)(j), source.Spec.Supersedes), source.JobWaitFields, err
}

func (x *activationScan) scanJobs(v *paged.View) error {
	// An old terminal row can still reference a shared spec. Keep all
	// surviving row owners, even when their current payload is empty.
	return planRows(v, store.Jobs, func(v *paged.View, row int64) error {
		key, err := store.LiveJobData(v, row)
		if err != nil {
			return err
		}
		var j pagedJob
		if err := readJSON(v, key, &j); err != nil {
			return err
		}
		entry := activationRow{row: row, assets: payloadRanges(&j, 0)}
		owner := store.Column(store.Jobs, row, "data").Seq
		x.jobOwners[owner] = true
		for _, key := range entry.assets {
			x.owned[key] = true
		}
		priorAssets := len(entry.assets)
		for _, previous := range x.launches[j.ID] {
			if previous == 0 || previous == j.CheckpointRef {
				continue
			}
			for _, space := range []paged.Space{paged.Checkpoint, paged.LaunchFiles} {
				k := paged.Key{Space: space, Owner: previous}
				if !x.owned[k] {
					entry.assets = append(entry.assets, k)
					x.owned[k] = true
				}
			}
		}
		links, fields, err := originalFacts(v, &j)
		if errors.Is(err, paged.ErrMissing) && j.SpecRef >= 1<<63 {
			x.partial[j.ID] = true
		} else if err != nil {
			return err
		}
		entry.links = links
		raw, err := json.Marshal(fields)
		if err != nil {
			return err
		}
		entry.wait = string(raw)
		if x.partial[j.ID] {
			if !j.State.Terminal() {
				return paged.ErrCorrupt
			}
			d, err := detachRecord(v, &j, row)
			if err != nil {
				return err
			}
			d.Ranges = append(d.Ranges, entry.assets[priorAssets:]...)
			entry.partial = &d
		}
		x.rows = append(x.rows, entry)
		return nil
	})
}

func (x *activationScan) scanLedger(v *paged.View) error {
	// A ledger can retain an earlier streamed pause after resume.
	return planRows(v, store.Ledger, func(v *paged.View, row int64) error {
		key := store.Column(store.Ledger, row, "data")
		rec, err := v.Seek(key)
		if err != nil {
			return err
		}
		if rec.Size > paged.PageSize {
			return nil
		}
		var entry store.PagedLedger
		if err := readJSON(v, key, &entry); err != nil {
			return err
		}
		if entry.FamilyRef != 0 {
			x.owned[paged.Key{Space: paged.Family, Owner: entry.FamilyRef}] = true
		}
		if entry.PauseRef != 0 {
			x.owned[paged.Key{Space: paged.Pause, Owner: entry.PauseRef}] = true
		}
		return nil
	})
}

func (x *activationScan) findObsolete(v *paged.View) error {
	// Old prune commands know nothing about the compact seed index.
	// Remove both facts if a command already dropped the whole row.
	start := store.JobLinksKey(1)
	for r, err := v.Seek(start); ; r, err = v.Next(r.Key) {
		if err == io.EOF || err == nil && (r.Space != start.Space || r.Owner != start.Owner) {
			break
		}
		if err != nil {
			return err
		}
		if !x.jobOwners[store.Column(store.Jobs, int64(r.Seq), "data").Seq] {
			x.orphans = append(x.orphans, r.Key)
		}
	}
	// Seek once per owner, even for jobs whose rows have disappeared.
	for _, space := range slices.Concat(jobSpaces, []paged.Space{paged.Attempt}) {
		k := paged.Key{Space: space}
		for {
			r, err := v.Seek(k)
			if err == io.EOF || err == nil && r.Space != space {
				break
			}
			if err != nil {
				return err
			}
			k.Owner = r.Owner
			if !x.owned[k] && (space == paged.Attempt || !x.jobOwners[k.Owner]) {
				x.obsolete = append(x.obsolete, k)
			}
			if k.Owner == ^uint64(0) {
				break
			}
			k.Owner++
		}
	}
	return nil
}

func (a *adminCommand) indexReferences(t *store.PagedTx, c *paged.Cursor, r *pruneResult, finish func() (bool, error)) (bool, error) {
	x := a.value.(*activation)
	b := t.Batch()
	r.Removed = 0
	if c.Ordinal < uint64(len(x.rows)) {
		entry := x.rows[c.Ordinal]
		if entry.partial != nil {
			if err := retireRow(t, *entry.partial); err != nil {
				return false, err
			}
		} else {
			if c.After.Space == 0 {
				done, err := b.Compose(c, store.JobWaitKey(entry.row), paged.Part{Text: entry.wait})
				if done {
					c.After = store.JobWaitKey(entry.row)
				}
				return false, err
			}
			c.After = paged.Key{}
			if err := store.PutLinks(b, entry.row, entry.links); err != nil {
				return false, err
			}
			if len(entry.assets) > 0 {
				if err := putJSON(b, maintenanceKey(jobAssets, uint64(entry.row)), entry.assets); err != nil {
					return false, err
				}
			}
		}
		c.Ordinal++
		return false, nil
	}
	n := c.Ordinal - uint64(len(x.rows))
	if n < uint64(len(x.orphans)) {
		c.Ordinal++
		return false, b.Delete(x.orphans[n])
	}
	n -= uint64(len(x.orphans))
	if n < uint64(len(x.obsolete)) {
		k := x.obsolete[n]
		next, err := b.View().Seek(k)
		if err != nil && err != io.EOF {
			return false, err
		}
		if err == nil && next.Space == k.Space && next.Owner == k.Owner {
			c.After = next.Key
			return false, b.Delete(next.Key)
		}
		c.Ordinal++
		return false, nil
	}
	if err := putJSON(b, maintenanceKey(detachedExpiryVersion, 0), true); err != nil {
		return false, err
	}
	return finish()
}
