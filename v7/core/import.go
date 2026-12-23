package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// ImportPaged writes every record of the paged queue in v to a new
// standalone queue database at path. It leaves v alone, and the new queue
// opens only once a signed move is stored in it.
func ImportPaged(ctx context.Context, path string, clock contract.Clock, v *paged.View) error {
	return store.ImportPaged(ctx, path, clock, v, func(to *store.Import) error {
		m := newPagedImport(v)
		m.to = to
		return m.run(ctx)
	})
}

func newPagedImport(v *paged.View) *pagedImport {
	return &pagedImport{v: v, jobs: map[string]bool{}, ends: map[int64]int64{}, seen: map[string]store.File{}}
}

type pagedImport struct {
	v  *paged.View
	to *store.Import

	jobs     map[string]bool       // imported
	detached map[string]bool       // expired, and only their storage is left
	ends     map[int64]int64       // log row -> its live attempt's stream offset
	seen     map[string]store.File // times still to be recorded
	found    map[string]bool       // of those, what a comparison has settled

	manifests planManifests
	family    pagedFamily
}

// pagedFamily is the fan-out whose jobs are being written.
type pagedFamily struct {
	parent string
	common store.SharedInputs
}

func (m *pagedImport) run(ctx context.Context) error {
	var err error
	if m.detached, err = detachedJobs(m.v); err != nil {
		return err
	}
	if err := m.pendingFiles(); err != nil {
		return err
	}
	convert := map[string]func(row int64) ([]byte, error){
		store.Jobs: m.job, store.Attempts: m.attempt, store.Ledger: m.ledger, store.Logs: m.log,
		store.Observations: m.observation,
	}
	// Jobs come first and logs after attempts: later rows depend on them.
	tables := append([]string{store.Jobs, store.Attempts}, store.PagedTables()...)
	done := map[string]bool{}
	for _, table := range tables {
		if done[table] {
			continue
		}
		done[table] = true
		if err := planRows(m.v, table, func(v *paged.View, row int64) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			if keep, err := m.keeps(table, row); err != nil || !keep {
				return err
			}
			var data []byte
			if f := convert[table]; f != nil {
				var err error
				if data, err = f(row); err != nil {
					return fmt.Errorf("import %s row %d: %w", table, row, err)
				}
			}
			return m.to.Row(m.v, table, row, data)
		}); err != nil {
			return err
		}
	}
	return m.settings()
}

// keeps skips what is left of an expired job, and refuses a row whose job
// is missing for any other reason.
func (m *pagedImport) keeps(table string, row int64) (bool, error) {
	if table == store.Files {
		// A later time replaces this row; settings writes it.
		var f store.File
		if err := readJSON(m.v, store.Column(table, row, "data"), &f); err != nil {
			return false, err
		}
		late, ok := m.seen[f.SHA256]
		if ok && !late.Seen.After(f.Seen) {
			delete(m.seen, f.SHA256)
			ok = false
		}
		return !ok, nil
	}
	job, err := rowJob(m.v, table, row)
	if err != nil || job == "" || m.jobs[job] {
		return true, err
	}
	if m.detached[job] {
		return false, nil
	}
	return false, fmt.Errorf("import %s row %d: job %s is missing", table, row, job)
}

// rowJob names the job a row belongs to, in tables where rows leave with it.
func rowJob(v *paged.View, table string, row int64) (string, error) {
	switch table {
	case store.Attempts, store.Ledger, store.Logs:
		return deliveryColumn(v, table, row, "job")
	case store.CompletionDeliveries:
		return deliveryColumn(v, table, row, "id")
	case store.Submissions:
		var s store.Submission
		err := readJSON(v, store.Column(table, row, "data"), &s)
		return s.Job, err
	}
	return "", nil
}

func (m *pagedImport) job(row int64) ([]byte, error) {
	id, err := deliveryColumn(m.v, store.Jobs, row, "id")
	if err != nil {
		return nil, err
	}
	j, err := m.loadJob(id)
	if err != nil {
		return nil, err
	}
	m.jobs[id] = true
	if parent, piece := j.Parent, j.Parent != ""; j.Spec.FanOut != nil || piece {
		if !piece {
			parent = id
		}
		if m.family.parent != parent {
			m.family = pagedFamily{parent: parent}
			family := j
			if piece {
				if family, err = m.loadJob(parent); err != nil {
					return nil, err
				}
			}
			if common, _ := splitFiles(family.Spec.Files); family.Spec.FanOut != nil && len(common) > 0 {
				if m.family.common, err = store.ShareInputs(common); err != nil {
					return nil, err
				}
				if err := m.to.PutInputs(m.family.common); err != nil {
					return nil, err
				}
			}
		}
		shareStored(j, m.family.common)
	}
	return json.Marshal(store.JobRow(j))
}

// shareStored names the family's files instead of repeating them.
func shareStored(j *store.Job, common store.SharedInputs) {
	if common.ID == "" {
		return
	}
	own := maps.Clone(j.Spec.Files)
	for name, ref := range common.Files.Files {
		have, ok := own[name]
		if !ok {
			return // it lacks one of them
		}
		if have == ref {
			delete(own, name)
		}
	}
	if len(own) == 0 {
		own = nil
	}
	j.TakeInputs(common, own)
}

func (m *pagedImport) loadJob(id string) (*store.Job, error) {
	j, err := loadJob(m.v, id)
	if err != nil {
		return nil, err
	}
	if j.SpecRef != 0 {
		if m.manifests[j.ManifestOwner()] == nil {
			m.manifests = planManifests{} // rows come family by family
		}
		if j.Spec.Files, err = m.manifests.files(m.v, j); err != nil {
			return nil, err
		}
		if j.SpecRef < 1<<63 && pipelineResident(&j.Job) {
			if err := expandShared(m.v, j.SpecRef, j.Spec.SharedInputs); err != nil {
				return nil, err
			}
		}
	}
	return &j.Job, nil
}

func (m *pagedImport) attempt(row int64) ([]byte, error) {
	a, err := attemptRow(m.v, row)
	if err != nil {
		return nil, err
	}
	switch {
	case a.KeptRef != 0:
		// The first conversion's original, with what has changed since.
		now := a.Attempt
		if err := restoreAttempt(m.v, &a, 1); err != nil {
			return nil, err
		}
		a.Unsent, a.StartedAt, a.ExpiredAt = now.Unsent, now.StartedAt, now.ExpiredAt
		a.PeerOffered = a.PeerOffered || now.PeerOffered
	case a.KeptFiles != 0:
		if a.Kept, err = readFileRange(m.v, paged.Key{Space: paged.Attempt, Owner: a.KeptFiles}); err != nil {
			return nil, err
		}
	}
	if a.Live() {
		if err := m.logEnd(&a.Attempt); err != nil {
			return nil, err
		}
	}
	if a.Live() && a.Executable() {
		var on store.Machine
		if _, err := readWorkerRow(m.v, store.Machines, a.Machine, &on); err != nil {
			return nil, err
		}
		if on.Session == "" {
			return nil, fmt.Errorf("attempt %s is live, and its machine %q has no session", store.AttemptID(a.Ref), a.Machine)
		}
	}
	return json.Marshal(a.Attempt)
}

// logEnd finds the row that will say where a live attempt's log stands.
func (m *pagedImport) logEnd(a *store.Attempt) error {
	id := store.AttemptID(a.Ref)
	var at logPosition
	if err := readWorkerJSON(m.v, workerKey(workerLog, id+"/combined"), &at); err != nil && !errors.Is(err, paged.ErrMissing) {
		return err
	}
	if at.Offset != 0 && (at.Ref != a.Ref || at.Stream != "combined") {
		return paged.ErrCorrupt
	}
	var last int64
	if err := store.LookupRows(m.v, store.Logs, "job", a.Ref.Job, func(row int64) error {
		var log struct {
			Attempt int `json:"attempt"`
		}
		if err := readJSON(m.v, store.Column(store.Logs, row, "data"), &log); err != nil {
			return err
		}
		if log.Attempt == a.Ref.Attempt {
			last = max(last, row)
		}
		return nil
	}); err != nil {
		return err
	}
	if (last == 0) != (at.Offset == 0) {
		return fmt.Errorf("attempt %s is live, its worker has sent %d bytes of log, and its last stored log row is %d", id, at.Offset, last)
	}
	if last != 0 {
		m.ends[last] = at.Offset
	}
	return nil
}

func (m *pagedImport) log(row int64) ([]byte, error) {
	end, ok := m.ends[row]
	if !ok {
		return nil, nil
	}
	var log store.LogRow
	if err := readJSON(m.v, store.Column(store.Logs, row, "data"), &log); err != nil {
		return nil, err
	}
	log.End = end
	return json.Marshal(log)
}

func (m *pagedImport) ledger(row int64) ([]byte, error) {
	var raw json.RawMessage
	if err := readJSON(m.v, store.Column(store.Ledger, row, "data"), &raw); err != nil {
		return nil, err
	}
	return loadLedger(m.v, raw)
}

func (m *pagedImport) observation(row int64) ([]byte, error) {
	o, err := readObservation(m.v, m.v, row)
	if err != nil {
		return nil, err
	}
	return json.Marshal(o)
}

// pendingFiles collects the file times the old queue had yet to record. A
// finished job renews its files in batches, and an expired file keeps its
// record elsewhere until the bytes are gone. The new queue renews and
// expires files itself, so it only needs them all indexed.
func (m *pagedImport) pendingFiles() error {
	see := func(f store.File) {
		if old, ok := m.seen[f.SHA256]; f.SHA256 != "" && (!ok || old.Seen.Before(f.Seen)) {
			m.seen[f.SHA256] = f
		}
	}
	if err := eachMaintenance(m.v, fileRenewals, func(key paged.Key) error {
		var renewal fileRenewal
		if err := readJSON(m.v, key, &renewal); err != nil {
			return err
		}
		for {
			after, refs, err := renewal.next(m.v)
			if err != nil {
				return err
			}
			for _, ref := range refs {
				generation, err := currentGeneration(m.v, ref.SHA256)
				if err != nil {
					return err
				}
				if generation != removedGeneration {
					see(store.File{FileRef: ref, Seen: time.Unix(0, renewal.Clock).UTC()})
				}
			}
			if after == (paged.Key{}) {
				return nil
			}
			renewal.After = after
		}
	}); err != nil {
		return err
	}
	for _, owner := range []uint64{sweepItems, legacyReplacement} {
		if err := eachMaintenance(m.v, owner, func(key paged.Key) error {
			var item sweepItem
			if err := readJSON(m.v, key, &item); err != nil {
				return err
			}
			see(item.File)
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func eachMaintenance(v *paged.View, owner uint64, visit func(paged.Key) error) error {
	first := maintenanceKey(owner, 0)
	for r, err := v.Seek(first); ; r, err = v.Next(r.Key) {
		if err == io.EOF || err == nil && (r.Space != first.Space || r.Owner != first.Owner) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := visit(r.Key); err != nil {
			return err
		}
	}
}

// settings adds what the paged queue kept outside its tables.
func (m *pagedImport) settings() error {
	for _, f := range m.seen {
		if err := m.to.PutFile(f); err != nil {
			return err
		}
	}
	var current bool
	if ok, err := pagedRow(m.v, store.Settings, custodyModelVersion, &current); err != nil {
		return err
	} else if !ok || !current {
		return errors.New("import: the queue still infers which attempts were released")
	}
	health, err := pagedHealth(m.v)
	if err != nil || health == nil {
		return err
	}
	return m.to.PutSetting(contract.HealthDeliveries, health)
}

// pagedHealth is the health deliveries setting: the paged queue kept each
// delivery in a record of its own.
func pagedHealth(v *paged.View) ([]byte, error) {
	health := map[string]contract.HealthDelivery{}
	if err := eachMaintenance(v, healthRows, func(key paged.Key) error {
		if !healthRowKey(key) {
			return nil
		}
		row, err := readHealthRow(v, key)
		if errors.Is(err, errWitnessKey) {
			return nil
		}
		health[row.Key] = row.HealthDelivery
		return err
	}); err != nil || len(health) == 0 {
		return nil, err
	}
	return json.Marshal(health)
}

// detachedJobs names the expired jobs whose rows are still being removed.
func detachedJobs(v *paged.View) (map[string]bool, error) {
	out := map[string]bool{}
	fence, err := store.ReadDetachingRows(v)
	if err != nil {
		return nil, err
	}
	for _, row := range fence.Jobs[fence.Next:] {
		id, err := deliveryColumn(v, store.Jobs, row, "id")
		if err != nil {
			return nil, err
		}
		out[id] = true
	}
	return out, eachMaintenance(v, store.DetachedJob(0).Owner, func(key paged.Key) error {
		var job detachedJob
		err := readJSON(v, key, &job)
		out[job.ID] = true
		return err
	})
}
