package core

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// A lookup can return a normal empty result after a range was partly
// removed. Inventory checks cover those absences. For the contents of each
// surviving record use the same readers as the serving member.
type activationFailures map[string]map[string][]error

func (f activationFailures) add(id, reader string, reason error) {
	if f[id] == nil {
		f[id] = map[string][]error{}
	}
	f[id][reader] = append(f[id][reader], reason)
}

func (f activationFailures) report(out io.Writer) {
	for _, id := range slices.Sorted(maps.Keys(f)) {
		for _, reader := range slices.Sorted(maps.Keys(f[id])) {
			for _, reason := range f[id][reader] {
				fmt.Fprintf(out, "would_refuse id=%q reader=%s reason=%q\n", id, reader, reason.Error())
			}
		}
	}
}

func (f activationFailures) err() error {
	if len(f) == 0 {
		return nil
	}
	ids := make(partialRecords, 0, len(f))
	for id := range f {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var details []string
	for _, id := range ids {
		readers := slices.Sorted(maps.Keys(f[id]))
		details = append(details, id+"="+strings.Join(readers, "+"))
	}
	return fmt.Errorf("%w readers=%s", ids, strings.Join(details, ", "))
}

// A damaged value must not hide the next row. Even when a row has lost
// its identity column, operators can locate it by table and row number.
func (f activationFailures) rows(v *paged.View, table, reader string, visit func(*paged.View, int64) error) error {
	return planRows(v, table, func(v *paged.View, n int64) error {
		if err := visit(v, n); err != nil {
			id := ""
			switch table {
			case store.Attempts, store.Jobs, store.Files, store.Extensions, store.CompletionDeliveries, store.SubmissionDeliveries:
				id, _ = deliveryColumn(v, table, n, "id")
			}
			if id == "" {
				id = fmt.Sprintf("%s/%d", table, n)
			}
			f.add(id, reader, err)
		}
		return v.Context().Err()
	})
}

func (x *activation) readRecords(v *paged.View, failures activationFailures, now time.Time) error {
	// An activation owns its caches. It must never borrow a projection from
	// a later root or leave an incomplete image in the serving executor.
	e := new(executor)
	q, _, _, planErr := e.planImage(v, command.Facts{Term: v.Root().Term, Clock: now.UnixNano()})
	if planErr != nil {
		// One unreadable live job stops the shared image. Keep its error
		// fatal, but resolve each job directly from the pin so the operator
		// still gets the complete list of damaged records.
		planErr = fmt.Errorf("activation plan image: %w", planErr)
		q = queueImage(Config{Clock: contract.NewFakeClock(now)})
	}
	q.cfg.Portability = environment.JobPortability
	view := queueView{Queue: q, pin: v, finished: &e.finished, statusPeaks: &e.statusPeaks}
	for _, row := range x.rows {
		id := row.id
		if err := v.Context().Err(); err != nil {
			return err
		}
		if _, err := e.jobAt(v, view, id); err != nil {
			failures.add(id, "Job", err)
		}
		// jobAt attaches all pieces while rendering a parent. Bound memory
		// across unrelated finished families.
		for _, child := range row.children {
			if c := q.jobs[child]; c != nil && c.State.Terminal() {
				delete(q.jobs, child)
			}
		}
		for after := int64(0); ; {
			logs, err := view.logs(id, after)
			if err != nil {
				failures.add(id, "Logs", err)
				break
			}
			if len(logs) == 0 {
				break
			}
			after = logs[len(logs)-1].Seq
		}
		if err := view.readLedgerPages(id, row.seed); err != nil {
			failures.add(id, "Ledger", err)
		}
	}
	// A submission with a Job is a reverse index, unlike a cancellation
	// reservation. Reconcile it with both the row inventory and the ID
	// index. An unreadable job or a broken index must still block activation.
	owners := make(map[string]bool, len(x.rows))
	for _, row := range x.rows {
		owners[row.id] = true
	}
	if err := failures.rows(v, store.Submissions, "Submission", func(v *paged.View, n int64) error {
		var binding store.Submission
		if err := readJSON(v, store.Column(store.Submissions, n, "data"), &binding); err != nil {
			return err
		}
		if binding.Job == "" {
			return nil
		}
		if !owners[binding.Job] {
			if !x.expiry.deleted[binding.Job] {
				_, err := store.PagedData(v, store.Jobs, binding.Job)
				if !errors.Is(err, paged.ErrMissing) {
					failures.add(binding.Job, "Submission", errors.Join(err, errors.New("binding and job index disagree")))
					return nil
				}
			}
			id, err := deliveryColumn(v, store.Submissions, n, "id")
			if err != nil || id != store.SubmissionID(binding.Project, binding.Key) {
				return paged.ErrCorrupt
			}
			x.expiry.bindings = append(x.expiry.bindings, n)
			return nil
		}
		j, err := loadControl(v, binding.Job)
		if err != nil {
			failures.add(binding.Job, "Submission", errors.Join(err, errors.New("binding and job index disagree")))
			return nil
		}
		row, err := submissionRow(v, j)
		if err != nil || row != n {
			failures.add(binding.Job, "Submission", errors.Join(err, errors.New("binding and job index disagree")))
		}
		return nil
	}); err != nil {
		return err
	}
	if _, _, err := view.reportPeaks(""); err != nil {
		planErr = errors.Join(planErr, fmt.Errorf("activation peaks: %w", err))
	}
	for _, table := range []string{store.SubmissionDeliveries, store.CompletionDeliveries} {
		scan := deliveryScan{index: &e.deliveries}
		retention := q.resultRetention()
		read := scan.reader(table, now, retention, false, func(d *deliveryCandidate) {
			if table == store.CompletionDeliveries {
				if _, err := e.deliveries.completion(v, view, d, retention); err != nil {
					failures.add(d.id, "CompletionHeads", err)
				}
			}
		})
		// Walk the table directly so a broken row cannot stop index
		// construction before the remaining obligations are checked.
		if err := failures.rows(v, table, "Delivery", func(v *paged.View, n int64) error {
			id, err := deliveryColumn(v, table, n, "id")
			if err != nil {
				return err
			}
			expired, err := expiredObligation(v, table, n, id, now)
			if err != nil {
				return err
			}
			if expired {
				x.expiry.deliveries = append(x.expiry.deliveries, expiredDelivery{id, n, table})
				return nil
			}
			if err := read(v, n); err != nil {
				if table == store.CompletionDeliveries {
					failures.add(id, "CompletionHeads", err)
				} else {
					failures.add(id, "SubmissionHeads", err)
				}
			}
			if table == store.SubmissionDeliveries {
				if _, err := store.ReadSubmission(v, n); err != nil {
					failures.add(id, "SubmissionOutcome", err)
				}
				for _, key := range []paged.Key{store.DeliveryTarget(n), store.DeliveryPrefix(n)} {
					if err := v.Copy(key, io.Discard); err != nil {
						failures.add(id, "SubmissionOutcome", err)
					}
				}
			}
			return v.Context().Err()
		}); err != nil {
			return fmt.Errorf("activation %s: %w", table, err)
		}
	}
	return errors.Join(planErr, failures.readAuxiliary(v, e, q, x.expiry))
}

func (q queueView) readLedgerPages(id string, seed seedHistory) error {
	j, err := loadControl(q.pin, id)
	if err != nil {
		return err
	}
	after, high := 0, -1
	for {
		page, err := q.ledger(id, j.Queued, after, high, 1000)
		if err != nil {
			return err
		}
		// Cutover did not write a creation entry. A state transition
		// after the seed still requires a v7 ledger entry.
		if after == 0 && !page.Complete {
			if seed.ID == "" {
				return fmt.Errorf("missing creation at %s (ledger high water %d)", j.Queued.Format(time.RFC3339Nano), page.HighWater)
			}
			if page.HighWater == 0 && (seed.State != j.State || seed.Attempt != j.Attempt) {
				return fmt.Errorf("empty ledger after transition from %s/%d to %s/%d", seed.State, seed.Attempt, j.State, j.Attempt)
			}
		}
		if !page.HasMore {
			return nil
		}
		after, high = page.Next, page.HighWater
	}
}

// Audit records that have no job row to drive their reader. Ordered event
// coordinates and table row numbers also identify malformed JSON.
func (f activationFailures) readAuxiliary(v *paged.View, e *executor, q *Queue, expiry activationExpiry) error {
	var errs []error
	files := f.rows(v, store.Files, "OldestFiles", func(v *paged.View, n int64) error {
		var file store.File
		if err := readWorkerJSON(v, store.Column(store.Files, n, "data"), &file); err != nil {
			return err
		}
		found, err := pagedRow(v, store.Files, file.SHA256, &file)
		if err == nil && !found {
			return paged.ErrMissing
		}
		return err
	})
	errs = append(errs, files)
	// The aggregate readers stop on their first error. Only on failure
	// enumerate the individual inputs again to identify every broken row.
	if _, err := (queueView{pin: v}).capacityHistory(time.Unix(0, math.MinInt64), time.Unix(0, math.MaxInt64)); err != nil {
		rows := f.rows(v, store.CapacityMisses, "CapacityHistory", func(v *paged.View, n int64) error {
			if _, err := readInt(v, store.CapacityMisses, n, "at"); err != nil {
				return err
			}
			return readJSON(v, store.Column(store.CapacityMisses, n, "data"), new(capacityRow))
		})
		errs = append(errs, err, rows)
	}
	if err := e.extensions.read(v, q); err != nil {
		rows := f.rows(v, store.Extensions, "Extensions", func(v *paged.View, n int64) error {
			return readJSON(v, store.Column(store.Extensions, n, "data"), new(store.RegisteredExtension))
		})
		errs = append(errs, err, rows)
	} else {
		_, err = q.Extensions(v.Context())
		errs = append(errs, err)
	}
	for _, prefix := range []paged.Key{{Space: paged.Event}, {Space: paged.Worker, Owner: workerReply}, {Space: paged.Worker, Owner: workerDetails}, {Space: paged.Worker, Owner: workerLaunch}} {
		for rec, err := v.Seek(prefix); ; rec, err = v.Next(rec.Key) {
			if err == io.EOF || err == nil && (rec.Space != prefix.Space || rec.Space == paged.Worker && rec.Owner != prefix.Owner) {
				break
			}
			if err != nil {
				errs = append(errs, err)
				break
			}
			id := fmt.Sprintf("%d/%d/%d/%d", rec.Space, rec.Owner, rec.Seq, rec.Ordinal)
			if rec.Space == paged.Event {
				if err := readJSON(v, rec.Key, new(contract.Event)); err != nil {
					f.add(id, "Events", err)
				}
				continue
			}
			f.readTransfer(v, rec, id, expiry.deleted)
		}
	}
	version, at, err := currentDemand(v)
	if err == nil {
		db, dbErr := openDemand("")
		if dbErr != nil {
			return errors.Join(append(errs, dbErr)...)
		}
		defer db.Close()
		build := demandBuild{db: db, view: v, clock: at}
		_, err = build.run(version)
		if err != nil {
			// Replay individual sources into rolled-back scratch transactions.
			// A broken source cannot hide another one or claim its recipe.
			c := demandCursor{After: paged.Key{Space: paged.Demand}}
			for c.Phase == 0 {
				previous := c.After
				tx, beginErr := db.BeginTx(v.Context(), nil)
				if beginErr != nil {
					return errors.Join(err, beginErr)
				}
				sourceErr := build.source(tx, &c)
				tx.Rollback()
				if sourceErr != nil {
					if previous == c.After {
						return errors.Join(err, sourceErr)
					}
					id := fmt.Sprintf("demand/%d/%d/%d", c.After.Owner, c.After.Seq, c.After.Ordinal)
					f.add(id, "FetchDemand", sourceErr)
				}
			}
		}
	}
	if err != nil {
		f.add("demand", "FetchDemand", err)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

func (f activationFailures) readTransfer(v *paged.View, rec paged.Record, id string, deleted map[string]bool) {
	switch rec.Owner {
	case workerDetails:
		version := contract.WorkerVersion{Digest: fmt.Sprintf("%x", rec.Digest), Bytes: rec.Size}
		if err := readDetails(v, version, io.Discard); err != nil {
			f.add(id, "FetchDetails", err)
		}
	case workerReply:
		var reply contract.CheckinReply
		if err := readWorkerJSON(v, rec.Key, &reply); err != nil {
			f.add(id, "CheckinReply", err)
			return
		}
		for _, offer := range reply.Offers {
			if deleted[offer.Ref.Job] {
				continue
			}
			a, found, err := readCustodyAttempt(v, offer.Ref)
			if err != nil {
				f.add(offer.Ref.Job, "FetchLaunch", err)
			}
			if !found || !a.Live() || !a.Executable() || a.Stop != nil || a.Reported {
				continue
			}
			key := workerKey(workerLaunch, store.AttemptID(offer.Ref))
			var ad launchRecord
			if err := readWorkerJSON(v, key, &ad); err != nil {
				f.add(offer.Ref.Job, "FetchLaunch", err)
			}
		}
		if reply.Details != nil {
			if err := readDetails(v, *reply.Details, io.Discard); err != nil {
				f.add(id, "FetchDetails", err)
			}
		}
	case workerLaunch:
		var ad launchRecord
		if err := readWorkerJSON(v, rec.Key, &ad); err != nil {
			f.add(id, "FetchLaunch", err)
			return
		}
		h := ad.Header
		if deleted[h.Launch.Ref.Job] {
			return
		}
		version, _, err := h.Encode()
		if err != nil || rec.Key != workerKey(workerLaunch, store.AttemptID(h.Launch.Ref)) {
			f.add(id, "FetchLaunch", errors.Join(err, errors.New("launch header or key mismatch")))
			return
		}
		read := func(fn func(*paged.View) error) error { return fn(v) }
		err = readLaunch(read, h.Machine, h.Session, h.Ledger, version, 0, io.Discard)
		// A stop, completion or rebind invalidates the advertisement.
		if err != nil && !errors.Is(err, contract.ErrStale) {
			f.add(version.Ref.Job, "FetchLaunch", err)
		}
	}
}

func (x *activation) observations(v *paged.View, failures activationFailures, keep map[string]bool, cutoff time.Time) error {
	var batch []contract.Observation
	if err := failures.rows(v, store.Observations, "Observation", func(v *paged.View, n int64) error {
		var o pagedObservation
		key := store.Column(store.Observations, n, "data")
		if err := readJSON(v, key, &o); err != nil {
			return err
		}
		observation, err := readObservation(v, v, n)
		if err != nil {
			failures.add(o.Job, "Observation", err)
			return nil
		}
		expired, err := expiredObservation(v, n, cutoff.UnixNano())
		if err != nil {
			return err
		}
		if expired && !observation.At.IsZero() {
			batch = append(batch, observation)
			x.expiry.fold.rows = append(x.expiry.fold.rows, n)
			return nil
		}
		if o.GrantRef != 0 || !isWorkRecipe(o.Work) {
			keep[o.Job] = true
		}
		if o.GrantRef != 0 {
			raw, err := deliveryColumn(v, store.Observations, n, "data")
			if err != nil {
				return err
			}
			if _, err := loadObservation(v, []byte(raw)); err != nil {
				failures.add(o.Job, "Observation", err)
			}
		}
		if !isWorkRecipe(o.Work) && o.Job != "" && (o.Peaks["ram"].Clean || o.Peaks["card"].Clean) {
			if _, err := statusRecipe(v, map[string]contract.WorkKey{}, o.Job); err != nil {
				failures.add(o.Job, "Peaks", err)
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(batch) != 0 {
		return x.expiry.fold.prepare(v, batch)
	}
	return nil
}
