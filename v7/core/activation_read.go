package core

import (
	"fmt"
	"io"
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
type activationFailures map[string][]string

func (f activationFailures) add(id, reader string) {
	if !slices.Contains(f[id], reader) {
		f[id] = append(f[id], reader)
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
		slices.Sort(f[id])
		details = append(details, id+"="+strings.Join(f[id], "+"))
	}
	return fmt.Errorf("%w readers=%s", ids, strings.Join(details, ", "))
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
			failures.add(id, "Job")
		}
		// jobAt attaches all pieces while rendering a parent. Bound memory
		// across unrelated finished families.
		for _, child := range row.children {
			if c := q.jobs[child]; c != nil && c.State.Terminal() {
				delete(q.jobs, child)
			}
		}
		if err := view.readLedgerPages(id); err != nil {
			failures.add(id, "Ledger")
		}
	}
	if err := planRows(v, store.Submissions, func(v *paged.View, n int64) error {
		var binding store.Submission
		if err := readJSON(v, store.Column(store.Submissions, n, "data"), &binding); err != nil {
			return err
		}
		if binding.Job == "" {
			return nil
		}
		j, err := loadControl(v, binding.Job)
		if err != nil {
			failures.add(binding.Job, "Submission")
			return nil
		}
		row, err := submissionRow(v, j)
		if err != nil || row != n {
			failures.add(binding.Job, "Submission")
		}
		return nil
	}); err != nil {
		return err
	}
	if err := planRows(v, store.Observations, func(v *paged.View, n int64) error {
		var o pagedObservation
		key := store.Column(store.Observations, n, "data")
		if err := readJSON(v, key, &o); err != nil {
			return err
		}
		if o.GrantRef != 0 {
			raw, err := deliveryColumn(v, store.Observations, n, "data")
			if err != nil {
				return err
			}
			if _, err := loadObservation(v, []byte(raw)); err != nil {
				failures.add(o.Job, "Observation")
			}
		}
		if _, err := readObservation(v, v, n); err != nil {
			failures.add(o.Job, "Observation")
		}
		if !isWorkRecipe(o.Work) && o.Job != "" && (o.Peaks["ram"].Clean || o.Peaks["card"].Clean) {
			if _, err := statusRecipe(v, map[string]contract.WorkKey{}, o.Job); err != nil {
				failures.add(o.Job, "Peaks")
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if _, _, err := view.reportPeaks(""); err != nil {
		return fmt.Errorf("activation peaks: %w", err)
	}
	for _, table := range []string{store.SubmissionDeliveries, store.CompletionDeliveries} {
		scan := deliveryScan{index: &e.deliveries}
		retention := q.resultRetention()
		read := scan.reader(table, now, retention, false, func(d *deliveryCandidate) {
			if table == store.CompletionDeliveries {
				if _, err := e.deliveries.completion(v, view, d, retention); err != nil {
					failures.add(d.id, "CompletionHeads")
				}
			}
		})
		// Walk the table directly so a broken row cannot stop index
		// construction before the remaining obligations are checked.
		if err := planRows(v, table, func(v *paged.View, n int64) error {
			id, err := deliveryColumn(v, table, n, "id")
			if err != nil {
				return err
			}
			if err := read(v, n); err != nil {
				if table == store.CompletionDeliveries {
					failures.add(id, "CompletionHeads")
				} else {
					failures.add(id, "SubmissionHeads")
				}
			}
			if table == store.SubmissionDeliveries {
				if _, err := store.ReadSubmission(v, n); err != nil {
					failures.add(id, "SubmissionOutcome")
				}
				for _, key := range []paged.Key{store.DeliveryTarget(n), store.DeliveryPrefix(n)} {
					if err := v.Copy(key, io.Discard); err != nil {
						failures.add(id, "SubmissionOutcome")
					}
				}
			}
			return v.Context().Err()
		}); err != nil {
			return fmt.Errorf("activation %s: %w", table, err)
		}
	}
	return planErr
}

func (q queueView) readLedgerPages(id string) error {
	j, err := loadControl(q.pin, id)
	if err != nil {
		return err
	}
	after, high := 0, -1
	for {
		page, err := q.ledger(id, j.Queued, after, high, 1000)
		if err != nil || !page.HasMore {
			return err
		}
		after, high = page.Next, page.HighWater
	}
}
