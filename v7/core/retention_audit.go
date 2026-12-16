package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

type readerAudit struct {
	out               io.Writer
	clock             contract.Clock
	start             time.Time
	meter             paged.ReadMeter
	mu                sync.Mutex
	phase             string
	visited, findings atomic.Int64
	writeErr          error
}

func (a *readerAudit) write(format string, args ...any) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.print(format, args...)
}

func (a *readerAudit) print(format string, args ...any) {
	if a.writeErr != nil {
		return
	}
	_, a.writeErr = fmt.Fprintf(a.out, format, args...)
	if out, ok := a.out.(interface{ Flush() error }); ok && a.writeErr == nil {
		a.writeErr = out.Flush()
	}
}

func (a *readerAudit) progress(phase string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if phase != "" {
		a.phase = phase
	}
	a.print("phase=%s elapsed=%s rows=%d pages=%d bytes=%d findings=%d\n",
		a.phase, a.clock.Now().Sub(a.start), a.visited.Load(), a.meter.Pages.Load(), a.meter.Bytes.Load(), a.findings.Load())
}

func (a *readerAudit) row() {
	if a.visited.Add(1)%128 == 0 {
		a.progress("")
	}
}

func (a *readerAudit) add(id, reader string, reason error) {
	a.findings.Add(1)
	a.write("finding id=%q reader=%s reason=%q\n", id, reader, reason.Error())
}

// A damaged value must not hide the next row. Even when a row has lost
// its identity column, operators can locate it by table and row number.
func (f *readerAudit) rows(v *paged.View, table, reader string, visit func(*paged.View, int64) error) error {
	f.progress(reader + "/" + table)
	return planRows(v, table, func(v *paged.View, n int64) error {
		f.row()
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

func (f *readerAudit) readRecords(v *paged.View, now time.Time) error {
	e := new(executor)
	f.progress("plan")
	q, _, _, planErr := e.planImage(v, command.Facts{Term: v.Root().Term, Clock: now.UnixNano()})
	if planErr != nil {
		f.add("projection", "Plan", planErr)
		q = queueImage(Config{Clock: contract.NewFakeClock(now)})
	}
	q.cfg.Portability = environment.JobPortability
	view := queueView{Queue: q, pin: v, finished: &e.finished, statusPeaks: &e.statusPeaks}
	if err := f.rows(v, store.Jobs, "Job", func(v *paged.View, row int64) error {
		id, err := deliveryColumn(v, store.Jobs, row, "id")
		if err != nil {
			return err
		}
		if _, err := e.jobAt(v, view, id); err != nil {
			f.add(id, "Job", err)
		}
		for after := int64(0); ; {
			logs, err := view.logs(id, after)
			if err != nil {
				f.add(id, "Logs", err)
				break
			}
			if len(logs) == 0 {
				break
			}
			after = logs[len(logs)-1].Seq
		}
		if err := view.readLedgerPages(id); err != nil {
			f.add(id, "Ledger", err)
		}
		return nil
	}); err != nil {
		return err
	}
	detached := make(map[string]bool)
	fence, err := store.ReadDetachingRows(v)
	if err != nil {
		return err
	}
	for _, row := range fence.Jobs[fence.Next:] {
		id, err := deliveryColumn(v, store.Jobs, row, "id")
		if err != nil {
			return err
		}
		detached[id] = true
	}
	cursor := store.DetachedJob(0)
	for rec, err := v.Seek(cursor); ; rec, err = v.Next(rec.Key) {
		if err == io.EOF || err == nil && (rec.Space != cursor.Space || rec.Owner != cursor.Owner) {
			break
		}
		if err != nil {
			return err
		}
		var job detachedJob
		if err := readJSON(v, rec.Key, &job); err != nil {
			return err
		}
		detached[job.ID] = true
	}
	if err := f.rows(v, store.Attempts, "CustodyAttempt", func(v *paged.View, row int64) error {
		a, err := attemptRow(v, row)
		if err != nil {
			return err
		}
		_, found, err := readCustodyAttempt(v, a.Ref)
		if !found && err == nil && !detached[a.Ref.Job] {
			err = paged.ErrMissing
		}
		return err
	}); err != nil {
		return err
	}
	// A submission with a Job is a reverse index, unlike a cancellation
	// reservation. Reconcile it with both the row inventory and the ID
	// index. An unreadable job or a broken index must still be reported.
	if err := f.rows(v, store.Submissions, "Submission", func(v *paged.View, n int64) error {
		var binding store.Submission
		if err := readJSON(v, store.Column(store.Submissions, n, "data"), &binding); err != nil {
			return err
		}
		if binding.Job == "" {
			return nil
		}
		j, err := loadControl(v, binding.Job)
		if err != nil {
			f.add(binding.Job, "Submission", errors.Join(err, errors.New("binding and job index disagree")))
			return nil
		}
		row, err := submissionRow(v, j)
		if err != nil || row != n {
			f.add(binding.Job, "Submission", errors.Join(err, errors.New("binding and job index disagree")))
		}
		return nil
	}); err != nil {
		return err
	}
	if _, _, err := view.reportPeaks(""); err != nil {
		f.add("projection", "Peaks", err)
	}
	for _, table := range []string{store.SubmissionDeliveries, store.CompletionDeliveries} {
		scan := deliveryScan{index: &e.deliveries}
		retention := q.resultRetention()
		read := scan.reader(table, now, retention, false, func(d *deliveryCandidate) {
			if table == store.CompletionDeliveries {
				if _, err := e.deliveries.completion(v, view, d, retention); err != nil {
					f.add(d.id, "CompletionHeads", err)
				}
			}
		})
		// Walk the table directly so a broken row cannot stop index
		// construction before the remaining obligations are checked.
		if err := f.rows(v, table, "Delivery", func(v *paged.View, n int64) error {
			id, err := deliveryColumn(v, table, n, "id")
			if err != nil {
				return err
			}
			if err := read(v, n); err != nil {
				if table == store.CompletionDeliveries {
					f.add(id, "CompletionHeads", err)
				} else {
					f.add(id, "SubmissionHeads", err)
				}
			}
			if table == store.SubmissionDeliveries {
				if _, err := store.ReadSubmission(v, n); err != nil {
					f.add(id, "SubmissionOutcome", err)
				}
				for _, key := range []paged.Key{store.DeliveryTarget(n), store.DeliveryPrefix(n)} {
					if err := v.Copy(key, io.Discard); err != nil {
						f.add(id, "SubmissionOutcome", err)
					}
				}
			}
			return v.Context().Err()
		}); err != nil {
			return fmt.Errorf("audit %s: %w", table, err)
		}
	}
	return f.readAuxiliary(v, e, q)
}

func (q queueView) readLedgerPages(id string) error {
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
		if !page.HasMore {
			return nil
		}
		after, high = page.Next, page.HighWater
	}
}

// Audit records that have no job row to drive their reader. Ordered event
// coordinates and table row numbers also identify malformed JSON.
func (f *readerAudit) readAuxiliary(v *paged.View, e *executor, q *Queue) error {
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
			f.readTransfer(v, rec, id)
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

func (f *readerAudit) readTransfer(v *paged.View, rec paged.Record, id string) {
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

// RehearseUpgrade runs serving readers against an isolated, closed copy.
func RehearseUpgrade(ctx context.Context, dir string, out io.Writer, historyDir ...string) error {
	clock := contract.SystemClock{}
	now := clock.Now().UTC()
	a := readerAudit{out: out, clock: clock, start: now}
	a.write("status=incomplete root=%q cutoff=%s\n", dir, now.Add(-RecordRetention).Format(time.RFC3339Nano))
	if len(historyDir) != 0 {
		a.write("history_root=%q\n", historyDir[0])
	}
	a.progress("open")
	heartbeat, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-clock.After(2 * time.Second):
				a.progress("")
			case <-heartbeat.Done():
				return
			}
		}
	}()
	err := paged.ReadBackup(a.meter.Context(ctx), dir, func(v *paged.View) error {
		root := v.Root()
		a.write("projection_root=%x sequence=%d\n", root.Digest, root.Sequence)
		if err := a.readRecords(v, now); err != nil {
			return err
		}
		cutoff := now.Add(-RecordRetention)
		if len(historyDir) == 0 {
			return a.rowsForExpiry(v, cutoff, nil)
		}
		a.progress("verify-conversion")
		pin, err := v.ConversionPin()
		if err != nil {
			return err
		}
		return store.ConversionHistory(ctx, historyDir[0], fmt.Sprintf("%x", root.Cluster), pin, func(n int64, row bool) {
			a.meter.Bytes.Add(n)
			if row {
				a.row()
			}
		}, func(sequence uint64, seed *store.Tx) error {
			if sequence > root.Sequence {
				return store.ErrManifest
			}
			a.write("conversion=verified sequence=%d\n", sequence)
			if len(historyDir) == 2 {
				header := retentionProofHeader{Pin: pin, Root: root.Digest, Sequence: sequence}
				return a.exportRetentionProof(v, seed, header, historyDir[1])
			}
			return a.rowsForExpiry(v, cutoff, seed)
		})
	})
	stop()
	<-done
	if err != nil {
		a.add("projection", a.phase, err)
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	a.progress("complete")
	a.write("status=complete findings=%d\n", a.findings.Load())
	return a.writeErr
}

func (f *readerAudit) exportRetentionProof(v *paged.View, seed *store.Tx, header retentionProofHeader, path string) error {
	file, err := os.CreateTemp(filepath.Dir(path), ".retention-proof-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	out := json.NewEncoder(file)
	if err := out.Encode(header); err != nil {
		return err
	}
	var writeErr error
	var proven int
	err = f.rows(v, store.Jobs, "ConversionProof", func(v *paged.View, row int64) error {
		id, err := deliveryColumn(v, store.Jobs, row, "id")
		if err != nil {
			return err
		}
		j, err := loadControl(v, id)
		if err != nil || j.SpecRef != store.Column(store.Jobs, row, "data").Seq {
			return err
		}
		baseline, found, err := seed.ConversionJob(id)
		if err != nil {
			return err
		}
		if !found {
			return uncertainExpiry{"job missing from the verified conversion"}
		}
		evidence := conversionBaseline(id, baseline)
		if _, err := evidence.witness(v); err != nil {
			return err
		}
		if writeErr == nil {
			writeErr = out.Encode(evidence)
			proven++
		}
		return nil
	})
	if err := errors.Join(err, writeErr, v.Context().Err()); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Link(file.Name(), path); err != nil {
		return err
	}
	f.write("conversion_proof=%q jobs=%d\n", path, proven)
	return nil
}

func (f *readerAudit) rowsForExpiry(v *paged.View, cutoff time.Time, seed *store.Tx) error {
	var named jobNames
	names := func() (jobNames, error) {
		if named != nil {
			return named, nil
		}
		var err error
		named, err = liveReferences(v)
		return named, err
	}
	return f.rows(v, store.Jobs, "ExpiryEvidence", func(v *paged.View, row int64) error {
		_, err := detachingFamily(v, row, cutoff, names, func(j *pagedJob, row int64, attempts map[int]bool) error {
			owner := store.Column(store.Jobs, row, "data").Seq
			if seed == nil || j.SpecRef != owner {
				return expiryHistory(v, j, row, attempts)
			}
			baseline, found, err := seed.ConversionJob(j.ID)
			if err != nil {
				return err
			}
			if !found {
				return uncertainExpiry{"job missing from the verified conversion"}
			}
			return compareConversionHistory(v, j, attempts, baseline)
		})
		return err
	})
}
