package core

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// CheckMovable refuses a move while a machine still runs another release:
// its worker might not know how to follow. A machine that is switched off
// counts, because it comes back with whatever it last ran.
func CheckMovable(v *paged.View, version string) error {
	var errs []error
	err := planRows(v, store.Machines, func(v *paged.View, row int64) error {
		var m store.Machine
		if err := readJSON(v, store.Column(store.Machines, row, "data"), &m); err != nil {
			return err
		}
		if m.Version != version {
			errs = append(errs, fmt.Errorf("machine %s last ran %s, not %s: update it or remove it first", m.ID, m.Version, version))
		}
		return nil
	})
	return errors.Join(err, errors.Join(errs...))
}

// SameRows reads the new queue's whole database back and compares every row
// of every table with v, the view it was imported from. It starts from both
// sides, so a row that only one of them has counts as a difference too. It
// returns how many rows it compared, and the only differences it allows:
//
//   - A file's time is later. The old queue still had to record it.
//   - An expired job's rows are gone. The old queue was still removing them
//     and no longer answers for that job.
//   - The health deliveries are a setting. The old queue kept them elsewhere.
func SameRows(ctx context.Context, v *paged.View, is *Queue) (rows int, allowed map[string]int, err error) {
	if err := is.db.Verify(ctx); err != nil {
		return 0, nil, err
	}
	m := newPagedImport(v)
	m.found = map[string]bool{}
	if m.detached, err = detachedJobs(v); err != nil {
		return 0, nil, err
	}
	if err := m.pendingFiles(); err != nil {
		return 0, nil, err
	}
	health, err := pagedHealth(v)
	if err != nil {
		return 0, nil, err
	}
	allowed = map[string]int{}
	err = is.db.Read(func(tx *store.Tx) error {
		// Attempts say where their logs end.
		tables := append([]string{store.Jobs, store.Attempts}, store.PagedTables()...)
		done := map[string]bool{}
		for _, table := range tables {
			if done[table] {
				continue
			}
			done[table] = true
			if err := store.CompareRows(v, tx, table, func(row int64, was, now store.Cells) error {
				if err := ctx.Err(); err != nil {
					return err
				}
				rows++
				why, err := m.sameRow(tx, table, row, was, now, health)
				if err != nil {
					// The records are private, so say only which one.
					return fmt.Errorf("the new queue differs in %s, row %d: %w", table, row, err)
				}
				if why != "" {
					allowed[why]++
				}
				return nil
			}); err != nil {
				return err
			}
		}
		for id := range m.seen {
			if !m.found[id] {
				return fmt.Errorf("the new queue lacks file %s", id)
			}
		}
		if health != nil && allowed[healthMoved] != 1 {
			return errors.New("the new queue lacks the health deliveries")
		}
		return store.CompareRest(v, tx)
	})
	return rows, allowed, err
}

const (
	laterFile   = "file times the old queue still had to record"
	expiredRow  = "rows of expired jobs the old queue was still removing"
	healthMoved = "health deliveries, now a setting"
)

// sameRow compares one row. It returns the reason when it allows a difference.
func (m *pagedImport) sameRow(tx *store.Tx, table string, row int64, was, is store.Cells, health []byte) (string, error) {
	switch {
	case was == nil && table == store.Settings && is.Text("id") == contract.HealthDeliveries && health != nil:
		if is.Text("data") != string(health) {
			return "", errors.New("the health deliveries differ")
		}
		return healthMoved, nil
	case was == nil && table == store.Files:
		late, ok := m.seen[is.Text("id")]
		if !ok {
			return "", errors.New("the old queue has no such row")
		}
		m.found[late.SHA256] = true
		data, err := json.Marshal(late)
		if err != nil {
			return "", err
		}
		if is.Text("data") != string(data) || is["seen"] != late.Seen.UnixNano() {
			return "", errors.New("it is not what the old queue still had to record")
		}
		return laterFile, nil
	case was == nil:
		return "", errors.New("the old queue has no such row")
	}
	job, err := rowJob(m.v, table, row)
	if err != nil {
		return "", err
	}
	if table == store.Jobs {
		job = was.Text("id")
	}
	if table == store.Files {
		var f store.File
		if err := json.Unmarshal([]byte(was.Text("data")), &f); err != nil {
			return "", err
		}
		late, ok := m.seen[f.SHA256]
		if ok && late.Seen.After(f.Seen) {
			// Its later row was written after all others, so it can have any
			// free number. This one can hold another file's.
			if is != nil {
				return m.sameRow(tx, table, row, nil, is, health)
			}
			return "", nil
		}
		m.found[f.SHA256] = true // nothing later to look for
	}
	if m.detached[job] {
		if is != nil {
			return "", errors.New("the old queue was removing it")
		}
		return expiredRow, nil
	}
	if is == nil {
		return "", errors.New("it is missing")
	}
	var data []byte
	switch table {
	case store.Jobs:
		// Compare whole jobs: the new queue keeps a fan-out's input list once.
		j, err := m.loadJob(job)
		if err != nil {
			return "", err
		}
		now, err := tx.DecodeJob([]byte(is.Text("data")))
		if err != nil {
			return "", err
		}
		if stored, err := json.Marshal(store.JobRow(now)); err != nil || string(stored) != is.Text("data") {
			return "", errors.Join(errors.New("its data is not as a queue writes it"), err)
		}
		now.Inputs = ""
		if data, err = json.Marshal(j); err != nil {
			return "", err
		}
		if is["data"], err = json.Marshal(now); err != nil {
			return "", err
		}
	case store.Attempts:
		data, err = m.attempt(row)
	case store.Ledger:
		data, err = m.ledger(row)
	case store.Logs:
		data, err = m.log(row)
	case store.Observations:
		data, err = m.observation(row)
	}
	if err != nil {
		return "", err
	}
	if data != nil {
		was["data"] = data
	}
	if column := was.Differs(is); column != "" {
		return "", fmt.Errorf("its %s is not the same", column)
	}
	return "", nil
}

// SameAnswers asks both queues for everything they say about every job and
// machine, and names the first difference. SameRows has proved that both have
// the same ones. It returns the number of jobs.
func SameAnswers(ctx context.Context, was contract.Queue, is *Queue) (int, error) {
	var jobs, machines []string
	settings := []string{}
	if err := is.db.Read(func(tx *store.Tx) error {
		for table, ids := range map[string]*[]string{store.Jobs: &jobs, store.Machines: &machines, store.Settings: &settings} {
			if err := tx.Scan(table, "1 ORDER BY id", nil, func(id string, _ []byte) error {
				*ids = append(*ids, id)
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return 0, err
	}
	check := func(what string, ask func(contract.Queue) (any, error)) error {
		var answers [2][]byte
		for i, q := range []contract.Queue{was, is} {
			value, err := ask(q)
			if err != nil {
				return fmt.Errorf("%s: %w", what, err)
			}
			if answers[i], err = json.Marshal(value); err != nil {
				return err
			}
		}
		if at := firstDifference(answers[0], answers[1]); at >= 0 {
			// The records are private, so say only which one and where.
			return fmt.Errorf("the new queue answers differently about %s, from byte %d of %d", what, at, len(answers[0]))
		}
		return nil
	}
	sameJob := func(id string) error {
		return errors.Join(
			check("job "+id, func(q contract.Queue) (any, error) {
				j, err := q.Job(ctx, id)
				// These come from the current plan and the workers' latest
				// reports, not from records.
				j.Portability, j.EnvironmentPreparation, j.VariantAdvice = nil, nil, nil
				j.Stall, j.QuietSeconds, j.WaitedSeconds = nil, 0, 0
				if !j.State.Terminal() {
					j.Reason, j.Hold, j.PieceHolds, j.Next = "", nil, nil, ""
				}
				return j, err
			}),
			check("the log of job "+id, func(q contract.Queue) (any, error) { return wholeLog(ctx, q, id) }),
			check("the ledger of job "+id, func(q contract.Queue) (any, error) { return wholeLedger(ctx, q, id) }),
		)
	}
	// Both queues are down meanwhile, so ask about several jobs at once.
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	next := make(chan string)
	var asking sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		asking.Go(func() {
			for id := range next {
				if err := sameJob(id); err != nil {
					stop(err) // the first is enough
				}
			}
		})
	}
	for _, id := range jobs {
		if ctx.Err() != nil {
			break
		}
		next <- id
	}
	close(next)
	asking.Wait()
	if ctx.Err() != nil {
		return 0, context.Cause(ctx)
	}
	for _, id := range machines {
		// Its whole record: sessions, ledger and inventory have no public answer.
		if err := check("machine "+id, func(q contract.Queue) (any, error) {
			m := new(store.Machine) // filled in by the read
			switch q := q.(type) {
			case *Member:
				return m, q.read(ctx, func(v *paged.View) error {
					_, err := readWorkerRow(v, store.Machines, id, m)
					return err
				})
			case *Queue:
				return m, q.db.Read(func(tx *store.Tx) error {
					_, err := tx.Get(store.Machines, id, m)
					return err
				})
			}
			return nil, errors.ErrUnsupported
		}); err != nil {
			return 0, err
		}
	}
	for _, key := range settings {
		if key == contract.HealthDeliveries {
			continue // the paged queue kept these outside its settings
		}
		if err := check("setting "+key, func(q contract.Queue) (any, error) {
			data, err := q.Setting(ctx, key)
			return json.RawMessage(data), err
		}); err != nil {
			return 0, err
		}
	}
	now := is.clock.Now()
	return len(jobs), errors.Join(
		check("the policy", func(q contract.Queue) (any, error) {
			_, doc, err := q.Policy(ctx)
			return doc, err
		}),
		check("parity", func(q contract.Queue) (any, error) { return q.Parity(ctx) }),
		check("extensions", func(q contract.Queue) (any, error) { return q.Extensions(ctx) }),
		check("completion notices", func(q contract.Queue) (any, error) {
			heads, next, err := q.CompletionHeads(ctx, now)
			failed, ferr := q.FailedCompletions(ctx, now)
			return []any{heads, next, failed}, errors.Join(err, ferr)
		}),
		check("submission notices", func(q contract.Queue) (any, error) {
			heads, oldest, next, err := q.SubmissionHeads(ctx, now)
			failed, ferr := q.FailedSubmissions(ctx)
			return []any{heads, oldest, next, failed}, errors.Join(err, ferr)
		}),
		check("missed capacity", func(q contract.Queue) (any, error) {
			missed, err := q.CapacityHistory(time.Time{}, now)
			// One lists them by time, the other as they were written.
			rows := make([]string, len(missed))
			for i, m := range missed {
				data, merr := json.Marshal(m)
				rows[i], err = string(data), errors.Join(err, merr)
			}
			slices.Sort(rows)
			return rows, err
		}),
	)
}

func wholeLog(ctx context.Context, q contract.Queue, id string) (out []contract.Log, err error) {
	for after := int64(0); ; after = out[len(out)-1].Seq {
		page, err := q.Logs(ctx, id, after)
		if err != nil || len(page) == 0 {
			return out, err
		}
		out = append(out, page...)
	}
}

func wholeLedger(ctx context.Context, q contract.Queue, id string) (out []contract.LedgerEntry, err error) {
	for after, high := 0, -1; ; {
		page, err := q.Ledger(ctx, id, after, high, 1000)
		if err != nil {
			return nil, err
		}
		out = append(out, page.Entries...)
		if !page.HasMore {
			return out, nil
		}
		after, high = page.Next, page.HighWater
	}
}

func firstDifference(a, b []byte) int {
	if bytes.Equal(a, b) {
		return -1
	}
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return i
		}
	}
	return min(len(a), len(b))
}
