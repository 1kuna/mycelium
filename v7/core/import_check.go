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

// SameAnswers reads the new queue's whole database back, then asks both
// queues for everything they say about every job and machine, and names the
// first difference. It returns the number of jobs.
func SameAnswers(ctx context.Context, was contract.Queue, is *Queue) (int, error) {
	var jobs, machines []string
	settings := []string{}
	if err := is.db.Verify(ctx); err != nil {
		return 0, err
	}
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
				j.Portability, j.EnvironmentPreparation = nil, nil
				if j.State == contract.StateQueued || j.State == contract.StateRunning {
					j.Reason, j.Hold, j.PieceHolds, j.Next = "", nil, nil, ""
				}
				return j, err
			}),
			check("the log of job "+id, func(q contract.Queue) (any, error) { return q.Logs(ctx, id, 0) }),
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
