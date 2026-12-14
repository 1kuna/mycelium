package core

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"maps"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

const healthRows = 10

type healthRow struct {
	contract.HealthDelivery
	Key      string
	Revision uint64
	Due      time.Time
}
type healthChanges struct {
	rows     []healthRow
	imported bool
}

func healthKey(id string) paged.Key {
	sum := sha256.Sum256([]byte(id))
	return maintenanceKey(healthRows, binary.BigEndian.Uint64(sum[:8])|1)
}

func (h healthRow) event() command.Event {
	r := command.Event{Op: command.HealthResult, Ordinal: healthKey(h.Key).Seq, Revision: h.Revision, Attempt: uint64(h.Failures) + 1}
	if h.Closing {
		r.Phase = 1
	}
	return r
}

func eachHealth(v *paged.View, visit func(healthRow) error) error {
	after := maintenanceKey(healthRows, 0)
	for {
		r, err := v.Next(after)
		if err == io.EOF || err == nil && (r.Space != after.Space || r.Owner != healthRows) {
			return nil
		}
		if err != nil {
			return err
		}
		var row healthRow
		if err := readJSON(v, r.Key, &row); err != nil {
			return err
		}
		if healthKey(row.Key) != r.Key {
			return paged.ErrCorrupt
		}
		if err := visit(row); err != nil {
			return err
		}
		after = r.Key
	}
}

// Project the same machine, live job and retained job facts that the
// standalone hook sees. The producer contributes only the timer.
func (a *adminCommand) prepareHealth(v *paged.View, q *Queue, finished *finishedJobs, alerts func(contract.View) []contract.Alert, f command.Facts) error {
	view, live := q.liveView(q.clock.Now(), f.Sequence)
	view.ResultRetention = q.resultRetention()
	cutoff := view.At.Add(-view.ResultRetention)
	if err := finished.retained(v, cutoff.UnixNano(), func(n int64, _ string) error {
		var j store.Job
		if err := readJSON(v, store.Column(store.Jobs, n, "data"), &j); err != nil {
			return err
		}
		if !live[j.ID] && j.State.Terminal() && j.FinishedAt != nil && !j.FinishedAt.Before(cutoff) {
			view.Jobs = append(view.Jobs, q.record(&j))
			view.Retained++
		}
		return nil
	}); err != nil {
		return err
	}
	records := map[string]contract.HealthDelivery{}
	prior := map[string]healthRow{}
	changes := new(healthChanges)
	var err error
	changes.imported, err = pagedRow(v, store.Settings, contract.HealthDeliveries, &records)
	if err != nil {
		return err
	}
	if records == nil {
		records = map[string]contract.HealthDelivery{}
	}
	keys := map[string]bool{}
	if err := eachHealth(v, func(row healthRow) error {
		prior[row.Key] = row
		records[row.Key] = row.HealthDelivery
		keys[row.Key] = true
		return nil
	}); err != nil {
		return err
	}
	contract.ReconcileHealth(records, alerts(view))
	for key := range records {
		keys[key] = true
	}
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		old := prior[key]
		if old.HealthDelivery == records[key] {
			continue
		}
		changes.rows = append(changes.rows, healthRow{HealthDelivery: records[key], Key: key, Revision: f.Sequence + 1, Due: old.Due})
	}
	a.value = changes
	a.planning = nil
	return nil
}

func (a *adminCommand) healthPass(t *store.PagedTx, c *paged.Cursor) (bool, error) {
	changes := a.value.(*healthChanges)
	if c.Ordinal == uint64(len(changes.rows)) {
		if changes.imported {
			return true, t.Delete(store.Settings, contract.HealthDeliveries)
		}
		return true, nil
	}
	row := changes.rows[c.Ordinal]
	c.Ordinal++
	key := healthKey(row.Key)
	var old healthRow
	err := readJSON(t.Batch().View(), key, &old)
	if err == nil && old.Key != row.Key {
		return false, command.ErrConflict
	}
	if err != nil && !errors.Is(err, paged.ErrMissing) {
		return false, err
	}
	if row.ID == "" {
		return false, t.Batch().Delete(key)
	}
	return false, putJSON(t.Batch(), key, row)
}

// Return one due obligation. Only the caller on the leader invokes the
// hook, after this read has released the generation.
func (e *executor) nextHealth(ctx context.Context, at time.Time) (contract.HealthDelivery, command.Event, error) {
	var next healthRow
	err := e.data.ReadControl(ctx, func(v *paged.View) error {
		return eachHealth(v, func(row healthRow) error {
			if row.Ready(at, row.Due) && (next.ID == "" || row.Key < next.Key) {
				next = row
			}
			return nil
		})
	})
	if err != nil || next.ID == "" {
		return contract.HealthDelivery{}, command.Event{}, err
	}
	return next.HealthDelivery, next.event(), nil
}

func (a *adminCommand) healthResult(t *store.PagedTx, f command.Facts) (bool, error) {
	b := t.Batch()
	observed := a.event
	observed.Success = 0
	key := maintenanceKey(healthRows, observed.Ordinal)
	var row healthRow
	err := readJSON(b.View(), key, &row)
	if errors.Is(err, paged.ErrMissing) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if row.event() != observed || row.Opened && !row.Closing {
		return true, nil
	}
	due, keep := row.RecordResult(time.Unix(0, f.Clock).UTC(), a.event.Success == 1)
	if !keep {
		return true, b.Delete(key)
	}
	row.Due = due
	return true, putJSON(b, key, row)
}
