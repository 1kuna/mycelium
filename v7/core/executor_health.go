package core

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"maps"
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/store"
)

// The deployed health and witness keys share this owner. Keep both wire keys.
const healthRows = retentionEvidence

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

// Both records were persisted as maintenance owner 10. Health rows use
// only the sequence, while witnesses use a second word of the ID digest.
func healthRowKey(k paged.Key) bool {
	return k.Space == paged.Maintenance && k.Owner == healthRows && k.Seq != 0 && k.Ordinal == 0
}

func newHealthSelection() *paged.KeySelection {
	return paged.NewKeySelection(maintenanceKey(healthRows, 1),
		paged.Key{Space: paged.Maintenance, Owner: healthRows, Seq: math.MaxUint64, Ordinal: math.MaxUint64}, healthRowKey)
}

func (e *executor) eachHealth(v *paged.View, visit func(healthRow) error) error {
	return e.health.Each(v, func(key paged.Key) error {
		row, err := readHealthRow(v, key)
		if errors.Is(err, errWitnessKey) {
			return nil
		}
		if err != nil {
			return err
		}
		return visit(row)
	})
}

var errWitnessKey = errors.New("health key holds a retention witness")

func readHealthRow(v *paged.View, key paged.Key) (healthRow, error) {
	var record struct {
		healthRow
		retentionWitness
	}
	if err := readJSON(v, key, &record); err != nil {
		return healthRow{}, err
	}
	row := record.healthRow
	// The witness digest's second word can be zero. In that case validate
	// the witness identity before skipping the otherwise ambiguous key.
	if record.retentionWitness.validAt(key) && row.Key == "" && row.ID == "" {
		return healthRow{}, errWitnessKey
	}
	if healthKey(row.Key) != key || row.Key == "" || row.ID == "" || row.Revision == 0 || row.Failures < 0 {
		return healthRow{}, paged.ErrCorrupt
	}
	return row, nil
}

// Project the same machine, live job and retained job facts that the
// standalone hook sees. The producer contributes only the timer.
// Alerts read live jobs and machines. A finished job record carries no
// machine, so retained jobs can't raise one; the pass reads none of them.
func (e *executor) prepareHealth(a *adminCommand, v *paged.View, q *Queue, alerts func(contract.View) []contract.Alert, f command.Facts) error {
	view, _ := q.liveView(q.clock.Now(), f.Sequence)
	view.ResultRetention = q.resultRetention()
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
	if err := e.eachHealth(v, func(row healthRow) error {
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
	old, err := readHealthRow(t.Batch().View(), key)
	if errors.Is(err, errWitnessKey) || err == nil && old.Key != row.Key {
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
		return e.eachHealth(v, func(row healthRow) error {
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
	row, err := readHealthRow(b.View(), key)
	if errors.Is(err, paged.ErrMissing) || errors.Is(err, errWitnessKey) {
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
