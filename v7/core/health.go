package core

import (
	"encoding/json"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

type missKey struct{ machine, job, cause, project string }

func capacityKeys(p contract.Plan) map[missKey]bool {
	keys := make(map[missKey]bool, len(p.Capacity))
	for _, a := range p.Capacity {
		keys[missKey{a.Machine, a.Job, a.Cause, a.Project}] = true
	}
	return keys
}

// A live block is read from the current plan. Record its first and last
// observations so a long-lived block stays counted after it clears.
func recordCapacityChanges(w *txn, previous, current contract.Plan) {
	old, next := capacityKeys(previous), capacityKeys(current)
	for k := range old {
		if !next[k] {
			w.recordCapacity(contract.CapacityMiss{At: previous.At, Machine: k.machine, Job: k.job, Cause: k.cause, Project: k.project})
		}
	}
	for k := range next {
		if !old[k] {
			w.recordCapacity(contract.CapacityMiss{At: current.At, Machine: k.machine, Job: k.job, Cause: k.cause, Project: k.project})
		}
	}
}

type capacitySlot struct{ machine, slot string }

type projectSlot struct {
	capacitySlot
	project string
}

func (s projectSlot) spell(since, through time.Time) contract.CapacityMiss {
	return contract.CapacityMiss{Machine: s.machine, Project: s.project, Slot: s.slot, Since: since, At: through}
}

// Reuse the fleet idle ledger's classified slots and the planner's per-job
// evidence. One slot can be useful to several projects at once. Within a
// project it counts only once even when several jobs or changes could use it.
func projectIdleSlots(p contract.Plan, previous map[projectSlot]time.Time) map[projectSlot]time.Time {
	idle := map[capacitySlot]bool{}
	for _, s := range p.Idle {
		if s.Opportunity {
			idle[capacitySlot{s.Machine, s.Slot}] = true
		}
	}
	next := map[projectSlot]time.Time{}
	for _, a := range p.Capacity {
		if a.Project == "" {
			continue
		}
		for _, slot := range a.Slots {
			s := capacitySlot{a.Machine, slot}
			if !idle[s] {
				continue
			}
			key := projectSlot{s, a.Project}
			since := previous[key]
			if since.IsZero() {
				since = p.At
			}
			next[key] = since
		}
	}
	return next
}

func recordClosedCapacitySpells(w *txn, through time.Time, previous, next map[projectSlot]time.Time) {
	for slot, since := range previous {
		if _, open := next[slot]; !open && through.After(since) {
			w.recordCapacity(slot.spell(since, through))
		}
	}
}

func appendCapacity(tx *store.Tx, miss contract.CapacityMiss) error {
	_, err := tx.Append(store.CapacityMisses, miss, miss.At.UnixNano())
	return err
}

func (w *txn) recordCapacity(miss contract.CapacityMiss) {
	if w.custody != nil {
		w.custody.Misses = append(w.custody.Misses, miss)
		return
	}
	w.extra = append(w.extra, func(tx *store.Tx) error { return appendCapacity(tx, miss) })
}

// RecordStoreRefusal records a request rejected before it had a job ID.
func (q *Queue) RecordStoreRefusal(machine, stage, remedy string, bytes uint64) error {
	_, err := q.maintenance().Write(func(tx *store.Tx) error {
		return appendCapacity(tx, contract.CapacityMiss{
			At: q.clock.Now(), Machine: machine, Cause: contract.CapacityDisk, Refusal: stage, Remedy: remedy, Bytes: bytes,
		})
	})
	return err
}

func (q *Queue) CapacityHistory(from, through time.Time) ([]contract.CapacityMiss, error) {
	return q.local().capacityHistory(from, through)
}

func (q queueView) capacityHistory(from, through time.Time) ([]contract.CapacityMiss, error) {
	var out []contract.CapacityMiss
	err := q.read(func(tx *store.Tx) error {
		return tx.Scan(store.CapacityMisses, "at >= ? AND at <= ?", []any{from.UnixNano(), through.UnixNano()}, func(_ string, data []byte) error {
			var miss contract.CapacityMiss
			if err := json.Unmarshal(data, &miss); err != nil {
				return err
			}
			out = append(out, miss)
			return nil
		})
	})
	return out, err
}

func (q *Queue) pruneCapacity(db pruningStore) error {
	cutoff := q.clock.Now().Add(-contract.CapacityWindow)
	for {
		var n int64
		_, err := db.Write(func(tx *store.Tx) (err error) {
			n, err = tx.Exec(store.CapacityMisses, "n IN (SELECT n FROM capacity_misses WHERE at < ? LIMIT ?)", cutoff.UnixNano(), pruneBatch)
			return err
		})
		if err != nil || n < pruneBatch {
			return err
		}
	}
}
