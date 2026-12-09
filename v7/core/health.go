package core

import (
	"encoding/json"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

type missKey struct{ machine, job, cause string }

func capacityKeys(p contract.Plan) map[missKey]bool {
	keys := make(map[missKey]bool, len(p.Capacity))
	for _, a := range p.Capacity {
		keys[missKey{a.Machine, a.Job, a.Cause}] = true
	}
	return keys
}

// A live block is read from the current plan. Record its first and last
// observations so a long-lived block stays counted after it clears.
func recordCapacityChanges(w *txn, previous, current contract.Plan) {
	old, next := capacityKeys(previous), capacityKeys(current)
	for k := range old {
		if !next[k] {
			w.recordCapacity(contract.CapacityMiss{At: previous.At, Machine: k.machine, Job: k.job, Cause: k.cause})
		}
	}
	for k := range next {
		if !old[k] {
			w.recordCapacity(contract.CapacityMiss{At: current.At, Machine: k.machine, Job: k.job, Cause: k.cause})
		}
	}
}

func appendCapacity(tx *store.Tx, miss contract.CapacityMiss) error {
	_, err := tx.Append(store.CapacityMisses, miss, miss.At.UnixNano())
	return err
}

func (w *txn) recordCapacity(miss contract.CapacityMiss) {
	w.extra = append(w.extra, func(tx *store.Tx) error { return appendCapacity(tx, miss) })
}

// RecordStoreRefusal records a request rejected before it had a job ID.
func (q *Queue) RecordStoreRefusal(machine, stage, remedy string, bytes uint64) error {
	_, err := q.db.Write(func(tx *store.Tx) error {
		return appendCapacity(tx, contract.CapacityMiss{
			At: q.clock.Now(), Machine: machine, Cause: contract.CapacityDisk, Refusal: stage, Remedy: remedy, Bytes: bytes,
		})
	})
	return err
}

func (q *Queue) CapacityHistory(from, through time.Time) ([]contract.CapacityMiss, error) {
	var out []contract.CapacityMiss
	err := q.db.Read(func(tx *store.Tx) error {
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

func (q *Queue) pruneCapacity() error {
	cutoff := q.clock.Now().Add(-contract.CapacityWindow)
	for {
		var n int64
		_, err := q.db.Write(func(tx *store.Tx) (err error) {
			n, err = tx.Exec(store.CapacityMisses, "n IN (SELECT n FROM capacity_misses WHERE at < ? LIMIT ?)", cutoff.UnixNano(), pruneBatch)
			return err
		})
		if err != nil || n < pruneBatch {
			return err
		}
	}
}
