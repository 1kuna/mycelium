package core

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/internal/paged"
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

// A capacity transition often applies to a whole run of queued jobs.
// Keep one indexed timestamp per row and preserve the original job order.
// Older single-job records decode with an empty continuation.
type capacityRow struct {
	contract.CapacityMiss
	MoreJobs []string `json:"more_jobs,omitempty"`
}

// A live block is read from the current plan. Record its first and last
// observations so a long-lived block stays counted after it clears.
func recordCapacityChanges(w *txn, previous, current contract.Plan) {
	old, next := capacityKeys(previous), capacityKeys(current)
	w.recordBlocks(previous.At, old, next)
	w.recordBlocks(current.At, next, old)
}

func (w *txn) recordBlocks(at time.Time, blocks, unchanged map[missKey]bool) {
	var row capacityRow
	count := 0
	for _, k := range orderedMisses(blocks) {
		if unchanged[k] {
			continue
		}
		if count > 0 && (count == 512 || row.Machine != k.machine || row.Project != k.project || row.Cause != k.cause) {
			w.addCapacity(row)
			count = 0
		}
		if count == 0 {
			row = capacityRow{CapacityMiss: contract.CapacityMiss{At: at, Machine: k.machine, Job: k.job, Cause: k.cause, Project: k.project}}
		} else {
			row.MoreJobs = append(row.MoreJobs, k.job)
		}
		count++
	}
	if count > 0 {
		w.addCapacity(row)
	}
}

func orderedMisses(set map[missKey]bool) []missKey {
	keys := slices.Collect(maps.Keys(set))
	slices.SortFunc(keys, func(a, b missKey) int {
		return cmp.Or(cmp.Compare(a.machine, b.machine), cmp.Compare(a.job, b.job), cmp.Compare(a.cause, b.cause), cmp.Compare(a.project, b.project))
	})
	return keys
}

type capacitySlot struct{ machine, slot string }

type projectSlot struct {
	capacitySlot
	project string // empty for the whole slot's idle time
	cause   string // set only without a project
}

func (s projectSlot) spell(since, through time.Time) contract.CapacityMiss {
	return contract.CapacityMiss{Machine: s.machine, Project: s.project, Slot: s.slot, Cause: s.cause, Since: since, At: through}
}

// Reuse the fleet idle ledger's classified slots and the planner's per-job
// evidence. One slot can be useful to several projects at once. Within a
// project it counts only once even when several jobs or changes could use it.
// The slot itself also runs one spell for the reason it stayed idle.
func projectIdleSlots(p contract.Plan, previous map[projectSlot]time.Time) map[projectSlot]time.Time {
	idle := map[capacitySlot]bool{}
	for _, s := range p.Idle {
		if s.Opportunity {
			idle[capacitySlot{s.Machine, s.Slot}] = true
		}
	}
	next := map[projectSlot]time.Time{}
	keep := func(key projectSlot) { next[key] = cmp.Or(previous[key], p.At) }
	for _, d := range p.DeviceFits {
		if d.Reason != "" {
			keep(projectSlot{capacitySlot: capacitySlot{d.Machine, d.Slot}, cause: d.Reason})
		}
	}
	for _, a := range p.Capacity {
		if a.Project == "" || a.Cause != contract.CapacityVariant && a.Cause != contract.CapacityPin {
			continue
		}
		for _, slot := range a.Slots {
			s := capacitySlot{a.Machine, slot}
			if !idle[s] {
				continue
			}
			keep(projectSlot{capacitySlot: s, project: a.Project})
		}
	}
	return next
}

func orderedSlots(previous map[projectSlot]time.Time) []projectSlot {
	keys := slices.Collect(maps.Keys(previous))
	slices.SortFunc(keys, func(a, b projectSlot) int {
		return cmp.Or(cmp.Compare(a.machine, b.machine), cmp.Compare(a.slot, b.slot), cmp.Compare(a.project, b.project), cmp.Compare(a.cause, b.cause))
	})
	return keys
}

// A project's opportunity is known only up to the last plan that saw it. A
// slot stays idle for its reason until the next plan changes that.
func recordClosedCapacitySpells(w *txn, last, now time.Time, previous, next map[projectSlot]time.Time) {
	for _, slot := range orderedSlots(previous) {
		since, through := previous[slot], last
		if slot.cause != "" {
			through = now
		}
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
	w.addCapacity(capacityRow{CapacityMiss: miss})
}

func (w *txn) addCapacity(miss capacityRow) {
	if w.custody != nil {
		w.custody.Misses = append(w.custody.Misses, miss)
		return
	}
	w.extra = append(w.extra, func(tx *store.Tx) error {
		_, err := tx.Append(store.CapacityMisses, miss, miss.At.UnixNano())
		return err
	})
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
	add := func(miss capacityRow) {
		out = append(out, miss.CapacityMiss)
		for _, id := range miss.MoreJobs {
			miss.Job = id
			out = append(out, miss.CapacityMiss)
		}
	}
	if q.pin != nil {
		err := planRows(q.pin, store.CapacityMisses, func(v *paged.View, n int64) error {
			at, err := readInt(v, store.CapacityMisses, n, "at")
			if err != nil || at < from.UnixNano() || at > through.UnixNano() {
				return err
			}
			var miss capacityRow
			if err := readJSON(v, store.Column(store.CapacityMisses, n, "data"), &miss); err != nil {
				return err
			}
			add(miss)
			return nil
		})
		return out, err
	}
	err := q.read(func(tx *store.Tx) error {
		return tx.Scan(store.CapacityMisses, "at >= ? AND at <= ?", []any{from.UnixNano(), through.UnixNano()}, func(_ string, data []byte) error {
			var miss capacityRow
			if err := json.Unmarshal(data, &miss); err != nil {
				return err
			}
			add(miss)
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
			n, err = tx.Expire(store.CapacityMisses, "n IN (SELECT n FROM capacity_misses WHERE at < ? ORDER BY at,n LIMIT ?)", cutoff.UnixNano(), pruneBatch)
			return err
		})
		if err != nil || n < pruneBatch {
			return err
		}
	}
}
