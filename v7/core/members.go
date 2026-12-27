package core

import (
	"cmp"
	"maps"
	"slices"

	"mycelium/v7/contract"
)

// HolderMachine is one that could hold a copy of the queue (#1176).
type HolderMachine struct {
	ID   string
	Fit  bool // its kind and its owner allow it
	Here bool // it is up, with room bytes free
}

// QueueHolders lists the fleet with the best machine for a copy first. One that
// someone works at, or that keeps no data, holds none.
func (q *Queue) QueueHolders(room uint64) []HolderMachine {
	q.mu.Lock()
	defer q.mu.Unlock()
	type ranked struct {
		HolderMachine
		storage bool
		free    uint64
	}
	var all []ranked
	for _, id := range slices.Sorted(maps.Keys(q.machines)) {
		m := q.machines[id]
		inv := m.rec.Inventory
		r := ranked{HolderMachine: HolderMachine{ID: id}, storage: inv.StorageRole == contract.StorageMachine}
		r.Fit = !inv.Personal && !m.sample.Owner.Personal && (inv.Role == "" || inv.Role == "node") && inv.Kind.OS != "windows" &&
			inv.RetainsData(m.rec.InteractiveReserveGB) && !m.rec.Leaving && !slices.Contains(q.policy.QueueNever, id)
		for _, d := range m.sample.Disk {
			if d.StateRoot {
				r.free = d.FreeBytes
			}
		}
		r.Here = !m.lastSeen.IsZero() && !m.lost && !m.away && m.rec.Off == "" && r.free >= room
		all = append(all, r)
	}
	slices.SortStableFunc(all, func(a, b ranked) int {
		if a.storage != b.storage {
			if a.storage {
				return -1
			}
			return 1
		}
		return cmp.Compare(b.free, a.free)
	})
	out := make([]HolderMachine, len(all))
	for i, r := range all {
		out[i] = r.HolderMachine
	}
	return out
}

// MayStore reports whether everyone a file was stored for lets machine keep it.
func (q *Queue) MayStore(owners map[string]int, machine string) bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	return q.policy.Stores(owners, machine)
}

// FilesBarredFrom lists the files whose owners don't let machine store them.
func (q *Queue) FilesBarredFrom(machine string) (map[string]bool, error) {
	all, err := q.OwnedFiles()
	q.mu.Lock()
	p := q.policy
	q.mu.Unlock()
	out := map[string]bool{}
	for _, f := range all {
		if !p.Stores(f.For, machine) {
			out[f.SHA256] = true
		}
	}
	return out, err
}
