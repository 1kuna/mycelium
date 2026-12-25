package core

import (
	"cmp"
	"context"
	"encoding/json"
	"maps"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// HolderMachine is one that could hold a copy of the queue (#1176).
type HolderMachine struct {
	ID   string
	Fit  bool // its kind and its owner allow it
	Here bool // it is up, with room bytes free
}

// QueueTakesOver reports whether the owner lets a copy take over by itself.
func (q *Queue) QueueTakesOver() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return !q.policy.QueueManual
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

// sealedSetting is the rule the stored rows were last sealed by.
const sealedSetting = "core.sealed"

// sealRule names the projects whose work is private: an owner who says where a
// project's files may be kept means its records too.
func sealRule(p contract.Policy) (names []string, private func(string) bool) {
	on := p.StoredOn
	return slices.Sorted(maps.Keys(on)), func(project string) bool { _, ruled := on[project]; return ruled }
}

// SealAll rewrites a database nobody else has open: private work sealed before
// its first copy, or, with open set, readable again after the last.
func SealAll(ctx context.Context, db *store.DB, open bool) error {
	var doc store.PolicyDoc
	var was json.RawMessage
	if err := db.Read(func(tx *store.Tx) error {
		if _, err := tx.Get(store.Settings, sealedSetting, &was); err != nil {
			return err
		}
		_, err := tx.Get(store.Policies, "policy", &doc)
		return err
	}); err != nil {
		return err
	}
	if open && was == nil {
		return nil
	}
	p, err := parsePolicy([]byte(doc.Text()))
	if err != nil {
		return err
	}
	names, private := sealRule(p)
	db.Seal().Rule(private)
	if err := db.Reseal(ctx, open); err != nil {
		return err
	}
	if _, err := db.Write(func(tx *store.Tx) error {
		if open {
			return tx.Delete(store.Settings, sealedSetting)
		}
		return tx.Put(store.Settings, sealedSetting, names)
	}); err != nil || open {
		return err
	}
	return db.Compact()
}

// KeepSealed seals what a new rule covers, beside the queue's work. Copies made
// before keep the text until its pages are written again, which this does.
func (q *Queue) KeepSealed(ctx context.Context) error {
	if q.db.Seal() == nil {
		return nil
	}
	for {
		q.mu.Lock()
		names, _ := sealRule(q.policy)
		q.mu.Unlock()
		var was []string
		if err := q.read(func(tx *store.Tx) error { _, err := tx.Get(store.Settings, sealedSetting, &was); return err }); err != nil {
			return err
		}
		if !slices.Equal(names, was) {
			if err := q.db.Reseal(ctx, false); err != nil {
				return err
			}
			if _, err := q.db.Write(func(tx *store.Tx) error { return tx.Put(store.Settings, sealedSetting, names) }); err != nil {
				return err
			}
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-q.clock.After(10 * time.Second):
		}
	}
}
