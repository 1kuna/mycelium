package myce

import (
	"maps"
	"reflect"
	"testing"
	"time"
)

func TestObservationRetentionDropsOnlyUnreadRows(t *testing.T) {
	q, clock, m := learnedMemoryFixture(t)
	named := func(name string) Spec {
		s := cpuSpec(1, 0)
		s.Name = name
		return s
	}
	constrained := func(r *Result) {
		r.Success = false
		r.MemoryPeak.Constrained = true
		r.MemoryPeak.Events = &MemoryEventCounts{Max: 1}
	}
	old := runMemory(t, q, clock, m, named("old"), 2, func(r *Result) {
		r.StoragePeak = &AttemptStoragePeak{ScratchBytes: 4, ManagedBytes: 4, AllocationUnit: 1,
			Samples: 2, Complete: true, Source: managedStorageSource}
	})
	if old.StorageEnvelope == nil || old.StorageEnvelope.Key == nil {
		t.Fatal("old command did not receive a storage key")
	}
	oldStorageID := identityHash(old.StorageEnvelope.Key)
	// A constrained failure after an accepted run leaves provenance on its row.
	runMemory(t, q, clock, m, named("limited"), 2, nil)
	runMemory(t, q, clock, m, named("limited"), 6, constrained)
	forbidden := WorkObservation{Key: ObservationKey{Work: "synthetic-forbidden"}, Forbidden: true, RecordedAt: clock.Now()}
	if err := q.update(func() error {
		q.touchCatalog("work_observations/" + identityHash(forbidden.Key))
		q.s.WorkObservations[identityHash(forbidden.Key)] = forbidden
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	rows := len(q.s.WorkObservations)
	storageRows := maps.Clone(q.s.StorageObservations)
	if got := storageRows[oldStorageID]; got.Managed.Samples != 1 || got.Managed.Peak != 4 {
		t.Fatalf("old command did not record a usable storage sample: %+v", got)
	}

	clock.Advance(workCurveMaxAge + time.Hour)
	check(t, q, m, nil)
	fresh := runMemory(t, q, clock, m, named("fresh"), 2, nil)
	if err := q.Tick(); err != nil {
		t.Fatal(err)
	}
	q = reopenQueue(t, q, clock)
	check(t, q, m, nil)
	if got := len(q.s.WorkObservations); got != rows+1 {
		t.Fatalf("want valid old row retained and the fresh one added: %d rows, had %d", got, rows)
	}
	if got := len(q.s.StorageObservations); got != len(storageRows)+1 {
		t.Fatalf("want the old storage rows and one fresh row: got %d, had %d", got, len(storageRows))
	}
	for id, want := range storageRows {
		if got, ok := q.s.StorageObservations[id]; !ok || !reflect.DeepEqual(got, want) {
			t.Fatalf("storage evidence %s changed across retention: got %+v, want %+v", id, got, want)
		}
	}
	if fresh.StorageEnvelope == nil || fresh.StorageEnvelope.Key == nil {
		t.Fatal("fresh command did not receive a storage key")
	}
	if got := q.s.StorageObservations[identityHash(fresh.StorageEnvelope.Key)]; got.OutputExecution.ID != fresh.ID || got.Output.Samples != 1 {
		t.Fatalf("fresh command did not record output evidence: %+v", got)
	}
	if _, ok := q.s.WorkObservations[identityHash(forbidden.Key)]; !ok {
		t.Fatal("forbidden point dropped; sweeps would retry it")
	}
}
