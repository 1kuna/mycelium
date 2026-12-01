package myce

import (
	"testing"
)

func storageFixture(t *testing.T) (*Queue, *fakeClock, Machine, Spec, FileRef) {
	t.Helper()
	q, clock := fixture(t)
	if err := q.ConfigureFileStore(t.TempDir(), 1<<20, true); err != nil {
		t.Fatal(err)
	}
	c := deliveryClient(t, q)
	_, source := retentionUpload(t, c, "frozen source")
	_, out := retentionUpload(t, c, "1234")
	m := cpuMachine("storage-worker", "storage-host", "cpu", 8, 32)
	check(t, q, m, nil)
	s := cpuSpec(1, 1)
	s.Name, s.Project = "storage-profile", "synthetic"
	s.Files = FileManifest{".myce-source.tar": source}
	s.Outputs = map[string]string{"a": "results", "b": "results"}
	return q, clock, m, s, out
}
func storageResult(j *Job, ref FileRef, n uint64) Result {
	r := result(j, true)
	host := 1.0
	r.MemoryPeak = &AttemptMemoryPeak{HostGB: &host}
	r.StoragePeak = &AttemptStoragePeak{ScratchBytes: n, ManagedBytes: n, Files: 2, AllocationUnit: 1, Samples: 2, Complete: true, Source: managedStorageSource}
	r.OutputRefs = FileManifest{"a": ref, "b": ref}
	return r
}
func onlyStorage(t *testing.T, q *Queue) StorageObservation {
	t.Helper()
	if len(q.s.StorageObservations) != 1 {
		t.Fatalf("storage observations: %+v", q.s.StorageObservations)
	}
	for _, p := range q.s.StorageObservations {
		return p
	}
	panic("unreachable")
}

func storageRestart(t *testing.T, q *Queue, clock Clock) *Queue {
	t.Helper()
	root, limit, checkpoints := q.files.root, q.files.limit, true
	reopened := memoryFactsRestart(t, q, clock)
	if err := reopened.ConfigureFileStore(root, limit, checkpoints); err != nil {
		t.Fatal(err)
	}
	return reopened
}
