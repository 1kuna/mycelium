package myce

import (
	"testing"
)

// Memory-learning fixtures model a native worker with an actual attempt guard.
// cpuMachine itself also serves admission-only and unenforced host tests.
func guardedCPUMachine(id, host, backend string, cores int, ram float64) Machine {
	m := cpuMachine(id, host, backend, cores, ram)
	m.MemoryEnforcement = cgroupMemoryEnforcement
	return m
}

func reopenQueue(t *testing.T, q *Queue, clock *fakeClock) *Queue {
	t.Helper()
	var database string
	if err := q.db.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&database); err != nil {
		t.Fatal(err)
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(database, q.root, clock)
	if err != nil {
		t.Fatal(err)
	}
	reopened.fileRetention, reopened.logRetention = q.fileRetention, q.logRetention
	reopened.rebuildRecords()
	t.Cleanup(func() { reopened.Close() })
	fakeCheckpointAvailability(t, reopened, true)
	return reopened
}

// #631: accepted samples of the same plain discrete-GPU command must turn
// its next run into measured work, even when throughput occupancy is unknown.

// A per-item entry with a stated hint never repeats its exact work. After two
// accepted family runs the family bound supersedes the hint; before, it stands.
