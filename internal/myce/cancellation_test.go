package myce

import (
	"testing"
)

func cancelAck(t *testing.T, q *Queue, id string) Cancellation {
	t.Helper()
	a, err := q.CancelJob(id)
	if err != nil {
		t.Fatal(err)
	}
	if !a.WillNotRun || a.JobID == nil || *a.JobID != id {
		t.Fatalf("ack: %+v", a)
	}
	return a
}

func reopenCancellationQueue(t *testing.T, q *Queue, c Clock) *Queue {
	t.Helper()
	var path string
	if err := q.db.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
		t.Fatal(err)
	}
	root := q.root
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, root, c)
	if err != nil {
		t.Fatal(err)
	}
	reopened.fileRetention, reopened.logRetention = q.fileRetention, q.logRetention
	reopened.rebuildRecords()
	t.Cleanup(func() { reopened.Close() })
	return reopened
}
