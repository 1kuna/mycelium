package myce

import (
	"testing"
)

func runtimeJob(t *testing.T, q *Queue, id string) *Job {
	t.Helper()
	snap, err := q.publicStatusSnapshot(nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, j := range snap.Jobs {
		if j.ID == id {
			return j
		}
	}
	t.Fatal("job absent")
	return nil
}
