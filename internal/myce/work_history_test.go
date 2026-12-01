package myce

import (
	"testing"
)

func startObservation(t *testing.T, q *Queue, m Machine, s Spec) Job {
	t.Helper()
	j := submit(t, q, s)
	r := check(t, q, m, nil)
	if r.Job == nil || r.Job.ID != j.ID {
		t.Fatalf("not assigned: %+v", r)
	}
	if err := q.Started(Result{Machine: r.Job.Machine, Session: r.Job.Session, Execution: Execution{ID: j.ID, Attempt: r.Job.Attempt}}); err != nil {
		t.Fatal(err)
	}
	return *r.Job
}
