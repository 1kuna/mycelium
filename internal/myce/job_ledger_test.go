package myce

import (
	"fmt"
	"testing"
)

func ledgerCustody(t *testing.T, q *Queue, j *Job, id, phase string) {
	t.Helper()
	if err := q.NativeCustody(NativeCustodyReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: j.Machine, Session: j.Session, ProcessID: fmt.Sprintf("exec-%d", j.Attempt), CustodyID: id, Phase: phase}); err != nil {
		t.Fatal(err)
	}
}
