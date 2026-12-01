package myce

import (
	"strings"
	"testing"
)

func memoryFactsRestart(t *testing.T, q *Queue, clock Clock) *Queue {
	t.Helper()
	path, root := strings.TrimSuffix(q.lock.Name(), ".lock"), q.root
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(path, root, clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	return reopened
}

// #210: a first constrained observation has no comparable learned point. It
// must still survive SQLite reload and job GET, without becoming a learned peak.
