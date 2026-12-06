package myce

import (
	"context"
	"encoding/json"
	"testing"
)

const defaultStatusJobs = 100 // synthetic page capacity, not a runtime default

func setStatusTestCapacity(q *Queue) {
	q.requestBudgets.memory = func(context.Context) (int64, error) {
		return 256 << 20, nil
	}
}

func readStatusOptions(t *testing.T, q *Queue, query string) Snapshot {
	t.Helper()
	if query == "" {
		query = "?view=snapshot" // the summary snapshot; the default is CompactStatus
	}
	var s Snapshot
	if err := json.Unmarshal([]byte(statusViewResponse(t, q, "/api/status"+query)), &s); err != nil {
		t.Fatal(err)
	}
	return s
}
