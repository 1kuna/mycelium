package myce

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
)

const defaultStatusJobs = 100 // synthetic page capacity, not a runtime default

func setStatusTestCapacity(q *Queue) {
	q.requestBudgets.lanes = 1
	q.requestBudgets.rowTime = 1
	q.requestBudgets.controlTime = defaultStatusJobs
	q.requestBudgets.memory = func(context.Context) (int64, error) {
		return 256 << 20, nil
	}
}

func readStatusOptions(t *testing.T, q *Queue, query string) Snapshot {
	t.Helper()
	if query == "" {
		query = "?view=snapshot" // the summary snapshot; the default is CompactStatus
	}
	r := httptest.NewRequest("GET", "/api/status"+query, nil)
	r.Header.Set("Authorization", "Bearer test")
	w := httptest.NewRecorder()
	API{Queue: q, Token: "test"}.Handler().ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatalf("%s: %d %s", query, w.Code, w.Body.String())
	}
	var s Snapshot
	if err := json.Unmarshal(w.Body.Bytes(), &s); err != nil {
		t.Fatal(err)
	}
	return s
}
