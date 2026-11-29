package myce

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestAttemptStopTimelineWireDowngrade(t *testing.T) {
	calls, applied := 0, 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		var fields map[string]json.RawMessage
		if err := json.NewDecoder(r.Body).Decode(&fields); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/json")
		if _, present := fields["stop_timeline"]; present {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"code":"request_invalid","error":"unknown field"}`))
			return
		}
		applied++
		_, _ = w.Write([]byte(`{}`))
	}))
	defer server.Close()
	wire := &atomic.Bool{}
	wire.Store(true) // The worker learned the capability before the queue changed.
	client := Client{URL: server.URL, stopTimelineWire: wire}
	observed := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	saved := Result{StopTimeline: &AttemptStopTimeline{SignalSentAt: &observed}}
	if err := client.Call(context.Background(), "POST", "/api/workers/complete", &saved, nil); err != nil {
		t.Fatal(err)
	}
	if calls != 2 || applied != 1 || wire.Load() || saved.StopTimeline == nil {
		t.Fatal("downgrade changed the saved result or applied twice", calls, applied)
	}
}
