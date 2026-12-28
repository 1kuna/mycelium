package client

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"mycelium/v7/feedback"
)

func TestFeedbackRequiresCompleteReceipt(t *testing.T) {
	t.Parallel()
	report := feedback.Report{Submission: "test", Version: "test",
		Observation: feedback.Observation{Outcome: "build", Observed: "stopped", Impact: "job delayed"}}
	for _, tc := range []struct {
		name   string
		suffix string
	}{
		{name: "complete"},
		{name: "oversize with trailing data", suffix: strings.Repeat(" ", 1024) + "{}"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			queue := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(feedback.Receipt{ID: report.ID(), State: "received"})
				fmt.Fprint(w, tc.suffix)
			}))
			defer queue.Close()
			c, err := New(Config{Queue: queue.URL, Token: "test-token"})
			if err != nil {
				t.Fatal(err)
			}
			err = c.SendFeedback(t.Context(), report)
			if (err == nil) != (tc.suffix == "") {
				t.Fatalf("unexpected send result: %v", err)
			}
		})
	}
}
