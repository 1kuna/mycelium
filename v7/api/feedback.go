package api

import (
	"net/http"

	"mycelium/v7/feedback"
	"mycelium/v7/feedback/state"
)

func (s *server) feedback(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var report feedback.Report
	if feedback.Decode(http.MaxBytesReader(w, r.Body, feedback.BodyLimit), &report) != nil ||
		report.Validate() != nil || len(s.o.Token) >= 8 && report.Contains(s.o.Token) {
		fail(w, refusal(http.StatusBadRequest, "feedback_invalid"))
		return
	}
	receipt, err := state.Record(r.Context(), s.o.FeedbackDir, report)
	if err != nil {
		fail(w, refusal(http.StatusServiceUnavailable, "feedback_unavailable"))
		return
	}
	reply(w, receipt)
}
