package core

import (
	"maps"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

func TestRetentionReportExclusionsAndFinishAge(t *testing.T) {
	now := time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC)
	cutoff := now.Add(-RecordRetention)
	image := newRetentionControl()
	add := func(row int64, id, parent string, state contract.JobState, finish *time.Time) {
		image.jobs[row] = retentionJob{job: &pagedJob{Job: store.Job{ID: id, Parent: parent, State: state, FinishedAt: finish}}}
	}
	old := now.Add(-10 * 24 * time.Hour)
	latest := now.Add(-2 * time.Hour)
	older := now.Add(-40 * 24 * time.Hour)
	add(1, "mixed", "", contract.StateSucceeded, &old)
	add(2, "live", "mixed", contract.StateQueued, nil)
	add(3, "cutoff", "mixed", contract.StateSucceeded, &cutoff)
	add(4, "new", "", contract.StateSucceeded, &latest)
	add(5, "older", "new", contract.StateSucceeded, &older)
	add(6, "referenced", "", contract.StateSucceeded, &old)
	image.named[linkDigest("referenced")] = 1
	add(7, "receipt", "", contract.StateSucceeded, &old)
	image.completion["receipt"] = map[int64]retentionDelivery{1: {finished: latest}}
	add(8, "uncertain", "", contract.StateSucceeded, nil)
	add(9, "old", "", contract.StateSucceeded, &older)
	add(10, "broken-family", "", contract.StateSucceeded, &old)

	summary := summarizeRetention(image, nil, cutoff, map[string]bool{"old": true}, map[string]bool{"broken-family": true})
	if summary.families != 7 || summary.members != 10 {
		t.Fatalf("family/member totals: %+v", summary)
	}
	wantExcluded := map[string]exclusionCount{
		"not_terminal":                {1, 3, 1},
		"finished_at_or_after_cutoff": {2, 5, 2},
		"live_reference":              {1, 1, 1},
		"attempts_or_receipts":        {1, 1, 1},
		"other":                       {2, 2, 1},
	}
	if !maps.Equal(summary.excluded, wantExcluded) {
		t.Fatalf("exclusions: got %+v, want %+v", summary.excluded, wantExcluded)
	}
	wantAges := map[string]int{"under_1d": 1, "7d_to_14d": 3, "30d_or_older": 1, "unknown": 1}
	if !maps.Equal(summary.ages, wantAges) {
		t.Fatalf("finish ages: got %+v, want %+v", summary.ages, wantAges)
	}
}
