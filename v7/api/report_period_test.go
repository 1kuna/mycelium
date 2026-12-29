package api

import (
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestRecentCompletionReportsStopAtTheQueueTime(t *testing.T) {
	now := time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)
	future := now.Add(time.Hour)
	recent := now.Add(-time.Second)
	d := drawDone(&seen{snap: contract.Snapshot{Now: now}, runs: []contract.Observation{
		{Job: "recent", Outcome: contract.OutcomeAccepted, At: recent, Run: time.Second},
		{Job: "future", Outcome: contract.OutcomeAccepted, At: future, Run: time.Second},
	}}, nil)
	if d.Today != 1 || d.Seconds != 1 || len(d.Recent) != 1 || d.Recent[0].ID != "recent" {
		t.Errorf("rolling day = %+v, want only the recent run", d)
	}
}
