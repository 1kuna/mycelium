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
	stage := &contract.PipelineJob{Pipeline: "sample", Stage: "work", Task: "item"}
	v := contract.View{At: now, Jobs: []contract.Job{
		{State: contract.StateSucceeded, Pipeline: stage, FinishedAt: &recent},
		{State: contract.StateSucceeded, Pipeline: stage, FinishedAt: &future},
	}}
	rows := pipelineStatus(v, "")
	if len(rows) != 1 || rows[0].PerMinute != 1 {
		t.Errorf("recent pipeline rate = %+v, want one item per minute", rows)
	}

	d := drawDone(&seen{snap: contract.Snapshot{Now: now}, runs: []contract.Observation{
		{Job: "recent", Outcome: contract.OutcomeAccepted, At: recent, Run: time.Second},
		{Job: "future", Outcome: contract.OutcomeAccepted, At: future, Run: time.Second},
	}}, nil)
	if d.Today != 1 || d.Seconds != 1 || len(d.Recent) != 1 || d.Recent[0].ID != "recent" {
		t.Errorf("rolling day = %+v, want only the recent run", d)
	}
}
