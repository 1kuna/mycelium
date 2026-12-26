package api

import (
	"strconv"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestWatchBatchRefreshesAtSameObservationCount(t *testing.T) {
	var runs []contract.Observation
	for i := range 4 {
		for _, machine := range []string{"one", "one", "two"} {
			runs = append(runs, contract.Observation{
				Job: strconv.Itoa(len(runs)), Work: "sample", Machine: machine,
				Outcome: contract.OutcomeAccepted, Run: 10 * time.Second,
				At: t0.Add(time.Duration(i+1) * 10 * time.Second),
			})
		}
	}
	w := &Watch{}
	snap := contract.Snapshot{Now: t0.Add(time.Minute)}
	first := seePicture(t, w, snap, contract.Plan{}, runs)
	if first.Done.Batch == nil || first.Done.Batch.Jobs != 12 {
		t.Fatalf("initial batch: %+v", first.Done.Batch)
	}
	rotated := append([]contract.Observation{}, runs[1:]...)
	rotated = append(rotated, contract.Observation{Job: "other", At: snap.Now})
	snap.Now = snap.Now.Add(time.Second)
	second := seePicture(t, w, snap, contract.Plan{}, rotated)
	if second.Done.Batch == nil || second.Done.Batch.Jobs != 11 {
		t.Fatalf("batch after retention: %+v", second.Done.Batch)
	}
}
