package myce

import (
	"reflect"
	"testing"

	"mycelium/internal/planner"
)

func TestCheckinOffersAllFittingJobs(t *testing.T) {
	q, _ := fixture(t)
	worker := cpuBackfillMachine("worker", 32)
	waiting := make(map[string]bool)
	for range 3 {
		job := spec("experiment")
		job.Resumable = false
		job.Needs = ResourceNeeds{CPUCores: 1, HostMemoryGB: 1, Platform: Platform{Required: []string{"cpu"}}}
		waiting[submit(t, q, job).ID] = true
	}
	reply := check(t, q, worker, nil)
	offered := make(map[string]attemptKey)
	for _, offer := range reply.Attempts {
		if offer.Job == nil || !waiting[offer.ID] {
			t.Fatalf("unexpected offer %+v", offer)
		}
		delete(waiting, offer.ID)
		offered[offer.ID] = jobKey(*offer.Job)
	}
	if len(waiting) != 0 {
		t.Fatalf("check-in offered %d of three fitting jobs", len(reply.Attempts))
	}

	// A lost response must redeliver each reservation with the same attempt.
	retry := check(t, q, worker, nil)
	for _, offer := range retry.Attempts {
		key, ok := offered[offer.ID]
		if offer.Job == nil || !ok || jobKey(*offer.Job) != key {
			t.Fatalf("unexpected reoffer %+v", offer)
		}
		delete(offered, offer.ID)
		if err := q.Started(result(offer.Job, true)); err != nil {
			t.Fatalf("offer %s could not start: %v", offer.ID, err)
		}
	}
	if len(offered) != 0 {
		t.Fatalf("check-in failed to redeliver %d reservations", len(offered))
	}
}

func TestCheckinBatchesOffersAfterRestoredPeersReport(t *testing.T) {
	q, clock := fixture(t)
	worker := cpuBackfillMachine("worker", 32)
	peer := cpuBackfillMachine("peer", 32)
	check(t, q, worker, nil)
	check(t, q, peer, nil)
	for range 3 {
		job := spec("experiment")
		job.Resumable = false
		job.Needs = ResourceNeeds{CPUCores: 1, HostMemoryGB: 1, Platform: Platform{Required: []string{"cpu"}}}
		job.AllowedMachines = []string{worker.ID}
		submit(t, q, job)
	}
	q = reopenQueue(t, q, clock)
	if first := check(t, q, worker, nil); len(first.Attempts) != 1 {
		t.Fatalf("first report during peer reconciliation offered %d jobs", len(first.Attempts))
	}
	check(t, q, peer, nil)
	if next := check(t, q, worker, nil); len(next.Attempts) != 3 {
		t.Fatalf("check-in after reconciliation offered %d of three jobs", len(next.Attempts))
	}
}

func TestProjectPlacementUsesPinnedCommit(t *testing.T) {
	q, clock := fixture(t)
	worker := cpuBackfillMachine("worker", 32)
	check(t, q, worker, nil)
	spec := spec("experiment")
	spec.Resumable = false
	spec.Needs = ResourceNeeds{CPUCores: 1, HostMemoryGB: 1, Platform: Platform{Required: []string{"cpu"}}}
	j := submit(t, q, spec)
	view := q.publishedReads.Load()
	at := clock.Now()
	read := func(view *publishedReadIndex) planner.Plan {
		t.Helper()
		s, offers, err := projectPlacement(t.Context(), view, at)
		if err != nil {
			t.Fatal(err)
		}
		plan := planner.Place(s, observationClock{at})
		for _, start := range plan.Starts {
			if offer := offers[plannerRoute{start.Job, start.Machine, start.Variant}]; offer.job == nil || offer.target == nil {
				t.Fatalf("no projected offer for %+v", start)
			}
		}
		return plan
	}

	pinned := read(view)
	if len(pinned.Starts) != 1 || pinned.Starts[0].Job != j.ID {
		t.Fatalf("published waiting job has no offer: %+v", pinned)
	}
	reply := check(t, q, worker, nil)
	if len(reply.Attempts) != 1 || reply.Attempts[0].ID != j.ID {
		t.Fatalf("check-in did not agree with projection: %+v", reply.Attempts)
	}
	if latest := read(q.publishedReads.Load()); len(latest.Starts) != 0 {
		t.Fatalf("published assignment is still waiting: %+v", latest)
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if again := read(view); !reflect.DeepEqual(again, pinned) {
		t.Fatalf("pinned plan changed during a later writer turn: %+v", again)
	}
}
