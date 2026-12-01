package myce

import "testing"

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
