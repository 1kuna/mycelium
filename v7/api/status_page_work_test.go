package api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

const statusPageBacklog = 2500

func TestStatusPageOnlyProjectsReturnedJobs(t *testing.T) {
	v := contract.View{At: t0, Jobs: make([]contract.Job, statusPageBacklog)}
	for i := range v.Jobs {
		v.Jobs[i] = statusPageJob(i)
	}
	s := &server{}
	query := statusQuery{jobs: "all", project: "example", limit: 50}
	allocs := testing.AllocsPerRun(3, func() {
		doc := s.document(v, query)
		if doc.JobsPage.Total != statusPageBacklog || doc.JobsPage.Returned != 50 ||
			doc.JobsPage.NextBefore != "job-00049" || len(doc.Jobs) != 50 ||
			doc.Jobs[0].ID != "job-00000" || doc.Counts["waiting"] != statusPageBacklog {
			t.Fatalf("wrong status page: %+v", doc.JobsPage)
		}
	})
	// The page can allocate its own rows and sorting storage. It should
	// stay well below one individual allocation per queued job.
	if allocs >= statusPageBacklog {
		t.Fatalf("50 rows required %.0f allocations for %d queued jobs", allocs, statusPageBacklog)
	}
}

func statusPageJob(i int) contract.Job {
	return contract.Job{
		ID: fmt.Sprintf("job-%05d", i), State: contract.StateQueued,
		Queued: t0.Add(-time.Duration(i) * time.Second),
		Spec:   contract.Spec{Name: "process batch", Project: "example", Run: contract.RunSpec{Command: []string{"example"}}},
	}
}

func BenchmarkStatusPageWithQueue(b *testing.B) {
	path := filepath.Join(b.TempDir(), "queue.db")
	clock := contract.NewFakeClock(t0)
	db, err := store.Open(path, clock)
	if err != nil {
		b.Fatal(err)
	}
	_, err = db.Write(func(tx *store.Tx) error {
		for i := range statusPageBacklog + 1000 {
			j := statusPageJob(i)
			row := store.Job{ID: j.ID, State: j.State, Spec: j.Spec, Queued: j.Queued, Revision: 1}
			if i >= statusPageBacklog {
				finished := j.Queued.Add(time.Second)
				row.State, row.FinishedAt = contract.StateSucceeded, &finished
			}
			if err := tx.PutJob(&row); err != nil {
				return err
			}
		}
		return nil
	})
	closeErr := db.Close()
	if err != nil || closeErr != nil {
		b.Fatalf("seed disposable queue: %v, close: %v", err, closeErr)
	}
	q, err := core.Open(core.Config{
		DB: path, Clock: clock, Planner: plan.New(),
		Variants: func(contract.Spec, *contract.Extension) ([]contract.Variant, error) { return nil, nil },
		Register: func(e contract.Extension) (contract.Extension, error) { return e, nil },
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := q.Close(); err != nil {
			b.Error(err)
		}
	})
	handler := Handler(q, fakeBlobs{}, Options{Token: "fixture-token"})
	req := httptest.NewRequest(http.MethodGet, "/api/status?jobs=all&project=example&limit=50", nil)
	req.Header.Set("Authorization", "Bearer fixture-token")
	for b.Loop() {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			b.Fatalf("status %d: %s", w.Code, w.Body)
		}
	}
}
