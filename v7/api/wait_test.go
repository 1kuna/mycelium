package api

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"mycelium/v7/contract"
)

type countedWaitQueue struct {
	*fakeQueue
	reads atomic.Int64
}

func (q *countedWaitQueue) Wait(ctx context.Context, r contract.WaitRequest) (contract.WaitReply, error) {
	q.reads.Add(1)
	return q.fakeQueue.Wait(ctx, r)
}

func TestWaitIgnoresUnrelatedJobChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const clients = 100
		q := &countedWaitQueue{fakeQueue: fixtureQueue()}
		h := Handler(q, fakeBlobs{}, Options{Token: token})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		replies := make(chan *httptest.ResponseRecorder, clients)
		for range clients {
			go func() {
				req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/api/wait",
					strings.NewReader(`{"ids":["example"],"after":{"example":3},"seconds":30}`))
				req.Header.Set("Authorization", "Bearer "+token)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				replies <- rec
			}()
		}
		synctest.Wait()
		initial := q.reads.Load()
		if initial != clients || q.subscribers() != 1 {
			t.Fatalf("initial reads/subscriptions = %d/%d", initial, q.subscribers())
		}
		for i := 1; i <= 50; i++ {
			q.publish(contract.Event{Kind: "job", Job: fmt.Sprintf("other-%d", i), Revision: 1})
			synctest.Wait()
			if i == 1 || i == 10 || i == 50 {
				t.Logf("extra reads after %d unrelated changes: %d", i, q.reads.Load()-initial)
			}
		}
		if reads := q.reads.Load() - initial; reads != 0 {
			t.Errorf("unrelated mutations caused %d additional queue reads", reads)
		}

		job, err := q.find("example-job-id")
		if err != nil {
			t.Fatal(err)
		}
		job.Revision++
		q.put(job)
		q.publish(contract.Event{Kind: "job", Job: job.ID, Revision: job.Revision})
		synctest.Wait()
		if len(replies) != clients {
			t.Fatalf("the matching event woke %d of %d clients", len(replies), clients)
		}
		for range clients {
			rec := <-replies
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"revision":4`) {
				t.Fatalf("wait replied with %d: %s", rec.Code, rec.Body.String())
			}
		}
	})
}
