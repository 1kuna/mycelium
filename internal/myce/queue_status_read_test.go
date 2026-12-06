package myce

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func retainedStatusQueue(t testing.TB) *Queue {
	t.Helper()
	clock := &fakeClock{now: time.Date(2026, 10, 22, 0, 0, 0, 0, time.UTC)}
	q, err := Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), clock)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	// Approximately 37 MB JSON, matching retained jobs, keyed answers and registry
	// at the incident. Public status has no reason to copy frozen extension files.
	e := Extension{Name: "retained", Files: map[string][]byte{"fixture": make([]byte, 45<<10)}}
	q.s.Submissions = map[string]*submissionRecord{}
	q.s.Extensions = map[string]Extension{"retained": e}
	for i := 0; i < 300; i++ {
		id := fmt.Sprintf("retained-%03d", i)
		j := &Job{ID: id, State: "succeeded", Queued: clock.Now(), Spec: Spec{Name: "retained", Project: "fixture", Needs: ResourceNeeds{Platform: Platform{Any: true}}}, Extensions: []Extension{e}}
		q.s.Jobs[id] = j
		q.s.Submissions[id] = &submissionRecord{Kind: submissionBinding, JobID: id, Job: j}
	}
	return q
}

func TestQueueStatusReadsDoNotWriteRetainedHistory(t *testing.T) {
	q := retainedStatusQueue(t)
	setStatusTestCapacity(q)
	before, _ := marshalQueueState(t, q)
	// Any persistence attempt now fails; status still has to work.
	if _, err := q.db.Exec("PRAGMA query_only=ON"); err != nil {
		t.Fatal(err)
	}
	s, err := q.publicSnapshot()
	if err != nil || len(s.Jobs) != 300 {
		t.Fatalf("read-only status failed: %v", err)
	}
	after, _ := marshalQueueState(t, q)
	if string(before) != string(after) {
		t.Fatal("status mutated durable state")
	}
	for _, j := range s.Jobs {
		if len(j.Extensions) > 0 {
			t.Fatal("private retained payload in status")
		}
	}
	// Exercise the stock Go client's transparent gzip support: the realistic
	// history must remain readable without transferring its repetitive JSON.
	// Request the page needed for compression: the full read above teaches real
	// row cost and can legitimately replace the fixture's synthetic timing.
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	req, _ := http.NewRequest(http.MethodGet, fmt.Sprintf("%s/api/status?jobs=recent&limit=%d", server.URL, defaultStatusJobs), nil)
	req.Header.Set("Authorization", "Bearer test")
	response, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var received Snapshot
	if err := json.NewDecoder(response.Body).Decode(&received); err != nil || !response.Uncompressed || len(received.Jobs) != defaultStatusJobs {
		t.Fatalf("compressed read-only status: gzip=%v jobs=%d error=%v", response.Uncompressed, len(received.Jobs), err)
	}
	result := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			if _, err := q.publicSnapshot(); err != nil {
				b.Fatal(err)
			}
		}
	})
	t.Logf("retained JSON=%d; %s; %s", len(before), result.String(), result.MemString())
	if result.AllocedBytesPerOp() > 8<<20 {
		t.Fatalf("status copied retained payload: %s", result.MemString())
	}
}

func BenchmarkQueueStatusRetainedHistory(b *testing.B) {
	q := retainedStatusQueue(b)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := q.publicSnapshot(); err != nil {
			b.Fatal(err)
		}
	}
}

// Reads take reasons from the published plan. A cooldown that ends between
// commits changes the reason with no writer turn, and a solve that misses the
// read deadline answers "refresh in progress" instead of holding the reader.
func TestStatusPlanRefreshesWithoutWriterTurn(t *testing.T) {
	q, c := fixture(t)
	m := machine("worker", "fake")
	check(t, q, m, nil)
	j := submit(t, q, spec("experiment"))
	if err := q.update(func() error {
		q.touchJob(j.ID).HostAvoidance = map[string][]HostAvoidance{hostID(&m): {{Cause: "fixture", Until: c.Now().Add(time.Minute)}}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	read := func(ctx context.Context) (*Job, *SnapshotFreshness) {
		t.Helper()
		got, freshness, err := q.jobSnapshotRead(j.ID, ctx)
		if err != nil || got.Hold == nil || freshness == nil {
			t.Fatal("receipt without a hold or freshness", err)
		}
		return got, freshness
	}
	if got, _ := read(t.Context()); got.Hold.code != "host_cooldown" || got.Hold.Expires == nil {
		t.Fatalf("hold before the cooldown ends = %+v", got.Hold)
	}
	c.Advance(2 * time.Minute)
	if got, f := read(t.Context()); got.Hold.code == "host_cooldown" || f.PlanAgeSeconds == nil || *f.PlanAgeSeconds != 0 {
		t.Fatalf("the cooldown's end did not refresh the plan: %+v %+v", got.Hold, f)
	}
	// The published solve overlays live contact; holding that lock blocks it.
	q.contactMu.Lock()
	c.Advance(time.Minute)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	got, f := read(ctx)
	cancel()
	q.contactMu.Unlock()
	if got.Hold.Reason != "refresh in progress" || !f.PlanRefreshing {
		t.Fatalf("a blocked solve held the read or answered a stale plan: %+v %+v", got.Hold, f)
	}
}
