package myce

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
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

// Reads take reasons from the plan of the generation they read. Time-only
// changes (a cooldown, a worker's contact allowance) refresh it with no writer
// turn; a solve that misses the read or transport deadline answers "refresh in
// progress"; a paused job's wait keeps its lifecycle action.
func TestStatusPlanRefreshesWithoutWriterTurn(t *testing.T) {
	q, c := fixture(t)
	m := machine("worker", "fake")
	check(t, q, m, nil)
	j := submit(t, q, spec("experiment"))
	read := func(ctx context.Context) *Hold {
		got, f, err := q.jobSnapshotRead(j.ID, ctx)
		if err != nil || got.Hold == nil || f == nil || (f.PlanAgeSeconds == nil) != f.PlanRefreshing {
			t.Fatal("receipt without a hold or plan freshness", err)
		}
		return got.Hold
	}
	pinned := pinRead(t.Context(), q.publishedReads.Load())
	until := c.Now().Add(30 * time.Second)
	if err := q.update(func() error {
		q.touchJob(j.ID).HostAvoidance = map[string][]HostAvoidance{hostID(&m): {{Cause: "fixture", Until: until}}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	codes := []string{read(pinned).code, read(t.Context()).code}
	for _, step := range []time.Duration{31 * time.Second, 28 * time.Second, 2 * time.Second} { // The last crosses the contact allowance.
		c.Advance(step)
		codes = append(codes, read(t.Context()).code)
	}
	if want := []string{"starting", "host_cooldown", "starting", "starting", "silent"}; !slices.Equal(codes, want) {
		t.Fatalf("plan did not follow its generation and time: %v, want %v", codes, want)
	}
	if c.Advance(planMaxAge); q.freshPlan() != nil {
		t.Fatal("an expired plan stayed readable without a solve")
	}
	q.plans.done = make(chan struct{}) // A solve that never finishes.
	ctx, cancel := context.WithTimeout(t.Context(), 250*time.Millisecond)
	defer cancel()
	short, cancelShort := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancelShort()
	if r, err := q.ResolveContext(short, ResolveRequest{Spec: spec("experiment")}); err != nil || r.Hold == nil || r.Hold.code != "refreshing" || read(short).code != "refreshing" {
		t.Fatalf("resolve or status dropped the refresh: %+v %v", r.Hold, err)
	}
	for _, path := range []string{"/api/status", "/api/status?jobs=active&sections=jobs", "/api/status?detail=full", "/api/jobs/" + j.ID + "?view=wait"} {
		r := httptest.NewRequest("GET", path, nil).WithContext(ctx)
		r.Header = http.Header{"Authorization": {"Bearer test"}, "X-Myce-Request-Budgets": {requestBudgetProtocol}, "X-Myce-Transport-Deadline": {time.Now().Add(50 * time.Millisecond).Format(time.RFC3339Nano)}}
		w, started := httptest.NewRecorder(), time.Now()
		if (API{Queue: q, Token: "test"}).Handler().ServeHTTP(w, r); w.Code != 200 || !strings.Contains(w.Body.String(), "refresh in progress") || time.Since(started) > 150*time.Millisecond {
			t.Errorf("%s under a blocked solve: %d after %s: %.300s", path, w.Code, time.Since(started), w.Body.String())
		}
	}
	close(q.plans.done)
	q.plans.done = nil
	if _, err := q.PauseJob(j.ID, PauseJobRequest{Reason: "fixture pause"}); err != nil {
		t.Fatal(err)
	}
	if waits, _, _, err := q.waitIndex().readContext(t.Context(), WaitRequest{IDs: []string{j.ID}}); err != nil || !strings.HasSuffix(waits[0].Reason, "next: myce resume "+j.ID+" when it should run") {
		t.Fatalf("paused wait lost its action: %+v %v", waits, err)
	}
}
