package myce

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

func retainedStatusQueue(t testing.TB) *Queue {
	q, clock := fixture(t)
	// Approximately 37 MB JSON, matching retained jobs, keyed answers and registry
	// at the incident. Public status has no reason to copy frozen extension files.
	e := Extension{Name: "retained", Files: map[string][]byte{"fixture": make([]byte, 45<<10)}}
	if err := q.update(func() error {
		q.s.Extensions = map[string]Extension{"retained": e}
		q.touchCatalog("extensions/retained")
		for i := 0; i < 300; i++ {
			id := fmt.Sprintf("retained-%03d", i)
			j := &Job{ID: id, State: "succeeded", ReleaseConfirmed: true, Queued: clock.Now(), Spec: Spec{Name: "retained", Project: "fixture", Needs: ResourceNeeds{Platform: Platform{Any: true}}}, Extensions: []Extension{e}}
			q.putJob(id, j)
			q.putSubmission(id, &submissionRecord{Kind: submissionBinding, JobID: id, Job: j})
		}
		return nil
	}); err != nil {
		t.Fatal(err)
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
	s, err := q.publicStatusSnapshot(nil)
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
	// Check transparent gzip on the page whose row cost the full read taught.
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
	// The default document never reads retained history.
	result := testing.Benchmark(func(b *testing.B) {
		for b.Loop() {
			r := httptest.NewRequest(http.MethodGet, "/api/status", nil)
			r.Header.Set("Authorization", "Bearer test")
			w := httptest.NewRecorder()
			server.Config.Handler.ServeHTTP(w, r)
			if w.Code != http.StatusOK {
				b.Fatal(w.Code)
			}
		}
	})
	t.Logf("retained JSON=%d; %s; %s", len(before), result.String(), result.MemString())
	if result.AllocedBytesPerOp() > 8<<20 {
		t.Fatalf("status copied retained payload: %s", result.MemString())
	}
}

// Pinned reasons survive eviction; cooldown and contact refresh without writes.
func TestStatusPlanRefreshesWithoutWriterTurn(t *testing.T) {
	t.Run("idle worker", func(t *testing.T) {
		q, c := fixture(t)
		check(t, q, machine("worker", "fake"), nil)
		c.Advance(59 * time.Second)
		if before := readStatusOptions(t, q, ""); len(before.Jobs) != 0 || before.Machines[0].Suspect {
			t.Fatal("expected a healthy idle worker before its contact deadline")
		}
		c.Advance(2 * time.Second)
		if summary, machines := readStatusOptions(t, q, ""), readStatusOptions(t, q, "?sections=machines"); !summary.Machines[0].Suspect || !machines.Machines[0].Suspect {
			t.Errorf("after contact deadline: summary suspect=%t, machines suspect=%t", summary.Machines[0].Suspect, machines.Machines[0].Suspect)
		}
	})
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
	rows, _, _, rowsIndex, _ := q.waitIndex().readContext(t.Context(), WaitRequest{IDs: []string{j.ID}})
	until := c.Now().Add(30 * time.Second)
	if err := q.update(func() error {
		q.touchJob(j.ID).HostAvoidance = map[string][]HostAvoidance{hostID(&m): {{Cause: "fixture", Until: until}}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	codes, solves := []string{read(t.Context()).code, read(pinned).code}, q.plans.solves.Load()
	if q.waitReasons(pinRead(t.Context(), rowsIndex), rows); read(pinned).code != "starting" || q.plans.solves.Load() != solves || !strings.HasPrefix(rows[0].Reason, "starting soon") {
		t.Fatalf("an older generation was solved per read or paired with a newer plan: %d solves, wait %q", q.plans.solves.Load()-solves, rows[0].Reason)
	}
	for range planGenerations {
		if err := q.update(func() error { return nil }); err != nil {
			t.Fatal(err)
		}
		read(t.Context())
	}
	short, cancel := context.WithTimeout(pinned, 50*time.Millisecond)
	solves = q.plans.solves.Load()
	got := read(short).code
	cancel()
	if n := q.plans.solves.Load() - solves; got != "starting" || n != 1 {
		t.Fatalf("evicted pin: %q after %d solves, want starting after one solve", got, n)
	}
	for _, step := range []time.Duration{31 * time.Second, 28 * time.Second, 2 * time.Second} { // The last crosses the contact allowance.
		c.Advance(step)
		codes = append(codes, read(t.Context()).code)
	}
	if want := []string{"host_cooldown", "starting", "starting", "starting", "silent"}; !slices.Equal(codes, want) {
		t.Fatalf("plan did not follow its generation and time: %v, want %v", codes, want)
	}
	const section = "?sections=jobs,machines"
	silent := readStatusOptions(t, q, section)
	readStatusOptions(t, q, "")
	index := q.publishedReads.Load()
	_, settle := q.trackWorkerCheckin(m.ID, m.Session, time.Second, true)
	c.Advance(time.Second)
	for _, query := range []string{section, ""} {
		fresh := readStatusOptions(t, q, query)
		if !silent.Machines[0].Suspect || fresh.Machines[0].Suspect || !strings.HasPrefix(fresh.Jobs[0].Reason, "starting soon") || q.publishedReads.Load() != index {
			t.Fatalf("pending contact did not refresh inventory and reason together: %s, suspect=%t, reason=%q", query, fresh.Machines[0].Suspect, fresh.Jobs[0].Reason)
		}
	}
	settle(false)
	c.Advance(planMaxAge)
	blocked := &planSolve{done: make(chan struct{})}
	q.plans.plans[q.planKey(q.publishedReads.Load(), q.contactRevision.Load())] = blocked
	get := func(path string, d time.Duration) (*httptest.ResponseRecorder, time.Duration) {
		ctx, cancel := context.WithTimeout(t.Context(), d)
		defer cancel()
		r := httptest.NewRequest("GET", path, nil).WithContext(ctx)
		r.Header = http.Header{"Authorization": {"Bearer test"}, "X-Myce-Request-Budgets": {requestBudgetProtocol}, "X-Myce-Transport-Deadline": {time.Now().Add(d / 5).Format(time.RFC3339Nano)}}
		w, started := httptest.NewRecorder(), time.Now()
		(API{Queue: q, Token: "test"}).Handler().ServeHTTP(w, r)
		return w, time.Since(started)
	}
	refreshing, held := make(chan struct{}), make(chan struct{})
	first := sync.OnceFunc(func() { close(refreshing) })
	q.observeRead = func(string) { first() } // The first read holds the cache refresh.
	go func() { get("/api/status", time.Second); close(held) }()
	<-refreshing
	for _, path := range []string{"/api/status", "/api/status?jobs=active&sections=jobs", "/api/status?detail=full", "/api/jobs/" + j.ID + "?view=wait"} {
		if w, took := get(path, 250*time.Millisecond); w.Code != 200 || !strings.Contains(w.Body.String(), "refresh in progress") || took > 150*time.Millisecond {
			t.Errorf("%s under a blocked solve: %d after %s: %.300s", path, w.Code, took, w.Body.String())
		}
	}
	<-held
	close(blocked.done)
	if _, err := q.PauseJob(j.ID, PauseJobRequest{Reason: "fixture pause"}); err != nil {
		t.Fatal(err)
	}
	if waits, _, _, _, err := q.waitIndex().readContext(t.Context(), WaitRequest{IDs: []string{j.ID}}); err != nil || !strings.HasSuffix(waits[0].Reason, "next: myce resume "+j.ID+" when it should run") {
		t.Fatalf("paused wait lost its action: %+v %v", waits, err)
	}
}
