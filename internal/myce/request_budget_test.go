package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func budgetHost(q *Queue, memory int64, cpus int) {
	q.requestBudgets.memory = func(context.Context) (int64, error) { return memory, nil }
	q.requestBudgets.lanes = cpus + 1
}

// Match the retained-job count in upgrade-compat. Cold status reads preflight
// each immutable record before decoding it; field metadata must not be rebuilt
// for every JSON key in every retained execution.
func BenchmarkJSONAllocationCostHistory(b *testing.B) {
	job := &Job{ID: "retained-00000", Spec: Spec{Name: "retained", Project: "upgrade-compat", Priority: "experiment"}, State: "succeeded", Attempt: 1, ReleaseConfirmed: true}
	job.Spec.Run.Command = []string{"echo", "retained"}
	data, err := json.Marshal(job)
	if err != nil {
		b.Fatal(err)
	}
	target := reflect.TypeFor[*Job]()
	b.ReportAllocs()
	b.SetBytes(6286 * int64(len(data)))
	b.ResetTimer()
	var charged int64
	for range b.N {
		charged = 0
		for range 6286 {
			cost, err := jsonAllocationCost(data, target, math.MaxInt64)
			if err != nil {
				b.Fatal(err)
			}
			charged += cost
		}
	}
	b.ReportMetric(float64(charged), "charged-B")
}

func TestJSONAllocationCostFieldMetadata(t *testing.T) {
	type Item struct{ Payload [64]byte }
	type Embedded struct {
		Items []Item `json:"items,omitempty"`
	}
	type Shape struct {
		*Embedded
		// Accounting has always used the first EqualFold match, including an
		// earlier anonymous field, rather than preferring a later exact spelling.
		Other   []byte `json:"ITEMS"`
		Ignored []Item `json:"-"`
		hidden  []Item
		Kelvin  []Item `json:"K"`
	}
	base := int64(reflect.TypeFor[Shape]().Size())
	item := int64(reflect.TypeFor[Item]().Size())
	for _, tc := range []struct {
		name, data string
		cost       int64
	}{
		{"anonymous", `{"items":[{},{}]}`, base + 4*item},
		{"case collision", `{"ITEMS":[{}]}`, base + 2*item},
		{"anonymous name", `{"Embedded":{"items":[{}]}}`, base + int64(reflect.TypeFor[Embedded]().Size()) + 2*item},
		{"ignored", `{"Ignored":[{}],"hidden":[{}],"unknown":[{}]}`, base},
		{"unicode fold", `{"K":[{}]}`, base + 2*item},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cost, err := jsonAllocationCost([]byte(tc.data), reflect.TypeFor[*Shape](), math.MaxInt64)
			if err != nil || cost != tc.cost {
				t.Fatalf("charge=%d, want %d: %v", cost, tc.cost, err)
			}
			if _, err := jsonAllocationCost([]byte(tc.data), reflect.TypeFor[*Shape](), tc.cost-1); err == nil {
				t.Fatal("underfunded allocation accepted")
			}
		})
	}
}

func TestRequestBudgetInventoryGrowthAndOlderPeer(t *testing.T) {
	for _, host := range []struct {
		name        string
		ram         int64
		cpus, tools int
	}{
		{"tiny-two-host-installation", 128 << 20, 2, 100000},
		{"large-installation", 128 << 30, 32, 450000},
	} {
		t.Run(host.name, func(t *testing.T) {
			q, clock := fixture(t)
			budgetHost(q, host.ram, host.cpus)
			peers := 2
			if host.cpus > 2 {
				peers = 128
			}
			for i := range peers {
				other := machine(fmt.Sprintf("peer-%d", i), "fake")
				q.s.Machines[other.ID] = &other
			}
			names := make([]string, host.tools)
			for i := range names {
				names[i] = fmt.Sprintf("inventory-tool-%08d", i)
			}
			m := machine("budget-worker", "fake")
			m.ToolInventory = map[string][]string{"": names}
			payload := Checkin{Machine: m, AttemptProtocol: keyedAttemptProtocol}
			data, err := json.Marshal(payload)
			if err != nil {
				t.Fatal(err)
			}
			oldLimit := 1 << 20
			if host.tools > 100000 {
				oldLimit = 8 << 20
			}
			if len(data) <= oldLimit {
				t.Fatal("growth fixture does not cross old ceiling", len(data))
			}
			// The legacy worker shape has no budget/inventory-delta fields. It must join
			// the current queue without interpreting any new JSON fields or headers.
			w := httptest.NewRecorder()
			r := httptest.NewRequest("POST", "/api/workers/checkin", bytes.NewReader(data))
			r.Header.Set("Authorization", "Bearer test")
			r.Header.Set("X-Myce-Start-Gate", startGateProtocol)
			API{q, "test"}.Handler().ServeHTTP(w, r)
			if w.Code != 200 {
				t.Fatal(w.Code, w.Body.String())
			}
			if w.Header().Get("X-Myce-Request-Budgets") != requestBudgetProtocol {
				t.Fatal("missing negotiation advertisement")
			}
			got := q.s.Machines[m.ID]
			if got == nil || got.LastSeen != clock.Now() {
				t.Fatal("worker contact lost")
			}
			if q.requestBudgets.held != 0 {
				t.Fatal("request memory charge leaked")
			}
		})
	}
}

type unreadBody struct{}

func (unreadBody) Read([]byte) (int, error) { panic("oversize advertised body was read") }
func (unreadBody) Close() error             { return nil }

func TestRequestBudgetHostileAndDecodedExpansion(t *testing.T) {
	t.Run("wire-size-and-sparse-struct", func(t *testing.T) {
		q, _ := fixture(t)
		budgetHost(q, 128<<10, 1)
		handler := API{q, "test"}.Handler()
		r := httptest.NewRequest("POST", "/api/jobs", nil)
		r.Body = unreadBody{}
		r.ContentLength = math.MaxInt64
		r.Header.Set("Authorization", "Bearer test")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 413 || !strings.Contains(w.Body.String(), "fitting wire bytes=") {
			t.Fatal(w.Code, w.Body.String())
		}
		limit, err := strconv.ParseInt(w.Header().Get("X-Myce-Max-Body-Bytes"), 10, 64)
		if err != nil || limit <= 0 {
			t.Fatal("missing fitting size")
		}
		// Chunked input cannot evade the same headroom allowance.
		r = httptest.NewRequest("POST", "/api/jobs", strings.NewReader(strings.Repeat(" ", int(limit+1))))
		r.ContentLength = -1
		r.Header.Set("Authorization", "Bearer test")
		w = httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		if w.Code != 413 {
			t.Fatal(w.Code, w.Body.String())
		}
		// Wire-small arrays of sparse large structs are refused before typed decoding.
		var sparse struct{ Rows []struct{ Memory [4096]byte } }
		data := `{"Rows":[` + strings.TrimSuffix(strings.Repeat("{},", 100), ",") + `]}`
		r = httptest.NewRequest("POST", "/fixture", strings.NewReader(data))
		w = httptest.NewRecorder()
		r, finish, err := q.withRequestBudget(w, r)
		if err != nil {
			t.Fatal(err)
		}
		err = decodeBudget(w, r, &sparse)
		finish()
		var refusal *HTTPError
		if !errors.As(err, &refusal) || refusal.Status != 413 || len(sparse.Rows) != 0 {
			t.Fatal("decoded expansion was allocated", err)
		}
		if q.requestBudgets.held != 0 {
			t.Fatal("failed decode leaked capacity")
		}
	})
	t.Run("custom-decoders", func(t *testing.T) {
		for _, shape := range []string{
			`{"needs":{"platform":[BODY]}}`,
			`{"needs":{"gpu":{"devices":[BODY]}}}`,
		} {
			q, _ := fixture(t)
			budgetHost(q, 128<<10, 1)
			data := strings.Replace(shape, "BODY", strings.TrimSuffix(strings.Repeat("[],", 600), ","), 1)
			r := httptest.NewRequest("POST", "/api/jobs", strings.NewReader(data))
			r.Header.Set("Authorization", "Bearer test")
			w := httptest.NewRecorder()
			API{q, "test"}.Handler().ServeHTTP(w, r)
			if w.Code != 413 || !strings.Contains(w.Body.String(), "request_too_large") {
				t.Fatal("custom decoder bypassed preflight", w.Code, w.Body.String())
			}
		}
	})
}

func TestRequestBudgetSharedCapacityAndRecovery(t *testing.T) {
	var available int64 = 1200
	b := requestBudgets{memory: func(context.Context) (int64, error) { return available, nil }, lanes: 1}
	n, _ := b.capacity(t.Context())
	first := requestAllocation{budgets: &b, limit: n}
	n, _ = b.capacity(t.Context())
	second := requestAllocation{budgets: &b, limit: n}
	if !first.charge(900) || second.charge(900) {
		t.Fatal("concurrent requests overcommitted")
	}
	first.close()
	if !second.charge(900) {
		t.Fatal("completion did not release capacity")
	}
	second.close()
	available = 120
	small, _ := b.capacity(t.Context())
	available = 120000
	large, _ := b.capacity(t.Context())
	if large != 1000*small {
		t.Fatal("capacity did not follow host pressure", small, large)
	}
	// Startup/GC pressure can leave zero measured capacity on any installation.
	// Refuse before reading the body, then accept the same request after recovery.
	q, _ := fixture(t)
	for _, endpoint := range []struct{ method, path string }{
		{"POST", "/api/wait"}, {"POST", "/api/jobs"}, {"GET", "/api/status"},
	} {
		budgetHost(q, 0, 1)
		r := httptest.NewRequest(endpoint.method, endpoint.path, nil)
		r.Header.Set("Authorization", "Bearer test")
		r.Body = unreadBody{}
		r.ContentLength = 1
		w := httptest.NewRecorder()
		API{q, "test"}.Handler().ServeHTTP(w, r)
		if w.Code != 503 || !strings.Contains(w.Body.String(), `"code":"request_capacity_unavailable"`) {
			t.Fatalf("zero capacity misreported for %s: %d %s", endpoint.path, w.Code, w.Body.String())
		}
		if q.requestBudgets.held != 0 {
			t.Fatal("capacity refusal leaked an allocation")
		}
	}
	budgetHost(q, 64<<20, 1)
	r := httptest.NewRequest("GET", "/api/status", nil)
	r.Header.Set("Authorization", "Bearer test")
	w := httptest.NewRecorder()
	API{q, "test"}.Handler().ServeHTTP(w, r)
	if w.Code != 200 {
		t.Fatal("capacity recovery did not restore service", w.Code, w.Body.String())
	}
}

func TestRequestBudgetBatchAndNegotiatedDeadline(t *testing.T) {
	q, clock := fixture(t)
	budgetHost(q, 64<<20, 2)
	ids := make([]string, 600)
	for i := range ids {
		ids[i] = fmt.Sprintf("budget-job-%08d", i)
		q.s.Jobs[ids[i]] = &Job{ID: ids[i], State: "succeeded"}
	}
	data, _ := json.Marshal(WaitRequest{IDs: ids})
	r := httptest.NewRequest("POST", "/api/wait", bytes.NewReader(data))
	r.Header.Set("Authorization", "Bearer test")
	w := httptest.NewRecorder()
	API{q, "test"}.Handler().ServeHTTP(w, r)
	var reply WaitReply
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &reply) != nil || len(reply.Jobs) != len(ids) {
		t.Fatal(w.Code, w.Body.String())
	}
	q.requestBudgets.recordControl(100 * time.Millisecond)
	r = httptest.NewRequest("POST", "/api/wait", nil)
	r.Header.Set("X-Myce-Request-Budgets", requestBudgetProtocol)
	r.Header.Set("X-Myce-Transport-Deadline", clock.Now().Add(3*time.Second).Format(time.RFC3339Nano))
	d, err := q.requestBudgets.waitDuration(r, 100, clock.Now())
	if err != nil || d != 2900*time.Millisecond {
		t.Fatal(d, err)
	}
	clock.Advance(4 * time.Second)
	d, err = q.requestBudgets.waitDuration(r, 100, clock.Now())
	if err != nil || d != 0 {
		t.Fatal("expired transport deadline renewed", d, err)
	}
	// Unknown/older protocols keep their explicit wait intent; no new JSON fields.
	r.Header.Set("X-Myce-Request-Budgets", "unknown-protocol")
	d, err = q.requestBudgets.waitDuration(r, 100, clock.Now())
	if err != nil || d != 100*time.Second {
		t.Fatal(d, err)
	}
	_, err = q.requestBudgets.waitDuration(r, math.MaxInt, clock.Now())
	if err == nil {
		t.Fatal("duration overflow accepted")
	}
}

type blockedBudgetWriter struct {
	*httptest.ResponseRecorder
	entered, release chan struct{}
}

func (w *blockedBudgetWriter) Write(p []byte) (int, error) {
	close(w.entered)
	<-w.release
	return w.ResponseRecorder.Write(p)
}

func TestRequestBudgetProjection(t *testing.T) {
	t.Run("held-through-response", func(t *testing.T) {
		q, _ := fixture(t)
		budgetHost(q, 128<<10, 1)
		job := &Job{ID: "projection-ledger", State: "succeeded", ReleaseConfirmed: true}
		for i := range 100 {
			job.LedgerEntries = append(job.LedgerEntries, JobLedgerEntry{Sequence: i + 1, Reason: strings.Repeat("r", 200)})
		}
		q.s.Jobs[job.ID] = job
		handler := API{q, "test"}.Handler()
		request := func() *http.Request {
			r := httptest.NewRequest("GET", "/api/jobs/"+job.ID+"/ledger?limit=100", nil)
			r.Header.Set("Authorization", "Bearer test")
			return r
		}
		first := &blockedBudgetWriter{httptest.NewRecorder(), make(chan struct{}), make(chan struct{})}
		done := make(chan struct{})
		go func() { handler.ServeHTTP(first, request()); close(done) }()
		<-first.entered
		q.requestBudgets.mu.Lock()
		held := q.requestBudgets.held
		q.requestBudgets.mu.Unlock()
		if held == 0 {
			close(first.release)
			<-done
			t.Fatal("projection/encoding was not charged")
		}
		second := httptest.NewRecorder()
		handler.ServeHTTP(second, request())
		q.requestBudgets.mu.Lock()
		peak := q.requestBudgets.held
		q.requestBudgets.mu.Unlock()
		close(first.release)
		<-done
		if peak > 128<<10 {
			t.Fatal("concurrent projections exceeded headroom", peak)
		}
		var page JobLedgerPage
		if first.Code != 200 || json.Unmarshal(first.Body.Bytes(), &page) != nil || len(page.Entries) >= 100 || !page.HasMore {
			t.Fatal("variable-sized rows were not paged", first.Code, len(page.Entries))
		}
		if second.Code != 200 && second.Code != 503 {
			t.Fatal("wrong pressure response", second.Code, second.Body.String())
		}
		if q.requestBudgets.held != 0 {
			t.Fatal("projection charge survived response")
		}
	})
	t.Run("cached-peer-and-unavailable-capacity", func(t *testing.T) {
		q, _ := fixture(t)
		budgetHost(q, 64<<20, 2)
		handler := API{q, "test"}.Handler()
		request := func(negotiated bool) *httptest.ResponseRecorder {
			r := httptest.NewRequest("GET", "/api/status", nil)
			r.Header.Set("Authorization", "Bearer test")
			if negotiated {
				r.Header.Set("X-Myce-Request-Budgets", requestBudgetProtocol)
				r.Header.Set("X-Myce-Max-Response-Bytes", "1")
			}
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			return w
		}
		if w := request(false); w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		if w := request(true); w.Code != 503 || !strings.Contains(w.Body.String(), "projection_capacity_exceeded") || !strings.Contains(w.Body.String(), "fitting bytes=1") {
			t.Fatal("cached peer capacity bypass", w.Code, w.Body.String())
		}
		q.requestBudgets.memory = func(context.Context) (int64, error) { return 0, errors.New("private measurement failure") }
		w := request(false)
		if w.Code != 503 || !strings.Contains(w.Body.String(), "request_capacity_unavailable") || !strings.Contains(w.Body.String(), "fitting bytes=0") || strings.Contains(w.Body.String(), "private") {
			t.Fatal("capacity refusal lost or unsanitized", w.Code, w.Body.String())
		}
	})
	t.Run("cached-receipt", func(t *testing.T) {
		q, _ := fixture(t)
		budgetHost(q, 64<<20, 1)
		job := &Job{ID: "cached-receipt", State: "succeeded", ReleaseConfirmed: true, Spec: Spec{Name: strings.Repeat("x", 10000)}}
		q.s.Jobs[job.ID] = job
		handler := API{q, "test"}.Handler()
		request := func() *httptest.ResponseRecorder {
			r := httptest.NewRequest("GET", "/api/jobs/"+job.ID, nil)
			r.Header.Set("Authorization", "Bearer test")
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			return w
		}
		if w := request(); w.Code != 200 {
			t.Fatal(w.Code, w.Body.String())
		}
		budgetHost(q, 64<<10, 1)
		if w := request(); w.Code != 503 || !strings.Contains(w.Body.String(), "projection_capacity_exceeded") {
			t.Fatal("cached receipt escaped shared capacity", w.Code, w.Body.String())
		}
		if q.requestBudgets.held != 0 {
			t.Fatal("receipt capacity leaked")
		}
	})
	t.Run("explicit-page-need", func(t *testing.T) {
		q, c := fixture(t)
		budgetHost(q, 256<<20, 1)
		// A slow prior snapshot and cheap control update used to collapse every
		// history request to one row, even when the caller requests a fitting page.
		q.requestBudgets.recordControl(time.Microsecond)
		q.requestBudgets.recordProjection(1, int(reflect.TypeFor[Job]().Size()), time.Second)
		for _, id := range []string{"first", "second", "third"} {
			q.s.Jobs[id] = &Job{ID: id, State: "succeeded", ReleaseConfirmed: true, Queued: c.Now()}
		}
		s := readStatusOptions(t, q, "?jobs=all&limit=3")
		if len(s.Jobs) != 3 || s.JobsPage.NextBefore != "" {
			t.Fatalf("fitting requested page truncated: %+v", s.JobsPage)
		}
	})
	t.Run("row-sample-excludes-fleet-envelope", func(t *testing.T) {
		q, c := fixture(t)
		budgetHost(q, 256<<20, 1)
		q.s.Jobs["sample"] = &Job{ID: "sample", State: "queued", Queued: c.Now(), Spec: Spec{Project: "sample", Run: RunSpec{Command: []string{strings.Repeat("omitted-payload", 4096)}}}}
		snapshot := readStatusOptions(t, q, "?jobs=all&limit=1")
		data, err := json.Marshal(snapshot.Jobs)
		if err != nil {
			t.Fatal(err)
		}
		q.requestBudgets.mu.Lock()
		row := q.requestBudgets.rowBytes
		q.requestBudgets.mu.Unlock()
		if row != int64(len(data)) {
			t.Fatalf("job sample includes independent fleet/usage work: got %d, job bytes %d", row, len(data))
		}
		q.requestBudgets.mu.Lock()
		q.requestBudgets.rowBytes = int64(reflect.TypeFor[Job]().Size())
		q.requestBudgets.mu.Unlock()
		ctx := context.WithValue(t.Context(), peerResponseBudgetKey{}, int64(3*reflect.TypeFor[Job]().Size()))
		limit, err := q.requestBudgets.pageLimit(ctx, reflect.TypeFor[Job](), 100)
		if err != nil || limit != 1 {
			t.Fatal("requested page bypassed physical peer capacity", limit, err)
		}
	})
}

func TestRequestBudgetExtensionInputs(t *testing.T) {
	t.Run("folder-grows-during-read", func(t *testing.T) {
		folder := t.TempDir()
		for _, name := range []string{"a", "b"} {
			if err := os.WriteFile(filepath.Join(folder, name), []byte("x"), 0600); err != nil {
				t.Fatal(err)
			}
		}
		reads := 0
		_, err := readExtensionFolder(folder, 100, func(_ string, remaining int64) ([]byte, error) { reads++; return make([]byte, remaining), nil }, nil)
		if err == nil || reads != 1 {
			t.Fatal("second growing file exceeded aggregate allowance", reads, err)
		}
	})
	t.Run("measurement-failure", func(t *testing.T) {
		b := requestBudgets{memory: func(context.Context) (int64, error) { return 0, errors.New("private unavailable source") }}
		n, err := extensionByteLimitFrom(&b)
		var api *HTTPError
		if n != 0 || !errors.As(err, &api) || api.Status != 503 || api.Code != "request_capacity_unavailable" {
			t.Fatalf("measurement failure became a payload size: %d %v", n, err)
		}
	})
}

func TestRequestBudgetMeasurement(t *testing.T) {
	t.Run("one-caller-cancels", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entered, release := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			b := requestBudgets{memory: func(ctx context.Context) (int64, error) {
				if calls.Add(1) != 1 {
					return 0, errors.New("duplicate measurement")
				}
				close(entered)
				select {
				case <-release:
					return 64 << 20, nil
				case <-ctx.Done():
					return 0, ctx.Err()
				}
			}}
			ctx, cancel := context.WithCancel(t.Context())
			first, second := make(chan error, 1), make(chan error, 1)
			go func() { _, err := b.capacity(ctx); first <- err }()
			<-entered
			go func() { _, err := b.capacity(t.Context()); second <- err }()
			synctest.Wait()
			cancel()
			synctest.Wait()
			close(release)
			if err := <-second; err != nil {
				t.Fatal("independent cleanup inherited observer cancellation", err)
			}
			if err := <-first; !errors.Is(err, context.Canceled) {
				t.Fatal("cancelled observer did not return its own context error", err)
			}
			if calls.Load() != 1 {
				t.Fatal("overlapping requests did not share one measurement")
			}
		})
	})
	t.Run("last-caller-cancels", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entered, exited := make(chan struct{}), make(chan struct{})
			var calls atomic.Int32
			b := requestBudgets{memory: func(ctx context.Context) (int64, error) {
				if calls.Add(1) == 1 {
					close(entered)
					<-ctx.Done()
					close(exited)
					return 0, ctx.Err()
				}
				return 64 << 20, nil
			}}
			ctx, cancel := context.WithCancel(t.Context())
			result := make(chan error, 1)
			go func() { _, err := b.capacity(ctx); result <- err }()
			<-entered
			cancel()
			if err := <-result; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			<-exited
			n, err := b.capacity(t.Context())
			if err != nil || n <= 0 {
				t.Fatal("new caller inherited abandoned measurement", n, err)
			}
		})
	})
}
