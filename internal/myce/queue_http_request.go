package myce

import (
	"context"
	"encoding/json"
	"log"
	"math"
	"math/bits"
	"net/http"
	"sort"
	"sync"
	"time"
)

func requestContext(contexts []context.Context) context.Context {
	if len(contexts) > 0 {
		return contexts[0]
	}
	return context.Background()
}

func requestLock(_ context.Context, mu sync.Locker) func() {
	mu.Lock()
	return mu.Unlock
}

func requestReadLock(_ context.Context, mu interface {
	RLock()
	RUnlock()
}) func() {
	mu.RLock()
	return mu.RUnlock
}

// Observations own no cleanup transaction and can abandon a queued lock wait.
func requestObservationLock(ctx context.Context, mu sync.Locker) (func(), error) {
	if err := lockUploadContext(ctx, mu.Lock, mu.Unlock); err != nil {
		return nil, err
	}
	return mu.Unlock, nil
}

// lockUploadContext takes a queue lock unless ctx ends first, so an
// abandoned request stops waiting. When it gives up, the lock is released
// as soon as the waiting goroutine gets it; nothing runs under it.
func lockUploadContext(ctx context.Context, lock, unlock func()) error {
	if ctx.Done() == nil {
		lock()
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	held := make(chan struct{})
	go func() {
		lock()
		close(held)
	}()
	select {
	case <-held:
	case <-ctx.Done():
		go func() {
			<-held
			unlock()
		}()
		return ctx.Err()
	}
	if err := ctx.Err(); err != nil {
		unlock()
		return err
	}
	return nil
}

func holdMS(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// Per registered route, one bin per bit of a nanosecond duration with the
// exact maximum in each bin: bounded storage, independent of request volume.
type requestLatencies struct {
	mu     sync.Mutex
	routes map[string]*requestLatencySamples
}

type requestLatencySamples struct {
	counts    [64]uint64
	maxima    [64]time.Duration
	count     uint64
	telemetry *telemetryBudget
}

type RequestLatency struct {
	Route   string  `json:"route"`
	Count   uint64  `json:"count"`
	Samples int     `json:"samples"`
	P50MS   float64 `json:"p50_ms"`
	P95MS   float64 `json:"p95_ms"`
	P99MS   float64 `json:"p99_ms"`
}

func (l *requestLatencies) record(route string, duration time.Duration) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.routes == nil {
		l.routes = make(map[string]*requestLatencySamples)
	}
	v := l.routes[route]
	if v == nil {
		v = &requestLatencySamples{telemetry: &telemetryBudget{}}
		l.routes[route] = v
	}
	bin := max(0, bits.Len64(uint64(max(0, duration)))-1)
	v.counts[bin]++
	v.maxima[bin] = max(v.maxima[bin], duration)
	v.count++
	return v.telemetry.admit(duration)
}

func latencyPercentile(total uint64, counts *[64]uint64, maxima *[64]time.Duration, p float64) time.Duration {
	target := uint64(math.Ceil(p * float64(total)))
	var count uint64
	for i, n := range counts {
		if count += n; total > 0 && count >= target {
			return maxima[i]
		}
	}
	return 0
}

// p99 aggregates every completed route except one (the liveness probe itself).
func (l *requestLatencies) p99(exclude string) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	var counts [64]uint64
	var maxima [64]time.Duration
	var total uint64
	for route, v := range l.routes {
		if route != exclude {
			for i := range counts {
				counts[i] += v.counts[i]
				maxima[i] = max(maxima[i], v.maxima[i])
			}
			total += v.count
		}
	}
	return latencyPercentile(total, &counts, &maxima, .99)
}

func (l *requestLatencies) snapshot() []RequestLatency {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]RequestLatency, 0, len(l.routes))
	for route, v := range l.routes {
		p := func(q float64) float64 { return holdMS(latencyPercentile(v.count, &v.counts, &v.maxima, q)) }
		out = append(out, RequestLatency{Route: route, Count: v.count, Samples: int(min(v.count, uint64(math.MaxInt))), P50MS: p(.5), P95MS: p(.95), P99MS: p(.99)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Route < out[j].Route })
	return out
}

type requestResponse struct {
	http.ResponseWriter
	status         int
	rejected       func(code, field string)
	launchConflict *launchConflict
}

func (w *requestResponse) recordRejection(code, field string) {
	if w.rejected != nil {
		w.rejected(code, field)
	}
}

func (w *requestResponse) Unwrap() http.ResponseWriter { return w.ResponseWriter }
func (w *requestResponse) WriteHeader(status int) {
	if status >= 100 && status < 200 {
		w.ResponseWriter.WriteHeader(status)
		return
	}
	if w.status == 0 {
		w.status = status
		w.ResponseWriter.WriteHeader(status)
	}
}
func (w *requestResponse) Write(p []byte) (int, error) {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(p)
}
func (w *requestResponse) Flush() {
	if w.status == 0 {
		w.WriteHeader(http.StatusOK)
	}
	_ = http.NewResponseController(w.ResponseWriter).Flush()
}

// Wall time here is observational: latency percentiles, request health and
// slow-request lines. It never feeds a queue decision.
func (q *Queue) measureRequests(next http.Handler, registered map[string]struct{}) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		started := time.Now()
		requestID := safeLogID(r.Header.Get(logRequestIDHeader))
		if requestID == "" {
			requestID = ID()
		}
		response := &requestResponse{ResponseWriter: w}
		defer func() {
			duration := time.Since(started)
			route := "unmatched"
			if _, ok := registered[r.Pattern]; ok {
				route = r.Pattern
			}
			if q.observeRequest != nil {
				q.observeRequest(route, duration)
			}
			slow := q.requestLatencies.record(route, duration)
			q.requestHealth.recordRequest(q.clock.Now(), route, duration, 0)
			if slow {
				status := max(response.status, http.StatusOK)
				attribution := ""
				if response.launchConflict != nil {
					attribution = " " + response.launchConflict.attribution()
				}
				log.Printf("event=slow_request route=%q status=%d duration_ms=%.3f request_id=%q%s", route, status, holdMS(duration), requestID, attribution)
			}
		}()
		next.ServeHTTP(response, r)
	})
}

// ServeMux can return a concrete redirect path as its pattern (notably for
// CONNECT). Record the registration strings and whitelist them at completion.
// Registration finishes before any request is served; the map is read-only then.
type requestMux struct {
	*http.ServeMux
	patterns map[string]struct{}
}

func newRequestMux() *requestMux {
	return &requestMux{ServeMux: http.NewServeMux(), patterns: make(map[string]struct{})}
}
func (m *requestMux) HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request)) {
	m.ServeMux.HandleFunc(pattern, handler)
	m.patterns[pattern] = struct{}{}
}

func (m *requestMux) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_, pattern := m.Handler(r)
	if pattern == "" {
		if r.URL.Path == "/" || r.URL.Path == "/api/status" {
			w.Header().Set("Allow", http.MethodGet)
			respond(w, nil, &HTTPError{Status: http.StatusMethodNotAllowed, Code: "request_method_invalid", Message: rejectionMessages["request_method_invalid"]})
			return
		}
		respond(w, nil, &HTTPError{Status: http.StatusNotFound, Code: "route_unknown", Message: rejectionMessages["route_unknown"]})
		return
	}
	m.ServeMux.ServeHTTP(w, r)
}

// Only selected job rows contribute to the measured wire size.
func sampleStatusProjection(jobs []*Job, budgets []*requestBudgets) {
	if len(budgets) == 0 {
		return
	}
	data, err := json.Marshal(jobs)
	if err == nil {
		budgets[0].recordProjection(len(jobs), len(data))
	}
}
