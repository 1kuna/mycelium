package myce

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"math/bits"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

type requestSpanKey struct{}

// Wall time here is strictly observational, never used for queue decisions.
// A span belongs to one synchronous handler, not the queue or a goroutine ID.
type requestSpan struct {
	mu          sync.Mutex
	finished    bool
	started     time.Time
	wait, hold  time.Duration
	offLock     time.Duration
	writerWait  time.Duration
	lastUnlock  time.Time
	measured    bool
	logRequest  stalledRequest
	completion  Execution
	releaseOnly bool
	// Most requests acquire at most two turns. Keep the common case inline.
	turns      [4]queueTurnWait
	otherTurns []queueTurnWait
	turnCount  int
}

func spanFrom(ctx context.Context) *requestSpan {
	s, _ := ctx.Value(requestSpanKey{}).(*requestSpan)
	return s
}

// Handler supplies decoded identity outside q.mu; invalid IDs are suppressed.
func setLogRequestEvidence(r *http.Request, chunks []LogChunk) {
	if s := spanFrom(r.Context()); s != nil {
		s.mu.Lock()
		s.logRequest = logRequestEvidence(chunks)
		s.logRequest.RequestID = safeLogID(r.Header.Get(logRequestIDHeader))
		s.mu.Unlock()
	}
}

func requestLock(ctx context.Context, mu sync.Locker) func() {
	s := spanFrom(ctx)
	pc, _, _, _ := runtime.Caller(1)
	if s == nil {
		lockQueueWriter(mu, pc)
		return mu.Unlock
	}
	started := time.Now()
	turn := lockQueueWriter(mu, pc)
	locked := time.Now()
	return func() {
		end := time.Now()
		mu.Unlock()
		s.observeTurn(locked.Sub(started), end.Sub(locked), end, turn)
	}
}

// Observations own no cleanup transaction and can abandon a queued lock wait.
func requestObservationLock(ctx context.Context, mu sync.Locker) (func(), error) {
	timing := &queueUpdateTiming{}
	if err := timing.lockContext(ctx, mu); err != nil {
		return nil, err
	}
	// Response-cache refresh locks serialize off-lock builds, not queue work.
	// Including their lifetime here falsely attributes an entire status/job
	// projection (and waits for another projection) to the live queue mutex.
	if _, queue := mu.(*queueMutex); !queue {
		return mu.Unlock, nil
	}
	return func() { unlockTimedRequest(ctx, mu, timing) }, nil
}

// Duration representation bounds aggregate storage even for unmatched requests.
// Only ServeMux patterns enter this map; paths, queries and bodies never do.
type requestLatencies struct {
	mu     sync.Mutex
	routes map[string]*requestLatencySamples
}

// One bin per bit of a nanosecond duration: bounded by time.Duration's
// representation, independent of request volume or installation size. Exact
// observed maxima bound each bin; there is no raw-sample ring to overflow.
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
	bin := bits.Len64(uint64(max(0, duration)))
	if bin > 0 {
		bin--
	}
	v.counts[bin]++
	v.maxima[bin] = max(v.maxima[bin], duration)
	v.count++
	return v.telemetry.admit(duration)
}

func latencyPercentile(total uint64, counts *[64]uint64, maxima *[64]time.Duration, p float64) time.Duration {
	if total == 0 {
		return 0
	}
	target := uint64(math.Ceil(p * float64(total)))
	var count uint64
	for i, n := range counts {
		count += n
		if count >= target {
			return maxima[i]
		}
	}
	return 0
}

// p99 aggregates every completed route except one (the liveness probe itself),
// using the same exact per-bin maxima as snapshot.
func (l *requestLatencies) p99(exclude string) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	var counts [64]uint64
	var maxima [64]time.Duration
	var total uint64
	for route, v := range l.routes {
		if route == exclude {
			continue
		}
		for i := range counts {
			counts[i] += v.counts[i]
			maxima[i] = max(maxima[i], v.maxima[i])
		}
		total += v.count
	}
	return latencyPercentile(total, &counts, &maxima, .99)
}

func (l *requestLatencies) snapshot() []RequestLatency {
	l.mu.Lock()
	copies := make(map[string]requestLatencySamples, len(l.routes))
	for route, v := range l.routes {
		copies[route] = requestLatencySamples{counts: v.counts, maxima: v.maxima, count: v.count}
	}
	l.mu.Unlock()
	out := make([]RequestLatency, 0, len(copies))
	for route, v := range copies {
		percentile := func(p float64) float64 {
			return holdMS(latencyPercentile(v.count, &v.counts, &v.maxima, p))
		}
		out = append(out, RequestLatency{Route: route, Count: v.count, Samples: int(min(v.count, uint64(math.MaxInt))), P50MS: percentile(.5), P95MS: percentile(.95), P99MS: percentile(.99)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Route < out[j].Route })
	return out
}

type requestResponse struct {
	http.ResponseWriter
	status int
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

func (q *Queue) measureRequests(next http.Handler, registered ...map[string]struct{}) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s := &requestSpan{started: time.Now()}
		requestID := safeLogID(r.Header.Get(logRequestIDHeader))
		if requestID == "" {
			requestID = ID()
		}
		r = r.WithContext(context.WithValue(r.Context(), fileCapacityRequestKey{}, requestID))
		r = r.WithContext(context.WithValue(r.Context(), requestSpanKey{}, s))
		response := &requestResponse{ResponseWriter: w}
		defer func() {
			ended := time.Now()
			s.mu.Lock()
			s.finished = true
			wait, hold, lastUnlock, measured := s.wait, s.hold, s.lastUnlock, s.measured
			writerWait, offLock := s.writerWait, s.offLock
			logRequest := s.logRequest
			completion, releaseOnly := s.completion, s.releaseOnly
			s.mu.Unlock()
			duration := ended.Sub(s.started)
			route := "unmatched"
			if len(registered) > 0 {
				if _, ok := registered[0][r.Pattern]; ok {
					route = r.Pattern
				}
			}
			if q.observeRequest != nil {
				after := time.Duration(0)
				if !lastUnlock.IsZero() {
					after = ended.Sub(lastUnlock)
				}
				q.observeRequest(route, duration, wait, hold, after)
			}
			if route == "POST /api/workers/checkin" && response.status < 400 && measured {
				// Occupied queue work excludes body reads, reply writes and
				// mutex acquisition. Slow peers cannot redefine queue latency.
				q.requestBudgets.recordControl(max(0, hold+offLock-writerWait))
			}
			slow := q.requestLatencies.record(route, duration)
			q.requestHealth.recordRequest(q.clock.Now(), route, duration, wait)
			if !slow && wait < slowQueueAttribution && (route != "POST /api/workers/checkin" || duration < slowQueueAttribution) {
				return
			}
			status := response.status
			if status == 0 {
				status = http.StatusOK
			}
			after := time.Duration(0)
			if !lastUnlock.IsZero() {
				after = ended.Sub(lastUnlock)
			}
			phases := ""
			if route == "GET /api/fleet/instruction" {
				// Role only: hosts stay out of slow lines (#474); the idle-request
				// event names host and machine.
				phases = fmt.Sprintf(" writer_wait_ms=%.3f work_ms=%.3f caller=%s", holdMS(writerWait), holdMS(max(0, hold+offLock-writerWait)), fleetInstructionCaller(r.URL.Query()))
			}
			if route == "POST /api/workers/log" || route == "POST /api/workers/log-batch" {
				phases = fmt.Sprintf(" request_id=%q job=%q attempt=%d offset=%d length=%d", logRequest.RequestID, logRequest.Job, logRequest.Attempt, logRequest.Offset, logRequest.Length)
			}
			if route == "POST /api/workers/complete" {
				phases = fmt.Sprintf(" job=%q attempt=%d release_only=%t", completion.ID, completion.Attempt, releaseOnly)
			}
			logStarted := time.Now()
			phases += s.writerTurnFields()
			log.Printf("event=slow_request route=%q status=%d duration_ms=%.3f mutex_measured=%t mutex_wait_ms=%.3f mutex_hold_ms=%.3f after_unlock_ms=%.3f off_lock_turn_ms=%.3f started_unix_ns=%d ended_unix_ns=%d%s", route, status, holdMS(duration), measured, holdMS(wait), holdMS(hold), holdMS(after), holdMS(offLock), s.started.UnixNano(), ended.UnixNano(), phases)
			q.requestLatencies.mu.Lock()
			budget := q.requestLatencies.routes[route].telemetry
			q.requestLatencies.mu.Unlock()
			budget.spent(time.Since(logStarted))
		}()
		next.ServeHTTP(response, r)
	})
}

func unlockTimedRequest(ctx context.Context, mu sync.Locker, timing *queueUpdateTiming) {
	s := spanFrom(ctx)
	if s == nil {
		mu.Unlock()
		return
	}
	end := time.Now()
	held := end.Sub(timing.lockedAt)
	if timing.clock != nil {
		held = timing.clock.Now().Sub(timing.lockedAt)
	}
	mu.Unlock()
	s.observeTurn(timing.mutexWait, max(0, held-timing.offLock), end, timing.turn)
	if timing.measureWriter || timing.offLock != 0 {
		s.mu.Lock()
		if !s.finished {
			s.writerWait += timing.writerWait
			s.offLock += timing.offLock
		}
		s.mu.Unlock()
	}
}

func requestContext(contexts []context.Context) context.Context {
	if len(contexts) > 0 {
		return contexts[0]
	}
	return context.Background()
}

func requestReadLock(ctx context.Context, mu interface {
	RLock()
	RUnlock()
}) func() {
	s := spanFrom(ctx)
	if s == nil {
		mu.RLock()
		return mu.RUnlock
	}
	started := time.Now()
	var turn queueTurnWait
	if qmu, ok := mu.(*queueMutex); ok {
		turn = qmu.rlockTraced()
	} else {
		mu.RLock()
	}
	locked := time.Now()
	return func() {
		end := time.Now()
		mu.RUnlock()
		s.observeTurn(locked.Sub(started), end.Sub(locked), end, turn)
	}
}

// Model forwarding can observe queue state concurrently with the handler.
// Aggregate after releasing q.mu and ignore work that outlives the response.
func (s *requestSpan) observeTurn(wait, hold time.Duration, unlocked time.Time, turn queueTurnWait) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.finished {
		return
	}
	if turn.turn != 0 || turn.first != 0 || turn.read != 0 {
		if s.turnCount < len(s.turns) {
			s.turns[s.turnCount] = turn
		} else {
			s.otherTurns = append(s.otherTurns, turn)
		}
		s.turnCount++
	}
	s.wait += wait
	s.hold += hold
	if unlocked.After(s.lastUnlock) {
		s.lastUnlock = unlocked
	}
	s.measured = true
}

// Each range lists the writer turns that overlapped an acquisition in
// observation order. The acquired turns follow in a separate field.
func (s *requestSpan) writerTurnFields() string {
	var acquired, blocked strings.Builder
	var writerWait, dispatch, physicalWait, readWait time.Duration
	for i := range s.turnCount {
		var w queueTurnWait
		if i < len(s.turns) {
			w = s.turns[i]
		} else {
			w = s.otherTurns[i-len(s.turns)]
		}
		writerWait += w.writer
		dispatch += w.dispatch
		physicalWait += w.physical
		readWait += w.read
		if w.turn != 0 {
			appendTurnID(&acquired, w.turn)
		}
		if w.first != 0 && w.first <= w.last {
			appendTurnID(&blocked, w.first)
			blocked.WriteByte('-')
			blocked.WriteString(strconv.FormatUint(w.last, 10))
		}
	}
	if s.turnCount == 0 {
		return ""
	}
	return fmt.Sprintf(" acquired_writer_turns=%q blocking_writer_turns=%q writer_turn_wait_ms=%.3f writer_dispatch_ms=%.3f physical_wait_ms=%.3f read_lock_wait_ms=%.3f", acquired.String(), blocked.String(), holdMS(writerWait), holdMS(dispatch), holdMS(physicalWait), holdMS(readWait))
}

func appendTurnID(b *strings.Builder, id uint64) {
	if b.Len() != 0 {
		b.WriteByte(',')
	}
	b.WriteString(strconv.FormatUint(id, 10))
}

// ServeMux can return a concrete redirect path as its pattern (notably for
// CONNECT). Record the actual registration strings and whitelist at completion,
// after dispatch has had its final opportunity to overwrite Request.Pattern.
// Registration finishes before any request is served; the map is read-only then.
type requestMux struct {
	*http.ServeMux
	patterns map[string]struct{}
	scoped   map[string]queueCapability
}

func newRequestMux() *requestMux {
	return &requestMux{ServeMux: http.NewServeMux(), patterns: make(map[string]struct{}), scoped: make(map[string]queueCapability)}
}
func (m *requestMux) HandleFunc(pattern string, handler func(http.ResponseWriter, *http.Request)) {
	m.ServeMux.HandleFunc(pattern, handler)
	m.patterns[pattern] = struct{}{}
}

// Only selected-job projection and its wire encoding teach row cost. Fleet
// diagnostics, disk reads, SQL usage history and mutex waiting are fixed or
// independent request work, not marginal costs of another history row.
type statusProjectionSample struct {
	budgets *requestBudgets
	elapsed time.Duration
}

func startStatusProjection(budgets []*requestBudgets) *statusProjectionSample {
	if len(budgets) == 0 {
		return nil
	}
	return &statusProjectionSample{budgets: budgets[0]}
}
func (sample *statusProjectionSample) measure() func() {
	if sample == nil {
		return func() {}
	}
	started := time.Now()
	return func() { sample.elapsed += time.Since(started) }
}
func (sample *statusProjectionSample) finish(jobs []*Job) {
	if sample == nil {
		return
	}
	done := sample.measure()
	data, err := json.Marshal(jobs)
	done()
	if err == nil {
		sample.budgets.recordProjection(len(jobs), len(data), sample.elapsed)
	}
}
