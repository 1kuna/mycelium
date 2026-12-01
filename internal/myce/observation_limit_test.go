package myce

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

// The same policy must work on installations with very different resource counts,
// retained history, service latency and client rates. Counts/times are fixtures,
// never controller parameters.
func adaptiveObservationFixture(t *testing.T, hosts, jobs int) (*Queue, *fakeClock, *observationLimit) {
	t.Helper()
	q, clock := fixture(t)
	for i := range hosts {
		id := fmt.Sprintf("host-%d", i)
		q.s.Machines[id] = &Machine{ID: id}
	}
	for i := range jobs {
		id := fmt.Sprintf("job-%08d", i)
		q.s.Jobs[id] = &Job{ID: id, State: "queued", Spec: spec("experiment")}
	}
	for _, class := range []string{"experiment", "deadline", "production"} {
		id := "selected-" + class
		q.s.Jobs[id] = &Job{ID: id, State: "queued", Spec: spec(class)}
	}
	return q, clock, newObservationLimit(clock, q)
}

func observationPressure(l *observationLimit, clock *fakeClock, latency time.Duration) func() {
	// A real uncontended occupied interval establishes this queue's baseline.
	l.pressure.acquired(nil)
	clock.Advance(latency)
	l.pressure.release()
	wait := l.pressure.wait()
	clock.Advance(latency + time.Nanosecond)
	return func() { l.pressure.acquired(wait); l.pressure.release() }
}

// Hold only response delivery, outside q.mu, so the HTTP limiter has a real
// observation in flight while the test supplies deterministic lock pressure.
type observationBlockedResponse struct {
	*httptest.ResponseRecorder
	entered, release chan struct{}
	once             sync.Once
}

func (w *observationBlockedResponse) block() { w.once.Do(func() { close(w.entered); <-w.release }) }
func (w *observationBlockedResponse) WriteHeader(code int) {
	w.block()
	w.ResponseRecorder.WriteHeader(code)
}
func (w *observationBlockedResponse) Write(data []byte) (int, error) {
	w.block()
	return w.ResponseRecorder.Write(data)
}
func holdObservationHTTP(t testing.TB, handler http.Handler, path string) func() {
	t.Helper()
	w := &observationBlockedResponse{ResponseRecorder: httptest.NewRecorder(), entered: make(chan struct{}), release: make(chan struct{})}
	r := httptest.NewRequest("GET", path, nil)
	r.Header.Set("Authorization", "Bearer fixture")
	r.Header.Set("User-Agent", "myce/s073")
	done := make(chan struct{})
	go func() { defer close(done); handler.ServeHTTP(w, r) }()
	select {
	case <-w.entered:
	case <-time.After(testWaitTimeout):
		t.Fatal("observation did not enter response")
	}
	return func() { close(w.release); <-done }
}
