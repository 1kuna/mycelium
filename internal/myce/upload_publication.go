package myce

import (
	"context"
	"net/http"
	"sync"
	"time"
)

const uploadQueueServiceHeader = "X-Myce-Upload-Queue-Service"

const publicationStepsHeader = "X-Myce-Publication-Steps"

const uploadFinalizingHeader = "X-Myce-Upload-Finalizing"

// A final response certifies the digest only when this request placed the
// verified bytes under the authoritative name and committed file custody.
const verifiedUploadHeader = "X-Myce-Verified-Upload"

// Keep the peak across two short buckets so a burst of fast check-ins cannot
// immediately erase contention. Evidence ages out after 15–30 seconds, roughly
// one to three turns at the measured 11-second p95 wait under production load.
const checkinServiceBucket = 15 * time.Second

type recentCheckinService struct {
	mu                sync.Mutex
	start             time.Time
	current, previous time.Duration
}

func (s *recentCheckinService) advance(now time.Time) {
	elapsed := now.Sub(s.start)
	switch {
	case elapsed >= 2*checkinServiceBucket:
		s.start, s.current, s.previous = now, 0, 0
	case elapsed >= checkinServiceBucket:
		s.start, s.current, s.previous = s.start.Add(checkinServiceBucket), 0, s.current
	}
}

func (s *recentCheckinService) record(clock Clock, service time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advance(clock.Now())
	s.current = max(s.current, service)
}

func (s *recentCheckinService) peak(clock Clock) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.advance(clock.Now())
	return max(s.current, s.previous)
}

func (q *Queue) recordCheckinService(ctx context.Context) {
	span := spanFrom(ctx)
	if span == nil {
		return
	}
	span.mu.Lock()
	service := span.wait + max(0, span.hold-span.writerWait)
	span.mu.Unlock()
	// This runs before NAS checks and the HTTP reply. Body reads and reply
	// writes never contribute to the mutex intervals or refresh their age.
	q.checkinService.record(q.clock, service)
}

// The store's service time for each upload route, measured here over whole
// requests (body receipt, write, sync, publication, response), whatever their
// outcome: an interrupted request still took at least that long. A new client
// has no samples of its own, so the hint lets it wait for this server's measured
// service instead of abandoning a slow store's normal create or chunk (#2165).
// The peak ages out like the check-in peak, so one outlier does not stick.
func (q *Queue) uploadServiceFor(method string) *recentCheckinService {
	switch method {
	case http.MethodPost:
		return &q.uploadService[0]
	case http.MethodPatch:
		return &q.uploadService[1]
	}
	return nil
}

func (q *Queue) recordUploadService(method string, service time.Duration) {
	if s := q.uploadServiceFor(method); s != nil {
		s.record(q.clock, service)
	}
}

// Before the upload can block on custody or accounting, give this connection
// the queue's own service measurement. Verification 102s still represent only
// actual reads. The hint is scoped to this response and the owner can cancel.
func (q *Queue) reportUploadQueueService(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get(uploadQueueServiceHeader) != "1" || r.Method != http.MethodPost && r.Method != http.MethodPatch {
		return
	}
	period, err := time.ParseDuration(r.Header.Get("X-Myce-Upload-Progress"))
	if err != nil || period <= 0 {
		return
	}
	// Each check-in takes a turn through the same mutex. Long polls and
	// unrelated transfers can wait by design, and do not estimate that turn.
	service := max(q.checkinService.peak(q.clock), q.uploadServiceFor(r.Method).peak(q.clock))
	if p := q.mu.pressure.Load(); p != nil && q.mu.waiting.Load() > 0 {
		service = max(service, p.measurement().wait)
	}
	if service <= period {
		return // Already covered by the client's current response window.
	}
	w.Header().Set(uploadQueueServiceHeader, service.String())
	w.WriteHeader(http.StatusProcessing)
	w.Header().Del(uploadQueueServiceHeader)
}
