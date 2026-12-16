package api

import (
	"context"
	"log"
	"net/http"
	"sync"
	"time"

	"mycelium/v7/contract"
)

// maxWaitIDs is the batch-v1 wait protocol's ceiling, which the Python
// client and the CLI both enforce.
const maxWaitIDs = 256

// wait is POST /api/wait. It reads the jobs at once and answers as soon as
// any job's revision passes the caller's after value; otherwise it sleeps
// until a committed job change (from Queue.Events) or the caller's seconds
// run out, whichever comes first, and reads again.
func (s *server) wait(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Myce-Wait", "batch-v1")
	var req contract.WaitRequest
	if !decode(w, r, &req) {
		return
	}
	if len(req.IDs) == 0 || len(req.IDs) > maxWaitIDs {
		fail(w, refusal(http.StatusRequestEntityTooLarge, "wait_capacity_exceeded"))
		return
	}
	if req.Seconds < 0 {
		fail(w, &contract.APIError{Status: http.StatusBadRequest, Code: contract.CodeRequestInvalid, Message: messages[contract.CodeRequestInvalid], Field: "seconds"})
		return
	}
	ctx := r.Context()
	deadline := time.NewTimer(time.Duration(req.Seconds) * time.Second)
	defer deadline.Stop()
	if req.Seconds > 0 {
		leave := s.hub.join()
		defer leave()
	}
	read := contract.WaitRequest{IDs: req.IDs, After: req.After}
	for last, resolved := req.Seconds == 0, false; ; {
		var changed <-chan struct{}
		if !last {
			var err error
			if changed, err = s.hub.next(); err != nil {
				fail(w, err)
				return
			}
		}
		done := s.prog.begin()
		out, err := s.q.Wait(ctx, read)
		done()
		if err != nil {
			s.failJob(w, err, "")
			return
		}
		if last || passed(req, out) {
			reply(w, out)
			return
		}
		// Bind each prefix to the job the first read resolved. Keep req
		// intact so passed can still match the original revision keys.
		if !resolved {
			resolved = true
			read.IDs = make([]string, len(out.Jobs))
			for i, job := range out.Jobs {
				read.IDs[i] = job.ID
			}
		}
		select {
		case <-changed:
		case <-deadline.C:
			last = true
		case <-ctx.Done():
			return
		}
	}
}

// passed reports whether any row's revision is past what its caller saw.
// Rows answer the request's IDs in order (an ID may be a unique prefix).
func passed(req contract.WaitRequest, out contract.WaitReply) bool {
	for i, row := range out.Jobs {
		seen := req.After[row.ID]
		if i < len(req.IDs) {
			if v, ok := req.After[req.IDs[i]]; ok {
				seen = v
			}
		}
		if row.Revision > seen {
			return true
		}
	}
	return false
}

// hub turns Queue.Events into a broadcast: next returns a channel closed by
// the first job change committed after the call. One subscription serves
// every waiter and runs only while someone waits.
type hub struct {
	q       contract.Queue
	mu      sync.Mutex
	waiters int
	ch      chan struct{}
	running bool
	gen     int // the current subscription; a stale relay touches nothing
	stop    context.CancelFunc
}

func (h *hub) join() (leave func()) {
	h.mu.Lock()
	h.waiters++
	h.mu.Unlock()
	return func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if h.waiters--; h.waiters == 0 && h.running {
			h.stop()
			h.running = false
		}
	}
}

// next subscribes when no subscription runs, from the last commit, so
// any change committed after a later read still wakes the waiter.
func (h *hub) next() (<-chan struct{}, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.running {
		if h.stop != nil {
			h.stop()
		}
		ctx, cancel := context.WithCancel(context.Background())
		events, err := h.q.Events(ctx, h.q.EventSequence())
		if err != nil {
			cancel()
			return nil, err
		}
		h.gen++
		h.ch, h.stop, h.running = make(chan struct{}), cancel, true
		go h.relay(ctx, events, h.gen)
	}
	return h.ch, nil
}

func (h *hub) relay(ctx context.Context, events contract.EventStream, gen int) {
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-events.Events:
			h.mu.Lock()
			if gen != h.gen {
				h.mu.Unlock()
				return
			}
			if !ok {
				// The stream ended: wake everyone so they read again, and let
				// the next waiter subscribe afresh.
				close(h.ch)
				h.running = false
				h.mu.Unlock()
				if err := events.Err(); err != nil && ctx.Err() == nil {
					log.Printf("api: wait event stream: %v", err)
				}
				return
			}
			if e.Kind == "job" {
				close(h.ch)
				h.ch = make(chan struct{})
			}
			h.mu.Unlock()
		}
	}
}
