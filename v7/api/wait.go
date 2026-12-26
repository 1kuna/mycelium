package api

import (
	"context"
	"log"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"

	"mycelium/v7/contract"
)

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
	if len(req.IDs) == 0 || len(req.IDs) > contract.WaitBatchSize {
		fail(w, refusal(http.StatusRequestEntityTooLarge, "wait_capacity_exceeded"))
		return
	}
	if req.Seconds < 0 || int64(req.Seconds) > math.MaxInt64/int64(time.Second) {
		fail(w, &contract.APIError{Status: http.StatusBadRequest, Code: contract.CodeRequestInvalid, Message: messages[contract.CodeRequestInvalid], Field: "seconds"})
		return
	}
	ctx := r.Context()
	deadline := time.NewTimer(time.Duration(req.Seconds) * time.Second)
	defer deadline.Stop()
	var listener *waitListener
	if req.Seconds > 0 {
		listener = s.hub.join()
		defer s.hub.leave(listener)
	}
	read := contract.WaitRequest{IDs: req.IDs, After: req.After}
	for last, resolved := req.Seconds == 0, false; ; {
		if !last {
			if err := s.hub.start(); err != nil {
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
			s.hub.bind(listener, read.IDs)
		}
		select {
		case <-listener.changed:
		case <-deadline.C:
			last = true
		case <-ctx.Done():
			fail(w, ctx.Err())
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

// hub runs one queue subscription while anyone waits. Only listeners
// interested in a changed job need to read the queue again.
type hub struct {
	q         contract.Queue
	mu        sync.Mutex
	listeners map[*waitListener]struct{}
	running   bool
	gen       int // the current subscription; a stale relay touches nothing
	stop      context.CancelFunc
}

type waitListener struct {
	changed chan struct{}
	jobs    []string // nil until the request's prefixes have been resolved
}

func (l *waitListener) wake() {
	select {
	case l.changed <- struct{}{}:
	default: // one wake is enough to reread all of this listener's jobs
	}
}

func (h *hub) join() *waitListener {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.listeners == nil {
		h.listeners = make(map[*waitListener]struct{})
	}
	l := &waitListener{changed: make(chan struct{}, 1)}
	h.listeners[l] = struct{}{}
	return l
}

func (h *hub) leave(l *waitListener) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.listeners, l)
	if len(h.listeners) == 0 {
		h.listeners = nil
		if h.running {
			h.stop()
			h.running = false
		}
	}
}

func (h *hub) bind(l *waitListener, jobs []string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	l.jobs = jobs
}

// start subscribes from the last commit before the caller reads, so a
// change between the initial read and binding still wakes the listener.
func (h *hub) start() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.running {
		return nil
	}
	if h.stop != nil {
		h.stop()
	}
	ctx, cancel := context.WithCancel(context.Background())
	events, err := h.q.Events(ctx, h.q.EventSequence())
	if err != nil {
		cancel()
		return err
	}
	h.gen++
	h.stop, h.running = cancel, true
	go h.relay(ctx, events, h.gen)
	return nil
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
				for l := range h.listeners {
					l.wake()
				}
				h.running = false
				h.mu.Unlock()
				if err := events.Err(); err != nil && ctx.Err() == nil {
					log.Printf("api: wait event stream: %v", err)
				}
				return
			}
			if e.Kind == "job" {
				for l := range h.listeners {
					if l.jobs == nil || slices.Contains(l.jobs, e.Job) {
						l.wake()
					}
				}
			}
			h.mu.Unlock()
		}
	}
}
