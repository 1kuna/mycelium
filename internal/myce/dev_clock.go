package myce

import (
	"errors"
	"math"
	"net/http"
	"sync"
	"time"
)

// devClockMaxAdvance bounds each request; repeated advances also cannot overflow
// the duration offset. The offset is process-local and resets on dev restart.
const devClockMaxAdvance = 90 * 24 * time.Hour

// devClock keeps real elapsed time for ordinary dev command execution, with an
// advance-only offset for exercising queue deadlines without waiting days.
// Only StartDev installs it; ordinary Open callers never get the dev route.
type devClock struct {
	mu     sync.Mutex
	base   Clock // nil uses real elapsed time; fixtures may inject a fixed source.
	offset time.Duration
}

func (c *devClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.nowLocked()
}

func (c *devClock) nowLocked() time.Time {
	base := c.base
	if base == nil {
		base = RealClock{}
	}
	return base.Now().Add(c.offset)
}

func (c *devClock) advance(seconds float64) (time.Time, error) {
	if math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds < 1e-9 || seconds > devClockMaxAdvance.Seconds() {
		return time.Time{}, errors.New("advance must be positive, at least 1ns and at most 90d")
	}
	delta := time.Duration(seconds * float64(time.Second))
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.offset > time.Duration(math.MaxInt64)-delta {
		return time.Time{}, errors.New("dev clock offset would overflow")
	}
	c.offset += delta
	return c.nowLocked(), nil
}

func (a API) registerDevClock(mux *requestMux) {
	clock, ok := a.Queue.clock.(*devClock)
	if !ok {
		return
	}
	mux.HandleFunc("POST /api/dev/clock/advance", func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Seconds float64 `json:"seconds"`
		}
		if !decode(w, r, &request) {
			return
		}
		var now time.Time
		// Advance inside the queue transaction: a heartbeat must not account at
		// the old time and then stamp LastSeen at the new time. That would turn
		// the skipped interval into observed usage on the next transaction.
		err := a.Queue.updateRequest(r.Context(), func() error {
			var err error
			now, err = clock.advance(request.Seconds)
			if err == nil {

				if control := a.Queue.mu.control; control != nil {
					control.mu.Lock()
					control.opportunity += time.Duration(request.Seconds * float64(time.Second))
					control.mu.Unlock()
				}

				a.Queue.accountUsage(now)
				a.Queue.maintain()
			}
			return err
		})

		if err == nil {
			err = a.Queue.sweepQueueFiles(r.Context(), true)
		}
		// A failed transaction cannot rewind a clock other requests observed.
		respond(w, struct {
			Now time.Time `json:"now"`
		}{now}, rejectIf("dev_clock_invalid", err))
	})
}
