package worker

import (
	"slices"
	"time"
)

type cacheInventory struct {
	keys     []string
	readAt   time.Time
	scanning bool
	discard  bool
}

func (s *cacheInventory) freshKeys(now time.Time, period time.Duration) []string {
	if now.Sub(s.readAt) >= 2*period {
		return nil
	}
	return s.keys
}

func (s *cacheInventory) invalidate() {
	s.keys = nil
	s.discard = s.scanning
}

// cacheInventoryLocked starts at most one filesystem scan per cache. A scan
// stuck on a mount cannot delay check-ins or keep old keys advertised forever.
func (w *worker) cacheInventoryLocked(s *cacheInventory, read func() []string) []string {
	started := w.clock.Now()
	if !s.scanning {
		s.scanning = true
		go func() {
			keys := read()
			w.mu.Lock()
			defer w.mu.Unlock()
			s.scanning = false
			if s.discard {
				s.discard = false
				return
			}
			now := w.clock.Now()
			if now.Sub(started) >= 2*w.period {
				return
			}
			changed := !slices.Equal(s.freshKeys(now, w.period), keys)
			s.keys, s.readAt = keys, started
			if changed {
				w.poke()
			}
		}()
	}
	return s.freshKeys(started, w.period)
}
