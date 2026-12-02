package myce

import (
	"time"
)

func observationPressure(l *observationLimit, clock *fakeClock, latency time.Duration) func() {
	// A real uncontended occupied interval establishes this queue's baseline.
	l.pressure.acquired(nil)
	clock.Advance(latency)
	l.pressure.release()
	wait := l.pressure.wait()
	clock.Advance(latency + time.Nanosecond)
	return func() { l.pressure.acquired(wait); l.pressure.release() }
}
