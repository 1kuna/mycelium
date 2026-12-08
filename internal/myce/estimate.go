package myce

import (
	"time"

	"mycelium/internal/placement"
)

// estimate is what the job is expected to cost on the machine (#2847). It
// reads today's measurements: the work's last accepted duration as one sample
// (its spread is the sample itself), the machine's measured setup time for
// the job's environments that aren't prepared there, and success 1.
func (q *Queue) estimate(j *Job, m *Machine) placement.Estimate {
	e := placement.Estimate{Success: 1}
	if key, reason := q.workObservationKey(j); key != nil && reason == "" {
		if s, ok := q.lastAcceptedSeconds(key); ok {
			e.Duration = time.Duration(s * float64(time.Second))
			e.Spread, e.Samples = e.Duration, 1
		}
	}
	if s, ok := measuredSetupSeconds(j, m, false); ok {
		e.Setup = time.Duration(s * float64(time.Second))
	}
	return e
}
