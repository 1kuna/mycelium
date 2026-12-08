package placement

import "time"

// Estimate is what one route for a job is expected to cost on one machine:
// the time an accepted run takes and its spread, the setup before it can
// start (build, qualification, staging), the share of finished attempts that
// were accepted, and the effective sample count behind it. With no history
// Duration and Setup are unknown (zero with zero Samples) and Success is 1.
type Estimate struct {
	Duration, Spread, Setup time.Duration
	Success, Samples        float64
}
