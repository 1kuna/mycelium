package myce

import (
	"math"
	"sync"
	"time"
)

// Telemetry learns the local service distribution. Cold observations teach
// without logging.
type telemetryBudget struct {
	mu           sync.Mutex
	count        uint64
	mean, change float64
	last         time.Duration
}

func (b *telemetryBudget) admit(d time.Duration) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if d < 0 {
		return false
	}
	abnormal := b.count > 0 && float64(d) > b.mean+b.change
	b.count++
	n := float64(b.count)
	b.mean += (float64(d) - b.mean) / n
	if b.count > 1 {
		b.change += (math.Abs(float64(d-b.last)) - b.change) / (n - 1)
	}
	b.last = d
	return abnormal
}

// Call sites are fixed compiled operations, never request data or identities.
var queueHoldTelemetry sync.Map

func holdTelemetry(operation string) *telemetryBudget {
	b, _ := queueHoldTelemetry.LoadOrStore(operation, &telemetryBudget{})
	return b.(*telemetryBudget)
}
