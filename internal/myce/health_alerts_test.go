package myce

import (
	"time"
)

// Synthetic history span retained for old replay fixtures, not an alert limit.
const healthAlertCooldown = 15 * time.Minute

func alertsOf(q *Queue, kind string) []HealthAlert {
	var events []HealthAlert
	for _, e := range q.s.Health.Events {
		if e.Kind == kind {
			events = append(events, e)
		}
	}
	return events
}

// firings counts alert episodes: each kind-and-subject record carries its count.
func firings(q *Queue, kind string) int {
	n := 0
	for _, e := range alertsOf(q, kind) {
		n += e.Count
	}
	return n
}
