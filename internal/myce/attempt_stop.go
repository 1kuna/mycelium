package myce

import "time"

const stopTimelineHeader = "X-Myce-Stop-Timeline"
const stopTimelineProtocol = "stop-timeline-v1"

// AttemptStopTimeline is diagnostic evidence. The queue observes the request
// and backoff, and the worker observes delivery and command exit. The clocks
// can differ. Missing phases are unknown, including on older records.
type AttemptStopTimeline struct {
	RequestedAt  *time.Time `json:"requested_at,omitempty"`
	SignalSentAt *time.Time `json:"signal_sent_at,omitempty"`
	ExitedAt     *time.Time `json:"exited_at,omitempty"`
	ExitCode     *int       `json:"exit_code,omitempty"`
	BackoffUntil *time.Time `json:"backoff_until,omitempty"`
}

func commandStopTimeline(signals []deliveredSignal, exit *memberExit) *AttemptStopTimeline {
	var timeline AttemptStopTimeline
	for _, s := range signals {
		if !s.At.IsZero() && (s.Signal == "TERM" || s.Signal == "KILL") {
			at := s.At
			timeline.SignalSentAt = &at
			break
		}
	}
	if exit != nil && !exit.ObservedAt.IsZero() {
		timeline.ExitedAt = &exit.ObservedAt
		timeline.ExitCode = &exit.Status
	}
	if timeline.SignalSentAt == nil && timeline.ExitedAt == nil {
		return nil
	}
	return &timeline
}

func stopTimeline(j *Job, r Result) *AttemptStopTimeline {
	var timeline AttemptStopTimeline
	if c := currentAttemptCopy(j); c != nil {
		timeline.RequestedAt = c.StopRequestedAt
		timeline.BackoffUntil = c.StopBackoffUntil
	}
	if observed := r.StopTimeline; observed != nil {
		// A worker has no authority over the queue's request or backoff.
		if observed.SignalSentAt != nil && !observed.SignalSentAt.IsZero() {
			timeline.SignalSentAt = observed.SignalSentAt
		}
		if observed.ExitedAt != nil && !observed.ExitedAt.IsZero() {
			timeline.ExitedAt, timeline.ExitCode = observed.ExitedAt, observed.ExitCode
		}
	}
	if timeline.RequestedAt == nil && timeline.SignalSentAt == nil {
		return nil // Ordinary command exits do not create stop entries.
	}
	return &timeline
}

// A second write for the same outcome can add observations but cannot replace
// an observed phase. The callers already match the entire execution identity.
func mergeStopTimeline(old, next *AttemptStopTimeline) *AttemptStopTimeline {
	if old == nil {
		return next
	}
	if next == nil {
		return old
	}
	merged := *old
	if merged.RequestedAt == nil {
		merged.RequestedAt = next.RequestedAt
	}
	if merged.BackoffUntil == nil {
		merged.BackoffUntil = next.BackoffUntil
	}
	if merged.SignalSentAt == nil {
		merged.SignalSentAt = next.SignalSentAt
	}
	if merged.ExitedAt == nil {
		merged.ExitedAt, merged.ExitCode = next.ExitedAt, next.ExitCode
	}
	return &merged
}

func retainAttemptStopTimeline(j *Job, r Result, timeline *AttemptStopTimeline) {
	if timeline == nil {
		return
	}
	for i := range j.AttemptHistory {
		a := &j.AttemptHistory[i]
		if a.Attempt == r.Attempt && a.Machine == r.Machine && a.Session == r.Session {
			a.StopTimeline = mergeStopTimeline(a.StopTimeline, timeline)
			return
		}
	}
}

// Take a copy so negotiation and strict-decoder fallback leave saved results intact.
func stopTimelineWireInput(in any, supported bool) (any, bool) {
	switch r := in.(type) {
	case *Result:
		if r != nil {
			return stopTimelineWireInput(*r, supported)
		}
	case Result:
		if supported {
			return r, r.StopTimeline != nil
		}
		r.StopTimeline = nil
		return r, false
	case *LogChunk:
		if r != nil {
			return stopTimelineWireInput(*r, supported)
		}
	case LogChunk:
		r.StopTimeline = nil // Stop evidence belongs to completion, not logs.
		return r, false
	}
	return in, false
}
