package myce

import (
	"fmt"
	"math"
	"time"
)

const (
	hostAvoidanceHold       = "host_cooldown"
	storageFullStagingCause = "input_staging: storage_full"
)

type HostAvoidance struct {
	Cause    string        `json:"cause"`
	Until    time.Time     `json:"until"`
	Duration time.Duration `json:"duration"`
	Repeated bool          `json:"repeated,omitempty"`
}

func (a HostAvoidance) activeAt(now time.Time) bool {
	// Fresh host pressure owns re-admission after a latency yield, and a
	// storage refusal waits on measured room. Old job records can still
	// carry their redundant, exponentially grown timers.
	return a.Cause != sharedOwnerLatencyReason && a.Cause != storageFullStagingCause && a.Until.After(now)
}

func (q *Queue) avoidHost(j *Job, m *Machine, cause string, measured time.Duration) {
	q.touchJob(j.ID)
	if j.HostAvoidance == nil {
		j.HostAvoidance = make(map[string][]HostAvoidance)
	}
	host := hostID(m)
	span := measured
	if span <= 0 {
		span = q.workerLossAllowance(m)
	}
	if span <= 0 {
		span = checkinPeriod(0) // Legacy workers can report neither cadence nor elapsed time.
	}
	now := q.clock.Now()
	for i, old := range j.HostAvoidance[host] {
		if old.Cause == cause {
			span = max(span, 2*min(old.Duration, time.Duration(math.MaxInt64/2)))
			j.HostAvoidance[host][i] = HostAvoidance{Cause: cause, Until: now.Add(span), Duration: span, Repeated: true}
			return
		}
	}
	until := now.Add(span)
	// The first memory retry already changes the size used by admission.
	// Record the stop so a repeat starts the cooldown.
	if cause == memoryPressureCause {
		until = now
	}
	j.HostAvoidance[host] = append(j.HostAvoidance[host], HostAvoidance{Cause: cause, Until: until, Duration: span})
}

func (q *Queue) hostCooldown(j *Job, m *Machine) *Hold {
	if m == nil {
		return nil
	}
	now := q.clock.Now()
	var active HostAvoidance
	for _, a := range j.HostAvoidance[hostID(m)] {
		if a.activeAt(now) && a.Until.After(active.Until) {
			active = a
		}
	}
	if active.Until.IsZero() {
		return nil
	}
	h := newHold(hostAvoidanceHold, fmt.Sprintf("%s: %s", hostID(m), active.Cause))
	h.Expires = &active.Until
	return h
}

func (q *Queue) recordSharedHostStop(j *Job, r Result) {
	m := q.s.Machines[j.Machine]
	if !r.Interrupted || r.Success || r.OutOfMemory || m == nil {
		return
	}
	if stop := priorityStop(j); stop != nil && stop.Cause == sharedHostPressureCause {
		started := q.clock.Now()
		if j.StartedAt != nil {
			started = *j.StartedAt
		}
		q.recordSharedHostAvoidance(j, m, started, j.Reason)
	}
}

func (q *Queue) recordSharedHostAvoidance(j *Job, m *Machine, started time.Time, cause string) {
	if cause == sharedOwnerLatencyReason {
		return
	}
	span := q.clock.Now().Sub(started)
	if p := m.SharedHostPressure; p != nil {
		span = max(span, p.Probe.freshness())
	}
	q.avoidHost(j, m, cause, span)
}

func (q *Queue) recordAttemptAvoidance(j *Job, o AttemptOutcome) {
	m := q.s.Machines[o.Machine]
	cause := o.ExecutionCause
	if j.State != "queued" || m == nil || cause == nil {
		return
	}
	if cause.Class == "command_exit" && !o.Interrupted {
		q.avoidHost(j, m, cause.Class, 0)
		return
	}
	if !o.Interrupted {
		return
	}
	var seconds float64
	switch {
	case startupDeviceOOMDriver(cause) != "":
		q.avoidHost(j, m, startupDeviceOOM, 0)
		return
	case checkpointStorageInterruption(cause):
		seconds = cause.CheckpointStorage.OperationAgeSeconds
	case cause.Operation == "input_staging" && cause.Class == "storage_full":
		q.recordStagingRoomRefusal(j, m, cause.Staging)
		return
	case cause.Operation == "input_staging":
		if o.StagingTimings != nil {
			seconds = o.StagingTimings.ElapsedSeconds
		}
	default:
		return
	}
	var measured time.Duration
	if seconds > 0 && seconds < float64(math.MaxInt64)/float64(time.Second) {
		measured = time.Duration(seconds * float64(time.Second))
	}
	q.avoidHost(j, m, cause.Operation+": "+cause.Class, measured)
}
