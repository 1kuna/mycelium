package myce

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

// One refusal can be an ordinary dispatch/start race (#601); three independent
// attempts in ten minutes need attention. Three stale edges in an hour cover
// the short recoveries in #661 without calling one long absence a flap.
const launchRefusalPeriod = 10 * time.Minute
const staleFlapPeriod = time.Hour
const healthRepeatLimit = 3

type healthSample struct {
	ID string    `json:"id"`
	At time.Time `json:"at"`
}

func (q *Queue) healthSamples(key string, period time.Duration, id string) int {
	if q.s.Health.Conditions == nil {
		q.s.Health.Conditions = map[string]healthCondition{}
	}
	c := q.s.Health.Conditions[key]
	now := q.clock.Now()
	// Copy before editing: read snapshots may still own the previous slice.
	c.Samples = slices.DeleteFunc(slices.Clone(c.Samples), func(s healthSample) bool { return now.Sub(s.At) >= period })
	if id != "" && !slices.ContainsFunc(c.Samples, func(s healthSample) bool { return s.ID == id }) {
		c.Samples = append(c.Samples, healthSample{ID: id, At: now})
		if len(c.Samples) > healthRepeatLimit {
			c.Samples = c.Samples[len(c.Samples)-healthRepeatLimit:]
		}
	}
	q.s.Health.Conditions[key] = c
	return len(c.Samples)
}

func launchRefusalCause(c *RuntimeCause) bool {
	return c != nil && (c.Operation == "launch" && c.Class == launchRefused && c.Predicate == "launch_authorization" ||
		(c.Operation == "start_authorization" || c.Operation == "start_handoff") && c.Class == "admission_changed")
}

func launchRefusalOutcome(o AttemptOutcome) bool {
	// Older workers called a 409 io_error. The queue's recorded placement
	// refusal supplies the positive fence evidence; transport errors don't.
	return launchRefusalCause(o.ExecutionCause) || o.ExecutionCause != nil &&
		(o.ExecutionCause.Operation == "start_authorization" || o.ExecutionCause.Operation == "start_handoff") &&
		strings.HasPrefix(o.Reason, "requeued: start placement refused (")
}

func (q *Queue) recordLaunchRefusalHealth(j *Job, outcome AttemptOutcome) {
	if j.StartedAt != nil || cancelled(j) || outcome.PoliteStop || outcome.OperatorStop || outcome.PriorityStop != nil || !launchRefusalOutcome(outcome) {
		return
	}
	// Requeue and Complete may both write the same outcome. Exact attempts,
	// never endpoint retries or heartbeat count, are the repetition evidence.
	for _, old := range j.AttemptHistory {
		if old.Attempt == outcome.Attempt && old.Machine == outcome.Machine && old.Session == outcome.Session && launchRefusalOutcome(old) {
			return
		}
	}
	host := outcome.Machine
	if m := q.s.Machines[outcome.Machine]; m != nil {
		host = hostID(m)
	}
	key := "launch-refusals/" + host
	q.healthSamples(key, launchRefusalPeriod, fmt.Sprintf("%s/%d/%s", j.ID, outcome.Attempt, outcome.Session))
}

func (q *Queue) detectIncidentHealth() {
	now := q.clock.Now()
	seen := map[string]bool{}
	for key := range q.s.Health.Conditions {
		if host, ok := strings.CutPrefix(key, "launch-refusals/"); ok {
			q.observeHealth(key, q.healthSamples(key, launchRefusalPeriod, "") >= healthRepeatLimit, 0,
				HealthAlert{Kind: "repeated_launch_refusals", Host: host})
		}
	}
	for _, m := range q.s.Machines {
		if m.Replacement != nil {
			continue
		}
		host := hostID(m)
		mode := q.s.HostMaintenance[host].Mode
		intentional := m.Leaving || mode == "disabled" || mode == "drained" || mode == "draining"
		key := "stale-flaps/" + m.ID
		seen[key] = true
		stale := !q.workerFresh(m, now)
		cold := q.restartProtectsWorker(m, now)
		c := q.s.Health.Conditions[key]
		id := ""
		if intentional || cold {
			c.Samples, c.SeenHealthy = nil, false
		} else if !stale {
			c.SeenHealthy = true
		} else if c.SeenHealthy && !c.WasBad {
			id = now.Format(time.RFC3339Nano)
		}
		c.WasBad = stale
		q.s.Health.Conditions[key] = c
		q.observeHealth(key, q.healthSamples(key, staleFlapPeriod, id) >= healthRepeatLimit, 0,
			HealthAlert{Kind: "worker_stale_flapping", Host: host})
		for _, d := range m.Devices {
			key := "teardown-faults/" + m.ID + "/" + deviceFaultKey(d)
			seen[key] = true
			q.observeHealth(key, !intentional && backendFor(d.Platform).repeatedTeardownAttention && d.RepeatedTeardownFault && deviceFaultReason(d.Reason), 0,
				HealthAlert{Kind: "xpu_repeated_teardown_faults", Host: host, Device: d.ID})
		}
	}
	for id, r := range q.s.Reservations {
		key := "reservation-never-ready/" + id
		seen[key] = true
		q.observeHealth(key, r.active() && r.ReadyAt == nil && !now.Before(r.ExpiresAt), 0,
			HealthAlert{Kind: "reservation_never_ready", Host: r.Target.Host, Reservation: id, JobID: r.Job})
	}
	for key := range q.s.Health.Conditions {
		if !seen[key] && (strings.HasPrefix(key, "stale-flaps/") || strings.HasPrefix(key, "teardown-faults/") ||
			strings.HasPrefix(key, "reservation-never-ready/")) {
			q.observeHealth(key, false, 0, HealthAlert{})
		}
	}
}
