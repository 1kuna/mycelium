package myce

import (
	"context"
	"errors"
)

const keyedAttemptProtocol = "keyed-attempt-v1"

type checkinConnectionLost struct{ error }

func (e *checkinConnectionLost) Unwrap() error { return e.error }

// Every supported release addresses reports and controls by exact attempt key.
func normalizeAttemptCheckin(c Checkin) (Checkin, error) {
	if c.AttemptProtocol != keyedAttemptProtocol || c.Running != nil || c.Started {
		return c, currentProtocolError("keyed-attempt-v1 requires its revision and forbids unkeyed running/started fields")
	}
	seen := map[attemptKey]bool{}
	for _, a := range c.Attempts {
		if a.ID == "" || a.Attempt <= 0 || a.Session == "" || a.Session != c.Machine.Session {
			return c, currentProtocolError("attempt report requires job, positive attempt and the reporting worker session")
		}
		key := attemptKey{a.ID, a.Attempt, a.Session}
		if seen[key] {
			return c, currentProtocolError("duplicate attempt report key")
		}
		seen[key] = true
	}
	return c, nil
}

func (w Worker) checkin(ctx context.Context, c Checkin) (Reply, error) {
	w.reportDeviceGroups(&c.Machine)
	if w.Client.joining != nil {
		w.Client = w.Client.WithProgressWatch()
	}
	if w.Client.Clock == nil {
		w.Client.Clock = w.Clock
	}
	c.period = checkinPeriod(w.Interval)
	c.AttemptProtocol = keyedAttemptProtocol
	c = w.deviceTelemetryCheckin(c)
	if w.toolReport != nil {
		c = w.toolReport.checkin(c)
	}
	var reply Reply
	err := w.Client.Call(ctx, "POST", "/api/workers/checkin", c, &reply)
	if err != nil {
		if w.Client.joining != nil && !w.Client.joining.fixed && joiningConnectionLost(ctx, err) {
			return Reply{}, &checkinConnectionLost{err}
		}
		var he *HTTPError
		if errors.As(err, &he) && (he.Status == 400 && he.Code == "request_invalid" || he.Status == 426) {
			return Reply{}, currentProtocolError("queue rejected keyed-attempt-v1: upgrade the queue before this worker; saved attempt custody is retained")
		}
		return Reply{}, err
	}
	validated, err := workerAttemptReply(c, reply)
	if err != nil {
		return Reply{}, err
	}
	if w.toolReport != nil {
		w.toolReport.accept(c, reply)
	}
	// A lost/discarded assignment leaves no local custody to stop. Validate
	// the whole reply first, then explicitly release only unheld own-session
	// keys; omission alone is never the queue's release evidence.
	for _, a := range reply.Attempts {
		if !a.Stop || a.Session != c.Machine.Session {
			continue
		}
		held := false
		for _, report := range c.Attempts {
			if report.ID == a.ID && report.Attempt == a.Attempt && report.Session == a.Session {
				held = true
				break
			}
		}
		if !held {
			ack := Result{Execution: Execution{ID: a.ID, Attempt: a.Attempt}, Machine: c.Machine.ID, Session: a.Session, ReleaseOnly: true}
			if err := w.Client.Call(ctx, "POST", "/api/workers/complete", ack, nil); err != nil && !stale(err) {
				return Reply{}, err
			}
		}
	}
	return validated, nil
}

// Validate the whole collection before mutation. The supervisor consumes Attempts.
func workerAttemptReply(c Checkin, reply Reply) (Reply, error) {
	if reply.AttemptProtocol != keyedAttemptProtocol {
		return Reply{}, currentProtocolError("queue lacks keyed-attempt-v1: upgrade the queue before this worker; saved attempt custody is retained")
	}
	if reply.Job != nil || reply.Stop || reply.Kill || reply.Hold || reply.PriorityStop != nil || reply.GraceSeconds != 0 || reply.UserCancel {
		return Reply{}, currentProtocolError("keyed-attempt-v1 queue returned unkeyed attempt decisions")
	}
	// A cold session can be idle while the queue learns its cadence.
	// Empty is a complete idle response, with no assignment to index or launch.
	if len(reply.Attempts) == 0 {
		return reply, nil
	}
	seen := map[attemptKey]bool{}
	for _, a := range reply.Attempts {
		if a.ID == "" || a.Attempt <= 0 || a.Session == "" {
			return Reply{}, currentProtocolError("queue attempt decision requires job, positive attempt and session")
		}
		key := attemptKey{a.ID, a.Attempt, a.Session}
		if seen[key] {
			return Reply{}, currentProtocolError("duplicate attempt decision key")
		}
		seen[key] = true
		if a.Job != nil {
			if c.Recovering {
				return Reply{}, currentProtocolError("queue offered work during startup recovery; upgrade the queue before this worker; saved attempt custody is retained")
			}
			for _, held := range c.Attempts {
				if held.ID == a.ID && held.Attempt == a.Attempt && held.Session == a.Session {
					return Reply{}, currentProtocolError("queue reassigned an owned attempt")
				}
			}
			if a.Job.ID != a.ID || a.Job.Attempt != a.Attempt || a.Job.Session != a.Session || a.Session != c.Machine.Session || a.Job.Machine != c.Machine.ID || a.Stop || a.Kill || a.Hold {
				return Reply{}, currentProtocolError("queue assignment does not match its attempt key or worker")
			}
			continue
		}

	}
	return reply, nil
}

// Identity excludes progress and other mutable report facts.
type attemptKey struct {
	job     string
	attempt int
	session string
}

func (k attemptKey) matches(e Execution) bool { return k.job == e.ID && k.attempt == e.Attempt }

// attemptOffer hands m one attempt. The launch inputs that follow from current
// policy and the host's measured interruptions are computed here, never stored.
func (q *Queue) attemptOffer(j Job, m *Machine) AttemptDirective {
	j.LedgerEntries = nil
	j.PriorityPolicy = q.priorityMatch(j.Spec)
	if j.Spec.localFiles() || j.CheckpointMigration {
		j.CheckpointInterruptionSeconds = q.s.HostInterruptions[hostID(m)].checkpointInterruptionInterval()
	}
	return AttemptDirective{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Session: j.Session, Job: &j}
}
