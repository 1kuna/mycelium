package myce

// Runtime is a read-only execution projection, never a scheduling input.
type JobRuntime struct {
	ElapsedSeconds *float64 `json:"elapsed_seconds,omitempty"`
	// LastAcceptedSeconds is this kind of work's last accepted duration (MY-49).
	LastAcceptedSeconds *float64 `json:"last_accepted_seconds,omitempty"`
	Reason              string   `json:"reason,omitempty"`
	Limitation          string   `json:"limitation"`
	// Always emitted for the previous release's v1 reply (MY-42). Remaining
	// work is never forecast (MY-49); samples is the accepted history count.
	RemainingWorkUnknown bool `json:"remaining_work_unknown"`
	Samples              int  `json:"samples"`
}

func (q *Queue) projectRuntime(j *Job) {
	j.Stall = j.currentStall()
	q.projectWallTime(j)
	q.projectLiveness(j)
	if j.ApplicationProgress != nil {
		p := *j.ApplicationProgress
		if p.Attempt != j.Attempt || p.Session != j.Session || p.Machine != j.Machine || j.State == "queued" {
			j.ApplicationProgress = nil
		} else {
			p.AgeSeconds += max(0, q.clock.Now().Sub(p.ReceivedAt).Seconds())
			p.Stale = p.CadenceSeconds > 0 && p.AgeSeconds > p.CadenceSeconds
			j.ApplicationProgress = &p
		}
	}
	if j.State != "running" && j.State != "stopping" {
		return
	}
	r := &JobRuntime{RemainingWorkUnknown: true, Limitation: "history of this kind of work, not a forecast or completion deadline"}
	j.Runtime = r
	if j.StartedAt == nil {
		r.Reason = "execution has not acknowledged Started"
		return
	}
	elapsed := max(0, q.clock.Now().Sub(*j.StartedAt).Seconds())
	r.ElapsedSeconds = &elapsed
	r.Reason = "last accepted duration unknown: workload/reference metadata unavailable"
	t := j.Timing
	switch {
	case t == nil:
	case t.Reason != "":
		r.Reason = "last accepted duration unknown: " + t.Reason
	case t.Execution.ID != j.ID || t.Execution.Attempt != j.Attempt || t.Machine != j.Machine || t.Session != j.Session:
		r.Reason = "last accepted duration unknown: attempt changed"
	case t.LastAcceptedSeconds != nil:
		r.LastAcceptedSeconds, r.Reason, r.Samples = t.LastAcceptedSeconds, "", t.Samples
	case t.HistoryReason != "":
		r.Reason = "last accepted duration unknown: " + t.HistoryReason
	case t.Key != nil:
		r.Reason = "last accepted duration unknown: no accepted matching measurement"
	}
}
