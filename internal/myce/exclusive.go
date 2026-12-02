package myce

// advanced.exclusive: host keeps a whole host for one job (single-path item
// 13, MY-50: nothing is reserved without a job). The job starts only on a host
// where nothing else holds custody: no other attempt, unconfirmed release or
// preparation. While it holds the host nothing else is admitted there. A
// queued whole-host job that can run on one host only holds that host, so the
// work there drains and nothing new starts until the job does. A job that can
// run on several hosts takes the first one that empties.

// exclusiveHostAllows reports whether j may be admitted on target m. A nil j
// asks for queue-owned work such as qualification.
func (q *Queue) exclusiveHostAllows(j *Job, m *Machine) bool {
	if j != nil && j.StartedAt != nil && j.Machine == m.ID && (j.State == "running" || j.State == "stopping") {
		return true // Started work keeps its normal custody and recovery rules.
	}
	host := hostID(m)
	whole := j != nil && j.Spec.Exclusive == exclusiveHost
	for _, p := range q.hostObligations(host) {
		if j != nil && (p.Result.ID == j.ID || p.Launch != nil && p.Launch.Demand == j.ID) {
			continue
		}
		if whole {
			return false
		}
		if holder := q.s.Jobs[p.Result.ID]; holder != nil && holder.Spec.Exclusive == exclusiveHost {
			return false
		}
	}
	for _, x := range q.exclusiveHostWaiters() {
		if j != nil && x.ID == j.ID || q.exclusiveHeldHost(x) != host {
			continue
		}
		if !whole || q.exclusiveHostAhead(x, j) {
			return false
		}
	}
	return true
}

// exclusiveHostWaiters lists queued whole-host jobs, once per planning pass.
func (q *Queue) exclusiveHostWaiters() []*Job {
	cache := q.memoryPlanning
	if cache != nil && cache.exclusiveWaitersKnown {
		return cache.exclusiveWaiters
	}
	var out []*Job
	for _, j := range q.liveJobs() {
		// A fan-out parent never holds capacity; its pieces wait for themselves.
		if j.State == "queued" && j.Spec.Exclusive == exclusiveHost && !cancelled(j) && !j.Spec.childFanOut() {
			out = append(out, j)
		}
	}
	if cache != nil {
		cache.exclusiveWaiters, cache.exclusiveWaitersKnown = out, true
	}
	return out
}

// exclusiveHeldHost is the one host a queued whole-host job may run on, or
// "" when it may run on several and so holds none while it waits.
func (q *Queue) exclusiveHeldHost(j *Job) string {
	held := ""
	for _, m := range q.s.Machines {
		if m.Gone || m.Replacement != nil || !q.jobAllowsMachine(j, m.ID) {
			continue
		}
		if host := hostID(m); held == "" {
			held = host
		} else if host != held {
			return ""
		}
	}
	return held
}

// Two whole-host jobs waiting for one host take it in priority, then
// submission, order, so neither holds the host against the other forever.
func (q *Queue) exclusiveHostAhead(a, b *Job) bool {
	if tier := q.comparePriority(a.Spec, b.Spec); tier != 0 {
		return tier < 0
	}
	if !a.Queued.Equal(b.Queued) {
		return a.Queued.Before(b.Queued)
	}
	return a.ID < b.ID
}
