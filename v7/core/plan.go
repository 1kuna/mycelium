package core

import (
	"maps"
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// kickLocked asks for a plan pass. Passes are coalesced: at most one runs
// and one is pending. The caller holds q.mu.
func (q *Queue) kickLocked() {
	q.dirty = true
	if q.planning || q.closed {
		return
	}
	q.planning = true
	q.wg.Add(1)
	go func() {
		defer q.wg.Done()
		for {
			q.mu.Lock()
			if !q.dirty || q.closed {
				q.planning = false
				q.mu.Unlock()
				return
			}
			q.dirty = false
			q.mu.Unlock()
			q.planPass()
		}
	}()
}

// planPass snapshots under the lock, plans outside it, and applies the plan
// under the lock, rechecking every start and stop against current facts.
func (q *Queue) planPass() error {
	q.planMu.Lock()
	defer q.planMu.Unlock()
	q.mu.Lock()
	snap, obs, est := q.snapshot()
	q.mu.Unlock()
	fresh := false
	if est == nil && q.cfg.Learn != nil {
		est, fresh = q.cfg.Learn(obs, snap.Now), true
	}
	if est != nil {
		fillEstimates(&snap, est)
	}
	p := q.cfg.Planner.Plan(snap)
	needed := neededKeys(snap)
	q.mu.Lock()
	defer q.mu.Unlock()
	if fresh {
		q.estimator, q.estAt = est, len(obs)
	}
	q.needed = needed
	return q.apply(snap, p)
}

// snapshot builds the planner's input from memory. The caller holds q.mu.
// It returns the observations and the cached estimator when still current.
func (q *Queue) snapshot() (contract.Snapshot, []contract.Observation, contract.Estimator) {
	now := q.clock.Now()
	s := contract.Snapshot{Now: now, Policy: q.policy, Usage: map[string]float64{}}
	for p, u := range q.usage {
		s.Usage[p] = decay(u, now).Seconds
	}
	running := map[string][]contract.RunningAttempt{}
	current := map[string]*contract.RunningAttempt{}
	for _, a := range q.attempts {
		j := q.jobs[a.Ref.Job]
		ra := contract.RunningAttempt{Ref: a.Ref, Variant: a.Variant, Machine: a.Machine, Devices: a.Devices, Cores: a.Cores, Expected: a.Expected,
			StartedAt: a.GrantedAt, Stopping: a.Stop != nil || a.EndedAt != nil, Resumable: a.Resumable, LastSave: a.LastSave, Class: a.Class}
		if a.Stop != nil {
			ra.StopAt = a.Stop.At
		}
		if a.StartedAt != nil {
			ra.StartedAt = *a.StartedAt
			if j != nil && a.EndedAt == nil {
				s.Usage[j.Spec.Project] += now.Sub(*a.StartedAt).Seconds() * float64(max(1, len(a.Devices)))
			}
		}
		running[a.Machine] = append(running[a.Machine], ra)
		if j != nil && a.EndedAt == nil && j.Attempt == a.Ref.Attempt {
			c := ra
			current[j.ID] = &c
		}
	}
	for _, m := range q.machines {
		s.Machines = append(s.Machines, q.machineView(m, now, running[m.rec.ID]))
	}
	slices.SortFunc(s.Machines, func(a, b contract.MachineView) int { return compare(a.ID, b.ID) })
	for _, j := range q.jobs {
		if len(j.Children) > 0 {
			continue // a fan-out parent runs only through its pieces
		}
		s.Jobs = append(s.Jobs, q.jobView(j, current[j.ID]))
	}
	slices.SortFunc(s.Jobs, func(a, b contract.JobView) int { return compare(a.ID, b.ID) })
	if q.estimator != nil && q.estAt == len(q.obs) {
		return s, nil, q.estimator
	}
	return s, q.obs[:len(q.obs):len(q.obs)], nil
}

func compare(a, b string) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (q *Queue) machineView(m *machine, now time.Time, running []contract.RunningAttempt) contract.MachineView {
	elapsed := now.Sub(m.lastSeen)
	allowance := m.allowance()
	silentAfter := m.period + m.period/2
	if m.lastSeen.IsZero() {
		// Not heard from since the queue opened: workers get the restart
		// grace to report before the machine counts as silent.
		elapsed, allowance = now.Sub(q.openedAt), max(allowance, q.cfg.RestartGrace)
		silentAfter = allowance
	}
	v := contract.MachineView{
		ID: m.rec.ID, Session: m.rec.Session, Inventory: m.rec.Inventory, Sample: m.sample, Role: m.rec.Inventory.Role,
		Fresh: !m.lastSeen.IsZero() && elapsed <= allowance, Silent: m.lost || elapsed > silentAfter, Allowance: allowance,
		Off: m.rec.Off, DevicesOff: m.rec.DevicesOff, Ready: m.ready, Cached: m.cached, Running: running,
	}
	if v.Off == "" && m.rec.Leaving {
		v.Off = "leaving"
	}
	o := m.sample.Owner
	v.Lending = !o.Personal || o.LendingOn
	return v
}

// jobView is one job as the planner sees it.
func (q *Queue) jobView(j *store.Job, running *contract.RunningAttempt) contract.JobView {
	s := j.Spec
	v := contract.JobView{
		ID: j.ID, Project: s.Project, Class: s.Class, State: j.State, Queued: j.Queued, Deadline: s.Deadline,
		StartBy: startBy(j, q.clock.Now()), GiveUpAt: s.GiveUpAt, Front: j.Front, Work: q.work(j), Variants: q.variants[j.ID],
		Inputs: q.inputKeys(j), Excluded: s.ExcludedMachines, Resumable: s.Resumable, Preemptible: s.Preemptible,
		PlannedStops: j.PlannedStops, LastPlannedStop: j.LastPlannedStop, Running: running,
		Ready: s.After == nil || j.Dependency != nil && j.Dependency.State == "ready",
	}
	if !v.Ready {
		v.Upstream = q.producer(j)
	}
	if p := q.jobs[j.Parent]; p != nil && p.Spec.FanOut != nil {
		v.Group, v.GroupLimit = p.ID, p.Spec.FanOut.MaxConcurrency
	}
	v.Allowed = s.AllowedMachines
	if allow, ok := q.policy.Allow[s.Project]; ok {
		if v.Allowed == nil {
			v.Allowed = allow
		} else {
			v.Allowed = slices.DeleteFunc(slices.Clone(v.Allowed), func(m string) bool { return !slices.Contains(allow, m) })
		}
	}
	if s.RequirementReasons["host"] != "" && len(s.AllowedMachines) == 1 {
		v.PinHost = s.AllowedMachines[0]
	}
	if s.RequirementReasons["device"] != "" && s.Needs.GPU != nil && len(s.Needs.GPU.Devices) == 1 {
		v.PinDevice = s.Needs.GPU.Devices[0]
	}
	for p := j; p.Spec.After != nil; {
		v.Stage++
		if p = q.jobs[p.Spec.After.Job]; p == nil {
			break
		}
	}
	if c := j.Checkpoint; c != nil {
		v.ResumeTargets = []contract.ExecutionTarget{c.Target}
		if rc := s.ResumeCompatibility; rc != nil {
			for _, t := range rc.Targets {
				v.ResumeTargets = append(v.ResumeTargets, t.Target)
			}
		}
	}
	v.Reason = coreReason(j)
	if why := q.specRefusals[j.ID]; why != "" && v.Reason == nil {
		v.Reason = &contract.Reason{Code: contract.ReasonCantRunAnywhere, Owner: contract.OwnerYou,
			Clears: "the job is submitted again in a form the queue accepts", Next: "fix the spec and submit it again", Detail: why}
	}
	return v
}

// inputKeys are the input cache keys a job's attempt stages (its uploaded
// and dependency files, shared inputs and model snapshots).
func (q *Queue) inputKeys(j *store.Job) []string {
	files := j.Spec.Files
	if j.Dependency != nil && len(j.Dependency.Files) > 0 {
		files = maps.Clone(files)
		if files == nil {
			files = contract.FileManifest{}
		}
		maps.Copy(files, j.Dependency.Files)
	}
	return contract.InputKeys(files, j.Spec.SharedInputs, j.Spec.ModelSnapshots)
}

// coreReason is the wait core owns: paused and needs_you. Every other
// reason comes from the plan.
func coreReason(j *store.Job) *contract.Reason {
	switch {
	case j.State == contract.StatePaused && j.NeedsYou != "":
		return &contract.Reason{Code: contract.ReasonNeedsYou, Owner: contract.OwnerYou, Clears: "the job's inputs or checkpoint are fixed and it is resumed",
			Next: "fix the job, then myce resume " + j.ID, Detail: j.NeedsYou}
	case j.State == contract.StatePaused:
		next := "myce resume " + j.ID
		if j.Pause != nil && j.Pause.Parent != "" {
			next = "myce resume " + j.Pause.Parent
		}
		return &contract.Reason{Code: contract.ReasonPaused, Owner: contract.OwnerYou, Clears: "the job is resumed", Next: next}
	}
	return nil
}

// fillEstimates asks the estimator about every route. Outside the lock.
func fillEstimates(s *contract.Snapshot, est contract.Estimator) {
	for i := range s.Jobs {
		j := &s.Jobs[i]
		j.Estimates = map[contract.RouteKey]contract.Estimate{}
		for vi, v := range j.Variants {
			for _, m := range s.Machines {
				j.Estimates[contract.RouteKey{Variant: vi, Machine: m.ID}] = est.Estimate(j.ID, j.Work, v, m)
			}
		}
	}
}

// apply commits a plan's starts and stops that still hold, and pauses or
// resumes each production start window by what the job now waits on. The
// caller holds q.mu.
func (q *Queue) apply(snap contract.Snapshot, p contract.Plan) error {
	q.plan = p
	sessions := map[string]string{}
	for _, m := range snap.Machines {
		sessions[m.ID] = m.Session
	}
	unranked, held := q.unrankedTier(snap)
	return q.tx(func(w *txn) error {
		granted := map[string]uint64{} // machine -> RAM granted in this apply
		for _, st := range p.Starts {
			j := q.jobs[st.Job]
			m := q.machines[st.Machine]
			vs := q.variants[st.Job]
			if j == nil || m == nil || j.State != contract.StateQueued || j.CancelledAt != nil || w.jobs[st.Job] != nil ||
				m.rec.Session == "" || m.rec.Session != sessions[st.Machine] || m.lost || m.rec.Off != "" || m.rec.Leaving || m.deviceOff(st.Devices) ||
				st.Variant < 0 || st.Variant >= len(vs) || !q.roomFor(m, st, granted[st.Machine]) ||
				held && q.policy.Tier(j.Spec.Project, j.Spec.Class) >= unranked {
				continue
			}
			granted[st.Machine] += st.Expected["ram"]
			wj := w.job(j.ID)
			wj.Attempt++
			v := vs[st.Variant]
			a := &store.Attempt{
				Ref: contract.AttemptRef{Job: j.ID, Attempt: wj.Attempt}, Machine: st.Machine, Session: m.rec.Session,
				Variant: st.Variant, VariantKey: contract.VariantKey(v), Target: v.Target.On(m.rec.Inventory.Kind), Devices: st.Devices, Cores: st.Cores,
				Expected: st.Expected, Prepare: st.Prepare, Class: j.Spec.Class, Resumable: j.Spec.Resumable, GrantedAt: w.now,
			}
			w.attempts[store.AttemptID(a.Ref)] = a
			wj.State = contract.StateRunning
			w.note(j.ID, "granted: "+st.Why)
		}
		for _, sp := range p.Stops {
			a := q.attempts[store.AttemptID(sp.Ref)]
			j := q.jobs[sp.Ref.Job]
			if a == nil || j == nil || a.EndedAt != nil || a.Stop != nil || j.Attempt != sp.Ref.Attempt || j.CancelledAt != nil ||
				sp.For != "" && !q.waiting(w.jobOr(sp.For)) {
				continue // a stop for another job's room stands only while that job still waits for it
			}
			wa := w.attempt(store.AttemptID(sp.Ref))
			wa.Stop = &store.StopOrder{Cause: sp.Cause, Save: sp.Save && j.Spec.Resumable, Grace: sp.Grace, At: w.now, For: sp.For}
			wj := w.job(j.ID)
			wj.State = contract.StateStopping
			w.note(j.ID, "stop: "+string(sp.Cause))
		}
		for id, j := range q.jobs {
			if j.Spec.Class != "production" || j.StartBy == nil || j.Spec.StartBy != nil || j.Starts > 0 {
				continue // only a relative window, until the command starts
			}
			cur := w.jobOr(id)
			wait := cur.State == contract.StateQueued && cur.CancelledAt == nil && capacityWait(p.Reasons[id].Code)
			switch {
			case wait && cur.StartWait == nil:
				w.job(id).StartWait = tptr(w.now)
			case !wait && cur.StartWait != nil:
				endStartWait(w.job(id), w.now)
			}
		}
		return nil
	})
}

// deviceOff reports whether an operator took any of devices off.
func (m *machine) deviceOff(devices []string) bool {
	return slices.ContainsFunc(devices, func(d string) bool { _, off := m.rec.DevicesOff[d]; return off })
}

// unrankedTier revalidates the plan's rank against the waiting set. The
// plan ranked the jobs waiting at its snapshot; a job that began waiting
// since (a submit, resume, requeue or ready dependency) or moved to the
// front was ranked against none of its starts, so it may outrank them
// (MY-70). A start that job could outrank is held: its own change already
// asked for the next pass, which ranks both. Rank orders tiers first, so a
// start in a tier above every such job still stands. It returns the best
// tier among them, and false when there is none. A policy revision since
// the snapshot re-ranks everything: every start is held.
func (q *Queue) unrankedTier(snap contract.Snapshot) (int, bool) {
	if q.policy.Revision != snap.Policy.Revision {
		return math.MinInt, true
	}
	ranked := map[string]int{} // waiting at the snapshot -> its front
	for _, v := range snap.Jobs {
		if v.State == contract.StateQueued && v.Running == nil && v.Ready {
			ranked[v.ID] = v.Front
		}
	}
	best, held := 0, false
	for _, j := range q.jobs {
		if !q.waiting(j) {
			continue
		}
		if front, ok := ranked[j.ID]; ok && front == j.Front {
			continue
		}
		if t := q.policy.Tier(j.Spec.Project, j.Spec.Class); !held || t < best {
			best, held = t, true
		}
	}
	return best, held
}

// waiting reports a job the planner would rank for a start, as the snapshot
// shows it: queued, ready, and without a live current attempt.
func (q *Queue) waiting(j *store.Job) bool {
	if j == nil || len(j.Children) > 0 || j.State != contract.StateQueued || j.CancelledAt != nil {
		return false
	}
	if j.Spec.After != nil && (j.Dependency == nil || j.Dependency.State != "ready") {
		return false
	}
	a := q.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})]
	return a == nil || a.EndedAt != nil
}

// roomFor rechecks a start against the latest sample: its devices are free
// of live attempts and its RAM fits what the sample shows free, less what
// was granted after that sample.
func (q *Queue) roomFor(m *machine, st contract.Start, alsoGranted uint64) bool {
	var since uint64
	for _, a := range q.attempts {
		if a.Machine != m.rec.ID || !a.Live() {
			continue
		}
		for _, d := range st.Devices {
			if slices.Contains(a.Devices, d) && a.EndedAt == nil {
				return false
			}
		}
		if a.GrantedAt.After(m.sample.At) && !a.Reported {
			since += a.Expected["ram"]
		}
	}
	need := st.Expected["ram"]
	if need == 0 {
		return true
	}
	for _, p := range m.sample.Pools {
		if p.Name == "ram" {
			return p.FreeBytes >= since+alsoGranted+need
		}
	}
	return true
}

// producer is the job a waiting consumer's `after:` names: one piece of a
// fan-out, or the job itself.
func (q *Queue) producer(j *store.Job) string {
	a := j.Spec.After
	if a == nil {
		return ""
	}
	if p := q.jobs[a.Job]; p != nil && a.Piece != "" {
		for _, id := range p.Children {
			if c := q.jobs[id]; c != nil && c.Piece == a.Piece {
				return id
			}
		}
	}
	return a.Job
}

// neededKeys maps each cache and environment key that queued work needs to
// its highest class, so each machine's sweep frees production's last.
func neededKeys(s contract.Snapshot) map[string]string {
	rank := func(class string) int {
		switch class {
		case "production":
			return 0
		case "deadline":
			return 1
		}
		return 2
	}
	out := map[string]string{}
	need := func(key, class string) {
		if old, ok := out[key]; key != "" && (!ok || rank(class) < rank(old)) {
			out[key] = class
		}
	}
	for _, j := range s.Jobs {
		if j.Running != nil || j.State != contract.StateQueued {
			continue
		}
		for _, k := range j.Inputs {
			need(k, j.Class)
		}
		for _, v := range j.Variants {
			if v.Environment != nil {
				need(v.Environment.Key, j.Class)
			}
		}
	}
	return out
}
