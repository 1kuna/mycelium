package core

import (
	"cmp"
	"context"
	"maps"
	"reflect"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

// Check-in periods: about a second while anything changes for the machine,
// longer when nothing does. The loss allowance is never below three periods.
const (
	busyPeriod   = time.Second
	idlePeriod   = 5 * time.Second
	minAllowance = 3 * idlePeriod
	gapWindow    = 16
)

// allowance is the measured check-in allowance: three periods, or twice the
// longest recent gap between check-ins, whichever is longer.
func (m *machine) allowance() time.Duration {
	a := 3 * m.period
	for _, g := range m.gaps {
		a = max(a, 2*g)
	}
	return max(a, 3*busyPeriod)
}

type machineContact struct {
	session  string
	previous []string
	arrived  time.Time
}

func (q *Queue) bindContact(m *store.Machine) {
	q.contactMu.Lock()
	defer q.contactMu.Unlock()
	c := q.contacts[m.ID]
	if c.session != m.Session {
		c.arrived = time.Time{}
	}
	c.session, c.previous = m.Session, m.Previous
	q.contacts[m.ID] = c
}

// noteContact records transport liveness separately from accepted reports.
// A timed-out request is evidence until its arrival ages out. Its sample and
// directives still require a non-cancelled reconciliation under mu.
func (q *Queue) noteContact(c contract.Checkin) {
	q.contactMu.Lock()
	defer q.contactMu.Unlock()
	bound, ok := q.contacts[c.Machine]
	if !ok || c.Session != bound.session && (slices.Contains(bound.previous, c.Session) ||
		c.PreviousSession == "" || c.PreviousSession != bound.session && !slices.Contains(bound.previous, c.PreviousSession)) {
		return
	}
	bound.arrived = q.clock.Now()
	q.contacts[c.Machine] = bound
}

// lossWindow uses the same accepted-report allowance in status and loss
// decisions. Only loss may also count unreconciled transport contact.
func (q *Queue) lossWindow(m *machine) (time.Time, time.Duration) {
	if m.lastSeen.IsZero() {
		return q.openedAt, max(m.allowance(), q.cfg.RestartGrace)
	}
	return m.lastSeen, m.allowance()
}

// Checkin records a machine's state, reconciles the attempts it reports and
// returns every directive for it.
func (q *Queue) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	if c.Machine == "" || c.Session == "" {
		return contract.CheckinReply{}, fieldErr(contract.CodeRequestInvalid, "machine", "check-in names its machine and session")
	}
	if err := ctx.Err(); err != nil {
		return contract.CheckinReply{}, err
	}
	q.noteContact(c)
	q.mu.Lock()
	defer q.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contract.CheckinReply{}, err
	}
	now := q.clock.Now()
	m := q.machines[c.Machine]
	if m == nil && c.Inventory == nil {
		// A machine the queue doesn't know (new, or forgotten after it left
		// while gone): its worker sends its inventory again.
		return contract.CheckinReply{}, apiErr(404, contract.CodeMachineUnknown, "machine is unknown; check in with its inventory")
	}
	// A worker whose custody names the bound session, or one it took over,
	// succeeds it: knowing the session proves it read this machine's custody.
	if m != nil && m.rec.Session != "" && c.Session != m.rec.Session {
		unrelated := !m.succeeds(c.PreviousSession)
		recent := !m.lastSeen.IsZero() && now.Sub(m.lastSeen) <= m.allowance()
		if slices.Contains(m.rec.Previous, c.Session) || unrelated && (recent || q.holdsSentAttempt(c.Machine)) {
			return contract.CheckinReply{}, apiErr(409, "machine_session_conflict", "the previous worker session still holds this machine or its attempts")
		}
	}
	reported := map[string]contract.AttemptReport{}
	for _, r := range c.Attempts {
		reported[store.AttemptID(r.Ref)] = r
	}
	var reply contract.CheckinReply
	changed := false
	err := q.tx(func(w *txn) error {
		w.checkinSampleAt = c.Sample.At
		rec := q.checkinMachine(w, m, c)
		envMachine := contract.MachineView{Inventory: rec.Inventory, PublicEnvironments: c.PublicEnvironments}
		for id, r := range reported {
			a := w.attemptOr(id)
			if a != nil && a.Machine == c.Machine && legacyLoss(a) && r.Phase != contract.PhaseReleased && r.Phase != contract.PhaseRefused {
				q.reconcileLegacyLoss(w, a, c.Session, reported)
			}
		}
		for id := range q.attempts {
			a := w.attemptOr(id)
			if a.Machine != c.Machine || a.Session == c.Session {
				continue
			}
			// A restarted worker: rebind what it adopted or still launches.
			// A grant no report ever named may not have reached the last
			// process (granted while it re-executed): rebind it and send its
			// start again. The worker de-duplicates by AttemptRef, and a launch
			// its predecessor began is in custody and reported (#2932).
			// The rest is gone.
			if m.succeeds(c.PreviousSession) && m.succeeds(a.Session) {
				if _, ok := reported[id]; ok {
					w.attempt(id).Session = c.Session
					continue
				}
				if a.EndedAt == nil && !a.Reported && a.Stop == nil {
					w.attempt(id).Session = c.Session
					continue
				}
			}
			q.gone(w, w.attempt(id), &contract.Cause{Operation: "worker", Class: "restart"}, true)
		}
		for id, r := range reported {
			a := w.attempts[id]
			if a == nil {
				a = q.attempts[id]
			}
			if r.PrivateData && (r.Phase == contract.PhaseReleased && r.Deletion != nil || r.Phase == contract.PhaseExited && a == nil) {
				w.extra = append(w.extra, func(tx *store.Tx) error {
					return reconcileDeletion(tx, c.Machine, r, &reply)
				})
				continue
			}
			if a == nil || a.Machine != c.Machine || a.Session != c.Session {
				reply.Stale = append(reply.Stale, r.Ref)
				continue
			}
			if d, stale := q.reconcile(w, a, r); stale {
				reply.Stale = append(reply.Stale, r.Ref)
			} else if d != nil {
				reply.Directives = append(reply.Directives, *d)
			}
		}
		for id := range q.attempts {
			a := w.attemptOr(id)
			if a.Machine != c.Machine || a.Session != c.Session {
				continue
			}
			if _, ok := reported[id]; ok {
				continue
			}
			if d := q.unreported(w, w.attemptOr(id), &envMachine); d != nil {
				reply.Directives = append(reply.Directives, *d)
			}
		}
		for _, r := range c.Sample.Attempts {
			id := store.AttemptID(r.Ref)
			a := w.attemptOr(id)
			if _, ok := reported[id]; !ok || a == nil || a.Machine != c.Machine || a.Session != c.Session || a.EndedAt != nil {
				continue
			}
			if peaks := mergePeakSamples(a.PeakSamples, r.HighWater, a.Expected); !maps.Equal(peaks, a.PeakSamples) {
				w.attempt(id).PeakSamples = peaks
			}
		}
		if m != nil {
			q.admitStarts(w, m, c.Sample, c.Ready, &reply)
		}
		changed = len(w.jobs)+len(w.attempts)+len(w.machines) > 0
		return nil
	})
	if err != nil {
		return contract.CheckinReply{}, err
	}
	if m = q.machines[c.Machine]; m == nil {
		return contract.CheckinReply{}, errorf("machine %s vanished", c.Machine)
	}

	workerStops := map[contract.AttemptRef]bool{}
	for _, r := range c.Attempts {
		if r.Stopping {
			workerStops[r.Ref] = true
		}
	}
	if roomChanged(m.sample, c.Sample, q.plan.DiskNeed[c.Machine]) || m.awaitingRAM(m.sample) != m.awaitingRAM(c.Sample) ||
		!maps.Equal(m.workerStops, workerStops) || !slices.Equal(m.ready, c.Ready) ||
		m.prewarm != c.Prewarm || m.publicEnvironments != c.PublicEnvironments || !sameEnvironments(m.environments, c.Environments) {
		q.kickLocked()
	}
	m.workerStops = workerStops
	if !m.lastSeen.IsZero() {
		m.gaps = append(m.gaps, now.Sub(m.lastSeen))
		if len(m.gaps) > gapWindow {
			m.gaps = m.gaps[1:]
		}
	}
	m.sample, m.ready, m.cached, m.lastSeen, m.lost, m.reported = c.Sample, c.Ready, c.Cached, now, false, len(c.Attempts)
	m.prewarm, m.environments = c.Prewarm, c.Environments
	m.publicEnvironments = c.PublicEnvironments
	for _, r := range c.Attempts {
		if a := q.attempts[store.AttemptID(r.Ref)]; a != nil && a.Session == c.Session && r.ApplicationProgress != nil {
			a.App = retainProgress(a.App, *r.ApplicationProgress, now)
		}
	}
	reply.Period = idlePeriod
	if changed || len(reply.Directives) > 0 || len(reply.Stale) > 0 {
		reply.Period = busyPeriod
	}
	m.period = reply.Period
	reply.Off, reply.Leaving, reply.Needed, reply.Tools = m.rec.Off, m.rec.Leaving, q.neededKeys(), q.tools()
	if recipe := q.plan.Prewarm[c.Machine]; recipe != nil && c.Prewarm && !reply.Leaving && reply.Off == "" {
		if _, needed := reply.Needed[recipe.Key]; needed && !slices.Contains(c.Ready, recipe.Key) && (!recipe.PublicPackages || c.PublicEnvironments) {
			reply.PrepareKey = recipe.Key
			if c.Environments[recipe.Key].State != contract.EnvironmentBuilding {
				reply.Recipe = recipe
			}
			reply.Period, m.period = busyPeriod, busyPeriod
		}
	}
	scratch, waiting := q.plan.DiskNeed[c.Machine]
	for _, vol := range c.Sample.Disk {
		want, wanted := scratch, waiting
		if c.Machine == q.cfg.StoreHost && q.cfg.StoreVolume != nil && vol.ID == q.cfg.StoreVolume() && q.cfg.StoreDemand != nil {
			if demand := q.cfg.StoreDemand(); demand > 0 {
				want, wanted = max(scratch, demand), true
			}
		}
		if wanted && (vol.FreeBytes < vol.FloorBytes || vol.FreeBytes-vol.FloorBytes < want) {
			if reply.DiskNeed == nil {
				reply.DiskNeed = map[string]uint64{}
			}
			reply.DiskNeed[vol.ID] = want
		}
	}
	if t, ok := q.fleet.Targets[m.rec.Inventory.Kind.OS+"/"+m.rec.Inventory.Kind.Arch]; ok {
		reply.Release = &t
	}
	return reply, nil
}

func (q *Queue) holdsSentAttempt(machine string) bool {
	for _, a := range q.attempts {
		if a.Machine == machine && !a.Unsent && (a.EndedAt == nil || needsReleaseFence(a)) {
			return true
		}
	}
	return false
}

const duplicateReconciled = "duplicate_reconciled"

func legacyLoss(a *store.Attempt) bool {
	return a.EndedAt != nil && !a.LossReconciled && a.Cause != nil && a.Cause.Operation == "machine" && a.Cause.Class == "lost"
}

func needsReleaseFence(a *store.Attempt) bool {
	return !a.Released && (legacyLoss(a) || a.Cause != nil && a.Cause.Code == duplicateReconciled)
}

func hasTreeOrResult(phase contract.AttemptPhase) bool {
	switch phase {
	case contract.PhaseRunning, contract.PhaseFrozen, contract.PhaseSaving, contract.PhaseExited:
		return true
	default:
		return false
	}
}

// reconcileLegacyLoss repairs custody ended by the old silence timeout. Keep
// a replacement that reports a tree or result in the same check-in. Otherwise
// keep the freshly reported original and withdraw any replacement.
func (q *Queue) reconcileLegacyLoss(w *txn, original *store.Attempt, session string, reports map[string]contract.AttemptReport) {
	j := w.jobOr(original.Ref.Job)
	if j == nil || j.CancelledAt != nil || j.State != contract.StateQueued && j.State != contract.StateRunning {
		return
	}
	currentID := store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})
	current := w.attemptOr(currentID)
	id := store.AttemptID(original.Ref)
	job := w.job(j.ID)
	if original.StartedAt != nil && original.Stop == nil {
		job.Losses = max(0, job.Losses-1)
		if job.Spec.Class == "production" {
			job.InfraRetries = max(0, job.InfraRetries-1)
		}
	}
	if current != nil && current.Ref != original.Ref && current.EndedAt == nil &&
		current.Machine == original.Machine && hasTreeOrResult(reports[currentID].Phase) {
		old := w.attempt(id)
		old.Session = session
		old.Cause = &contract.Cause{Operation: "worker", Code: duplicateReconciled}
		w.note(job.ID, "retained the running replacement after a silence-based requeue")
		return
	}
	job.LastGranted = max(job.LastGranted, job.Attempt)
	job.Attempt, job.State, job.Cause = original.Ref.Attempt, contract.StateRunning, nil
	if current != nil && current.Ref != original.Ref && current.EndedAt == nil {
		replacement := w.attempt(currentID)
		replacement.Released = replacement.Unsent
		q.endAttempt(w, replacement, contract.OutcomePlanned, &contract.Cause{Operation: "worker", Code: duplicateReconciled}, nil)
	}
	old := w.attempt(id)
	old.Session, old.EndedAt, old.Outcome, old.Cause = session, nil, "", nil
	if old.Stop != nil {
		job.State = contract.StateStopping
	}
	w.note(job.ID, "restored live custody after a silence-based requeue")
}

func sameEnvironments(a, b map[string]contract.EnvironmentPreparation) bool {
	return maps.EqualFunc(a, b, func(x, y contract.EnvironmentPreparation) bool {
		return x.State == y.State && x.Detail == y.Detail && reflect.DeepEqual(x.RetryAt, y.RetryAt)
	})
}

// tools names every tool a live job needs (needs.tools), the only PATH
// facts placement reads; each worker reports which of them it has. The
// caller holds q.mu.
func (q *Queue) tools() []string {
	var out []string
	for id := range q.jobs {
		for _, v := range q.variants[id] {
			out = append(out, v.Tools...)
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// jobOr is a live job as this write leaves it so far, without touching it;
// nil once terminal.
func (w *txn) jobOr(id string) *store.Job {
	if j := w.jobs[id]; j != nil {
		if j.State.Terminal() {
			return nil
		}
		return j
	}
	return w.q.jobs[id]
}

func (w *txn) attemptOr(id string) *store.Attempt {
	if a := w.attempts[id]; a != nil {
		return a
	}
	return w.q.attempts[id]
}

// succeeds reports whether a check-in naming session as its previous one
// comes from the worker that holds this machine's attempts: the session is
// the bound one, or one the bound session took over before it recorded its
// own in custody.
func (m *machine) succeeds(session string) bool {
	return m != nil && session != "" && (session == m.rec.Session || slices.Contains(m.rec.Previous, session))
}

// checkinMachine creates or updates the machine's durable record when its
// identity, inventory or session changed.
//
// A rebind and the worker's custody update are two writes on two hosts. The
// worker can die between them, so its successor's custody names a session
// the queue already replaced. The record keeps every session a rebind
// replaced until the bound session checks in without a previous session,
// which it does only once its custody names it.
func (q *Queue) checkinMachine(w *txn, m *machine, c contract.Checkin) *store.Machine {
	if m == nil {
		rec := &store.Machine{ID: c.Machine, Session: c.Session, Version: c.Version, Inventory: *c.Inventory, FirstSeen: w.now}
		w.machines[c.Machine] = rec
		return rec
	}
	rec := &m.rec
	settled := c.Session == rec.Session && c.PreviousSession == "" && len(rec.Previous) > 0
	if settled || c.Session != rec.Session || c.Version != rec.Version || c.Inventory != nil && !reflect.DeepEqual(*c.Inventory, rec.Inventory) {
		rec = w.machine(c.Machine)
		switch {
		case c.Session != rec.Session:
			rec.Leaving, rec.Previous = false, nil
			if m.succeeds(c.PreviousSession) {
				rec.Previous = append(slices.Clone(m.rec.Previous), m.rec.Session)
			}
		case settled:
			rec.Previous = nil
		}
		rec.Session, rec.Version = c.Session, c.Version
		if c.Inventory != nil {
			rec.Inventory = *c.Inventory
		}
	}
	return rec
}

// reconcile applies one reported attempt that this session holds. It
// returns the directive for it, or stale when the queue no longer owns a
// process that may still run.
func (q *Queue) reconcile(w *txn, a *store.Attempt, r contract.AttemptReport) (*contract.Directive, bool) {
	id := store.AttemptID(a.Ref)
	alive := r.Phase != contract.PhaseExited && r.Phase != contract.PhaseReleased && r.Phase != contract.PhaseRefused
	if a.EndedAt != nil {
		switch {
		case r.Phase == contract.PhaseRecovering:
			return nil, false
		case r.Phase == contract.PhaseReleased:
			q.gone(w, w.attempt(id), nil, true)
			return nil, false
		case alive:
			return nil, true
		}
		return &contract.Directive{Ref: a.Ref, Action: contract.ActRelease}, false
	}
	if r.Stopping && (r.StopKind != "" && a.WorkerStop != r.StopKind || a.MemoryAtStop == nil && r.MemoryAtStop != nil) {
		wa := w.attempt(id)
		recordWorkerStop(wa, r.StopKind, r.MemoryAtStop)
		a = wa
	}
	if !a.Reported || a.Phase != r.Phase || r.StartedAt != nil && a.StartedAt == nil {
		wa := w.attempt(id)
		wa.Reported, wa.Phase = true, r.Phase
		if r.StartedAt != nil {
			q.started(w, wa, *r.StartedAt)
		}
		a = wa
	}
	switch r.Phase {
	case contract.PhaseRecovering:
		return nil, false // the worker holds custody but cannot yet signal the tree
	case contract.PhaseRefused:
		wa := w.attempt(id)
		wa.Released = true
		outcome := q.stopOutcome(wa)
		if outcome == contract.OutcomeHostFault {
			switch {
			case r.Cause.LaunchFaultCode() != "":
				outcome = contract.OutcomeJobFault
			case r.Cause != nil && deviceState[r.Cause.Code]:
				outcome = contract.OutcomePlanned
			}
		}
		q.endAttempt(w, wa, outcome, r.Cause, nil)
		if r.Cause != nil && deterministic[r.Cause.Code] {
			q.refused(w, w.job(a.Ref.Job), a.Machine, r.Cause)
		}
		q.afterRelease(w, a.Ref.Job)
		return &contract.Directive{Ref: a.Ref, Action: contract.ActRelease}, false
	case contract.PhaseReleased:
		q.gone(w, w.attempt(id), r.Cause, true)
		return &contract.Directive{Ref: a.Ref, Action: contract.ActRelease}, false
	case contract.PhaseExited:
		return nil, false // the result arrives through Complete
	}
	if s := a.Stop; s != nil {
		if s.Kill {
			return &contract.Directive{Ref: a.Ref, Action: contract.ActKill, Cause: s.Cause}, false
		}
		return &contract.Directive{Ref: a.Ref, Action: contract.ActStop, Save: s.Save, Grace: s.Grace, Cause: s.Cause}, false
	}
	return nil, false
}

// gone ends an attempt that stopped without a result: its machine was lost,
// its worker was replaced or no longer holds it, or it released. released
// records that the machine let it go. It is recorded before the attempt
// settles, so settlement and every post-release check (a cancellation
// waiting on this release) see it in the same write.
func (q *Queue) gone(w *txn, a *store.Attempt, cause *contract.Cause, released bool) {
	if released && !a.Released && a.EndedAt != nil {
		q.fenceMemoryStop(w, a, time.Time{})
		if legacyLoss(a) {
			a.LossReconciled = true
		}
	}
	a.Released = a.Released || released
	q.endAttempt(w, a, q.stopOutcome(a), cause, nil)
	if a.Released {
		q.afterRelease(w, a.Ref.Job)
	}
}

// stopOutcome attributes an attempt that ended without a result. A stop the
// queue ordered (pause, cancel, a planned move) settles as that stop however
// the attempt went; only an end nobody asked for is a host fault.
func (q *Queue) stopOutcome(a *store.Attempt) contract.Outcome {
	switch {
	case a.Stop != nil && a.Stop.Cause == contract.StopCancel:
		return contract.OutcomeCancelled
	case a.Stop != nil:
		return contract.OutcomePlanned
	}
	return contract.OutcomeHostFault
}

// unreported handles an attempt bound to this session that the check-in
// did not list.
func (q *Queue) unreported(w *txn, a *store.Attempt, mv *contract.MachineView) *contract.Directive {
	id := store.AttemptID(a.Ref)
	switch {
	case !a.Reported && a.EndedAt == nil && a.Stop == nil:
		// Granted and not yet seen by the worker: (re)send the start.
		if j := q.jobs[a.Ref.Job]; j != nil {
			l := q.launch(j, a, mv)
			return &contract.Directive{Ref: a.Ref, Action: contract.ActStart, Launch: &l}
		}
	case !a.Reported:
		// Stopped before the worker saw its start.
		q.gone(w, w.attempt(id), nil, true)
	default:
		// The worker no longer holds it: released, and lost if it never ended.
		q.gone(w, w.attempt(id), &contract.Cause{Operation: "worker", Class: "dropped"}, true)
	}
	return nil
}

// afterRelease settles a cancelled job whose last attempt just released.
func (q *Queue) afterRelease(w *txn, job string) {
	if j := w.job(job); j != nil && j.CancelledAt != nil && !j.State.Terminal() {
		q.settleCancel(w, j)
	}
}

// roomChanged reports a change in free room at the granularity jobs ask
// for: one core or one GiB.
func roomChanged(a, b contract.Sample, scratch uint64) bool {
	if a.MemoryStale != b.MemoryStale || int(a.FreeCPUs) != int(b.FreeCPUs) || len(a.Pools) != len(b.Pools) || len(a.Attempts) != len(b.Attempts) {
		return true
	}
	for i := range a.Pools {
		x, y := a.Pools[i], b.Pools[i]
		if x.Name != y.Name || x.FreeBytes>>30 != y.FreeBytes>>30 || x.Ceiling() != y.Ceiling() || x.BlocksStart() != y.BlocksStart() || x.AtReserve() != y.AtReserve() {
			return true
		}
	}
	if len(a.Disk) != len(b.Disk) {
		return true
	}
	for i, x := range a.Disk {
		y := b.Disk[i]
		fits := func(v contract.DiskVolume) bool {
			return v.FreeBytes >= v.FloorBytes && v.FreeBytes-v.FloorBytes >= scratch
		}
		if x.ID != y.ID || x.FloorBytes != y.FloorBytes || x.TotalBytes != y.TotalBytes ||
			x.FreeBytes>>30 != y.FreeBytes>>30 || fits(x) != fits(y) {
			return true
		}
	}
	return false
}

// admitStarts checks grants in plan order against the check-in that would
// deliver them. Reconciliation and first offer share one custody write.
func (q *Queue) admitStarts(w *txn, m *machine, sample contract.Sample, ready []string, reply *contract.CheckinReply) {
	pending := map[contract.AttemptRef]bool{}
	var starts []contract.Directive
	reply.Directives = slices.DeleteFunc(reply.Directives, func(d contract.Directive) bool {
		if d.Action != contract.ActStart {
			return false
		}
		pending[d.Ref] = true
		starts = append(starts, d)
		return true
	})
	if len(starts) == 0 || m.awaitingRAM(sample) || sample.MemoryStale {
		return
	}
	expected := map[contract.AttemptRef]map[string]uint64{}
	exclusive := map[contract.AttemptRef][]string{}
	fenced := map[string]bool{}
	hold := func(a *store.Attempt) {
		expected[a.Ref] = a.Expected
		if a.Whole {
			exclusive[a.Ref] = a.Devices
			return
		}
		for _, d := range m.rec.Inventory.Devices {
			if d.MemoryEnforced && slices.Contains(a.Devices, d.ID) && !contract.CapsDevice(a.EnforceDeviceMemory, a.CappedDevices, d.ID) {
				exclusive[a.Ref] = append(exclusive[a.Ref], d.ID)
			}
		}
	}
	for id := range q.attempts {
		a := w.attemptOr(id)
		if needsReleaseFence(a) {
			fenced[a.Ref.Job] = true
		}
		if a.Machine == m.rec.ID && !a.Released && !pending[a.Ref] {
			hold(a)
		}
	}
	slices.SortFunc(starts, func(x, y contract.Directive) int {
		a, b := w.attemptOr(store.AttemptID(x.Ref)), w.attemptOr(store.AttemptID(y.Ref))
		return cmp.Or(a.GrantedAt.Compare(b.GrantedAt), cmp.Compare(a.GrantOrder, b.GrantOrder), compare(x.Ref.Job, y.Ref.Job))
	})
	for _, d := range starts {
		id := store.AttemptID(d.Ref)
		a := w.attemptOr(id)
		if a.EndedAt != nil || fenced[a.Ref.Job] {
			continue
		}
		if a.Unsent && d.Launch.CacheOnly && d.Launch.Variant.MissingEnvironment(ready) != nil {
			wa := w.attempt(id)
			wa.Released = true
			q.endAttempt(w, wa, contract.OutcomePlanned, &contract.Cause{Operation: "environment", Code: contract.CauseEnvironmentNotReady}, nil)
			continue
		}
		hold(a)
		if sample.PoolsRoom(a.Ref, expected, exclusive) {
			if a.Unsent {
				w.attempt(id).Unsent = false
			}
			reply.Directives = append(reply.Directives, d)
			continue
		}
		shrinks := a.Unsent && coldDeviceGrantCouldShrink(a, sample, expected, exclusive)
		delete(expected, a.Ref)
		delete(exclusive, a.Ref)
		if a.Unsent && (shrinks || grantOutgrewPool(a, sample)) {
			wa := w.attempt(id)
			wa.Released = true
			q.endAttempt(w, wa, contract.OutcomePlanned, &contract.Cause{Operation: "grant", Code: "memory_reading_changed"}, nil)
		}
	}
}

// Only a never-sent cold grant may be resized. Test whether a smaller
// device slice alone would make the grant fit before releasing it to replan.
func coldDeviceGrantCouldShrink(a *store.Attempt, sample contract.Sample, expected map[contract.AttemptRef]map[string]uint64, exclusive map[contract.AttemptRef][]string) bool {
	if !a.EnforceDeviceMemory || a.Whole || len(a.Devices) != 1 {
		return false
	}
	card := a.Devices[0]
	if a.MemorySources[card] != contract.MemoryCapacity || a.Expected[card] <= 1 {
		return false
	}
	small := maps.Clone(a.Expected)
	small[card] = 1
	expected[a.Ref] = small
	fits := sample.PoolsRoom(a.Ref, expected, exclusive)
	expected[a.Ref] = a.Expected
	return fits
}

// A grant never sent to a worker can be replaced when fresh readings
// invalidate its size. Ordinary contention keeps the existing grant.
func grantOutgrewPool(a *store.Attempt, sample contract.Sample) bool {
	for _, p := range sample.Pools {
		bytes, held := a.Expected[p.Name]
		if !held || a.Whole && slices.Contains(a.Devices, p.Name) {
			continue
		}
		if bytes > p.Ceiling() {
			return true
		}
		source := a.MemorySources[p.Name]
		if (source == contract.MemoryCapacity || source == contract.MemoryMedian) && bytes > p.Reach(sample.Attempts) {
			return true
		}
	}
	return false
}

func (m *machine) awaitingRAM(s contract.Sample) bool {
	return !m.rec.MemoryStopAt.IsZero() && !s.At.After(m.rec.MemoryStopAt)
}

func (q *Queue) stopping(a *store.Attempt) bool {
	m := q.machines[a.Machine]
	return a.Stop != nil || a.EndedAt != nil || m != nil && m.workerStops[a.Ref]
}

// current returns the live, unended current attempt a worker report names.
func (q *Queue) current(ref contract.AttemptRef, machine, session string) *store.Attempt {
	a := q.attempts[store.AttemptID(ref)]
	j := q.jobs[ref.Job]
	if a == nil || j == nil || a.Machine != machine || a.Session != session || a.EndedAt != nil || j.Attempt != ref.Attempt {
		return nil
	}
	return a
}

// Complete accepts an attempt's result. Outputs are verified in the store
// outside the lock; the attempt is rechecked before the commit.
func (q *Queue) Complete(ctx context.Context, r contract.AttemptResult) error {
	q.mu.Lock()
	ok, epoch := q.current(r.Ref, r.Machine, r.Session) != nil, q.epoch
	q.mu.Unlock()
	if !ok {
		return contract.ErrStale
	}
	files := contract.FileManifest{}
	if r.Success {
		maps.Copy(files, r.Outputs)
	}
	for name, ref := range r.Kept {
		files["kept/"+name] = ref
	}
	statErr := q.statAll(ctx, "outputs", true, files)
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.current(r.Ref, r.Machine, r.Session) == nil {
		return contract.ErrStale
	}
	if err := q.fenced("outputs", epoch, files); err != nil {
		return err
	}
	if statErr != nil {
		return statErr
	}
	return q.tx(func(w *txn) error {
		a := w.attempt(store.AttemptID(r.Ref))
		a.Kept, a.Released, a.Phase = r.Kept, r.Released, contract.PhaseExited
		if r.StartedAt != nil {
			q.started(w, a, *r.StartedAt) // the command began and ended between two check-ins
		}
		w.see = append(w.see, refs(r.Kept)...)
		j := w.job(r.Ref.Job)
		a.ResultTransferred = j.Spec.WorkerData == contract.WorkerDataEphemeral
		outcome := r.Outcome
		switch {
		case j.CancelledAt != nil:
			outcome = contract.OutcomeCancelled
		case r.Success:
			outcome = contract.OutcomeAccepted
		case a.Stop != nil && outcome != contract.OutcomeJobFault:
			outcome = q.stopOutcome(a)
		case outcome == "" || outcome == contract.OutcomeAccepted:
			outcome = contract.OutcomeJobFault
		}
		q.endAttempt(w, a, outcome, r.Cause, &r)
		if a.Released {
			q.afterRelease(w, j.ID)
		}
		return nil
	})
}

// reconcileDeletion reads the exact retained attempt, which leaves the live
// set as soon as Complete commits. Checkin already bound the machine session.
func reconcileDeletion(tx *store.Tx, machine string, r contract.AttemptReport, reply *contract.CheckinReply) error {
	var a store.Attempt
	ok, err := tx.Get(store.Attempts, store.AttemptID(r.Ref), &a)
	if err != nil {
		return err
	}
	if !ok || a.Machine != machine || !a.ResultTransferred || !a.Released {
		reply.Stale = append(reply.Stale, r.Ref)
		return nil
	}
	if r.Phase == contract.PhaseExited {
		reply.Directives = append(reply.Directives, contract.Directive{Ref: r.Ref, Action: contract.ActRelease, ResultAccepted: true})
		return nil
	}
	d := r.Deletion
	if !d.Verified || d.Machine != machine || d.At.IsZero() || !slices.Equal(d.Removed, []string{"attempt_tree", "custody_payload"}) {
		return nil
	}
	if a.Deletion == nil {
		a.Deletion = d
		if err := tx.PutAttempt(&a); err != nil {
			return err
		}
	}
	reply.DeletionAcks = append(reply.DeletionAcks, r.Ref)
	return nil
}

// PublishCheckpoint accepts a generation for the current attempt only,
// above the accepted generation, after every file is in the store.
func (q *Queue) PublishCheckpoint(ctx context.Context, p contract.CheckpointPublication) (contract.CheckpointAck, error) {
	var epoch uint64
	check := func() (contract.CheckpointAck, bool, error) {
		if q.current(p.Ref, p.Machine, p.Session) == nil {
			return contract.CheckpointAck{}, false, contract.ErrStale
		}
		var accepted int64
		if c := q.jobs[p.Ref.Job].Checkpoint; c != nil {
			accepted = c.Generation
		}
		if p.Checkpoint.Generation <= accepted {
			return contract.CheckpointAck{Generation: accepted}, false, nil
		}
		return contract.CheckpointAck{}, true, nil
	}
	q.mu.Lock()
	ack, ok, err := check()
	epoch = q.epoch
	q.mu.Unlock()
	if !ok {
		return ack, err
	}
	files := contract.FileManifest{contract.CheckpointMarker: p.Marker}
	for name, ref := range p.Checkpoint.Files {
		files[name] = ref
	}
	statErr := q.statAll(ctx, "checkpoint", true, files)
	q.mu.Lock()
	defer q.mu.Unlock()
	if ack, ok, err := check(); !ok {
		return ack, err
	}
	if err := q.fenced("checkpoint", epoch, files); err != nil {
		return contract.CheckpointAck{}, err
	}
	if statErr != nil {
		return contract.CheckpointAck{}, statErr
	}
	err = q.tx(func(w *txn) error {
		a := w.attempt(store.AttemptID(p.Ref))
		a.LastSave = w.now
		j := w.job(p.Ref.Job)
		j.Checkpoint = &store.Checkpoint{Generation: p.Checkpoint.Generation, Files: p.Checkpoint.Files, Marker: p.Marker, Target: a.Target,
			SaveSeconds: p.SaveSeconds, Attempt: a.Ref.Attempt, Machine: a.Machine, At: w.now}
		w.see = append(w.see, refs(files)...)
		return nil
	})
	if err != nil {
		return contract.CheckpointAck{}, err
	}
	return contract.CheckpointAck{Accepted: true, Generation: p.Checkpoint.Generation}, nil
}

// AppendLogs stores log chunks of attempts this session holds. A batch
// naming anything else is refused whole, so a retry never duplicates.
func (q *Queue) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, c := range b.Chunks {
		a := q.attempts[store.AttemptID(c.Ref)]
		if a == nil || a.Machine != b.Machine || a.Session != b.Session {
			return contract.ErrStale
		}
	}
	if len(b.Chunks) == 0 {
		return nil
	}
	return q.tx(func(w *txn) error {
		w.extra = append(w.extra, func(tx *store.Tx) error {
			for _, c := range b.Chunks {
				if _, err := tx.Append(store.Logs, store.LogRow{Job: c.Ref.Job, Attempt: c.Ref.Attempt, At: w.now, Text: c.Text}, c.Ref.Job, w.now.UnixNano()); err != nil {
					return err
				}
			}
			return nil
		})
		return nil
	})
}

// Sleep treats a sleeping machine's attempts as moved now: they resume
// elsewhere from their last accepted save, with no retry charge. The machine
// takes no new work until it checks in again after waking.
func (q *Queue) Sleep(ctx context.Context, n contract.SleepNotice) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	m := q.machines[n.Machine]
	if m == nil || m.rec.Session != n.Session {
		return contract.ErrStale
	}
	m.lost = true
	return q.tx(func(w *txn) error {
		for id, a := range q.attempts {
			if a.Machine == n.Machine && a.Session == n.Session && a.EndedAt == nil {
				q.endAttempt(w, w.attempt(id), contract.OutcomePlanned, &contract.Cause{Operation: "machine", Class: "sleep"}, nil)
			}
		}
		return nil
	})
}

// started records that the attempt's command began at the worker's stamp
// at. The queue may hear of a start late (a check-in after a restart grace,
// or only the result), so the start window is judged by when the command
// began, never by when the report arrived: a production start after its
// cutoff fails the job start_deadline_exceeded, and finish stops the
// attempt; its result is not accepted.
func (q *Queue) started(w *txn, a *store.Attempt, at time.Time) {
	if a.StartedAt != nil {
		return
	}
	a.StartedAt = tptr(w.now)
	j := w.job(a.Ref.Job)
	late := j.Starts == 0 && j.StartBy != nil && at.After(*startBy(j, w.now))
	j.Starts++
	delete(j.Refused, a.Machine)
	w.note(j.ID, "started")
	if late && j.Attempt == a.Ref.Attempt && !j.State.Terminal() && j.CancelledAt == nil {
		q.finish(w, j, contract.StateFailed, "start_deadline_exceeded", "production start deadline exceeded")
	}
}

// launch is everything the worker needs to run one attempt.
func (q *Queue) launch(j *store.Job, a *store.Attempt, mv *contract.MachineView) contract.Launch {
	s := j.Spec
	l := contract.Launch{
		Ref: a.Ref, Project: s.Project, Class: s.Class, Command: s.Run.Command, Workdir: s.Run.Workdir, Env: s.Run.Env,
		Sidecars: s.Run.Sidecars, Devices: a.Devices, WholeDevices: a.Whole, Cores: a.Cores, Expected: a.Expected,
		SharedInputs: s.SharedInputs, Models: s.ModelSnapshots, Outputs: s.Outputs, KeepOnFailure: s.KeepOnFailure,
		Resumable: s.Resumable, CheckpointPolicy: s.CheckpointPolicy, Logs: s.Logs, WorkerData: s.WorkerData,
		Extension: q.extensionFor(s), Args: s.Args,
		EnforceDeviceMemory: a.EnforceDeviceMemory, CappedDevices: a.CappedDevices,
		OOMScoreAdj: 1000,
	}
	if s.Class == "production" {
		l.OOMScoreAdj = 500
	}
	if e := s.Execution; e != nil {
		l.Command, l.Workdir, l.Env, l.Sidecars = e.Main.Command, e.Main.Workdir, e.Main.Env, e.Sidecars
	}
	if j.StartBy != nil && j.Starts == 0 {
		l.StartBy = startBy(j, q.clock.Now())
	}
	if vs := q.variants[j.ID]; a.Variant >= 0 && a.Variant < len(vs) {
		l.Variant = vs[a.Variant]
		ephemeral := s.WorkerData == contract.WorkerDataEphemeral
		l.RetainEnvironment = ephemeral && l.Variant.RetainsPublicEnvironment(mv)
		l.CacheOnly = l.Variant.PreparesBeforeGrant(ephemeral, mv)
		l.Check = a.Prepare && l.Variant.Extension != ""
		if len(s.ExtensionCheck) > 0 && l.Variant.Extension != "" {
			l.Check, l.CheckOnly = true, true // `myce extension check`: qualify, run nothing else
		}
	}
	if s.MemoryLimitGB != nil {
		l.MemoryLimit = uint64(*s.MemoryLimitGB * (1 << 30))
	}
	if d, err := time.ParseDuration(s.WallTime); err == nil {
		l.WallTime = d
	}
	if len(s.Files) > 0 || j.Dependency != nil {
		l.Inputs = contract.FileManifest{}
		for k, v := range s.Files {
			if k == contract.SourceBundle {
				src := v
				l.Source = &src // unpacked into the work folder, never copied as a file
				continue
			}
			l.Inputs[k] = v
		}
		if j.Dependency != nil {
			for k, v := range j.Dependency.Files {
				l.Inputs[k] = v
			}
		}
	}
	if c := j.Checkpoint; c != nil {
		l.Resume = &contract.FileCheckpoint{Generation: c.Generation, Files: c.Files}
		l.SaveTime = time.Duration(c.SaveSeconds * float64(time.Second))
	}
	if m := q.machines[a.Machine]; m != nil {
		if len(m.rec.Inventory.Lanes) != 0 && a.Target.OS != "" {
			l.Variant.Target = a.Target
		}
		l.Interruption = q.interruption(m)
	}
	return l
}

// interruption is the machine's measured mean time between interruptions:
// its lifetime over the attempts it lost or moved, plus one.
func (q *Queue) interruption(m *machine) time.Duration {
	n := 1
	for _, o := range q.obs {
		if o.Machine == m.rec.ID && (o.Outcome == contract.OutcomeHostFault || o.Outcome == contract.OutcomePlanned) {
			n++
		}
	}
	return q.clock.Now().Sub(m.rec.FirstSeen) / time.Duration(n)
}

// deviceState are the launch refusals that name the machine's device state
// rather than a fault of the host or the route: a device gone or faulted, or
// held by an attempt it can't share (contract.SharesDevice). The planner
// grants by the same rule on the inventory and attempt list this same
// check-in reports, so a refusal means the queue's view was behind the
// worker's; the check-in brings it level before the next pass. It is no host
// fault, and the route's success is not charged for it.
var deviceState = map[string]bool{"device_busy": true, "device_unavailable": true}

// deterministic are the launch refusals a rerun on the same machine meets
// again: a failed environment build, a runner that can't start the tree.
// A busy or missing card, staging and restore can clear by themselves.
var deterministic = map[string]bool{"environment_failed": true, "launch_failed": true, "attempt_dirs": true, "custody_unwritable": true}

// refused records a deterministic launch refusal. A machine that refused
// the job twice running can't run it; once that holds on every machine that
// can, the job fails with that finding instead of being granted again on
// every pass (spec 2.4, item 10).
func (q *Queue) refused(w *txn, j *store.Job, machine string, cause *contract.Cause) {
	if j == nil || j.State.Terminal() || j.CancelledAt != nil {
		return
	}
	if j.Refused == nil {
		j.Refused = map[string]int{}
	}
	j.Refused[machine]++
	compatible := 0
	for id, m := range q.machines {
		if !slices.ContainsFunc(q.variants[j.ID], func(v contract.Variant) bool {
			lane, ok := m.rec.Inventory.Lane(v.Target)
			return ok && lane.Allows(v)
		}) {
			continue
		}
		if j.Refused[id] < 2 {
			return
		}
		compatible++
	}
	if compatible > 0 {
		j.Cause = cause
		detail := cause.Code
		if cause.Reason != "" {
			detail = cause.Reason
		}
		q.finish(w, j, contract.StateFailed, cause.Code,
			"every machine that can run this job refused its launch twice ("+detail+"). Check the job's logs, fix the cause, and resubmit.")
	}
}

// retainProgress keeps an attempt's newest application progress report
// (r6.77's rule). The file's modification time orders reports from one
// session, whatever the transport delay: a repeat or an older file never
// renews freshness, and a stage never goes backwards. The slowest interval
// between updates so far is the cadence that judges staleness.
func retainProgress(old *store.AppProgress, p contract.ProgressReport, now time.Time) *store.AppProgress {
	cadence := 0.0
	if old != nil {
		if !p.UpdatedAt.After(old.UpdatedAt) || (old.StageIndex != nil && p.StageIndex != nil && *p.StageIndex < *old.StageIndex) {
			return old
		}
		cadence = max(old.Cadence, p.UpdatedAt.Sub(old.UpdatedAt).Seconds())
	}
	return &store.AppProgress{ProgressReport: p, ReceivedAt: now, Cadence: cadence}
}
