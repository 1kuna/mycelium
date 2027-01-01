package core

import (
	"cmp"
	"context"
	"fmt"
	"iter"
	"log"
	"maps"
	"reflect"
	"slices"
	"sync"
	"time"
	"unicode/utf8"

	"mycelium/v7/contract"
	"mycelium/v7/internal/slowlog"
	"mycelium/v7/room"
	"mycelium/v7/store"
)

// Only an outstanding wait holds memory. Missing a hint costs at most
// the usual check-in interval. A late disconnect cannot remove a new wait.
type checkinHints struct {
	waits   sync.Map
	mu      sync.Mutex
	present map[string]*presence // by machine
	now     func() time.Time     // the system's when nil
}

func (h *checkinHints) WatchCheckin(id contract.WorkerSession) (<-chan struct{}, func()) {
	c := make(chan struct{}, 1)
	h.waits.Store(id, c)
	h.came(id)
	return c, func() { h.waits.CompareAndDelete(id, c); h.went(id) }
}

func (h *checkinHints) WakeCheckin(id contract.WorkerSession) {
	if waiter, ok := h.waits.Load(id); ok {
		select {
		case waiter.(chan struct{}) <- struct{}{}:
		default:
		}
	}
}

// workerOrder is what an attempt's worker still has to hear from the queue.
type workerOrder struct {
	start, kill bool
	stop        contract.StopCause
}

func orderFor(a *store.Attempt) workerOrder {
	switch {
	case a == nil || !a.Live() || a.EndedAt != nil:
		return workerOrder{}
	case a.Stop != nil:
		return workerOrder{stop: a.Stop.Cause, kill: a.Stop.Kill}
	}
	return workerOrder{start: a.Unsent}
}

// newOrder reports whether a commit gave the attempt's worker something new
// to do. Reports, delivery and repeated passes leave the order as it was.
func newOrder(before, after *store.Attempt) bool {
	order := orderFor(after)
	return order != workerOrder{} && order != orderFor(before)
}

func (h *checkinHints) wake(ids []contract.WorkerSession) {
	for _, id := range ids {
		h.WakeCheckin(id)
	}
}

// Check-in periods: about a second while anything changes for the machine,
// longer when nothing does. Placement and controls use the measured allowance.
const (
	busyPeriod = time.Second
	idlePeriod = contract.IdlePeriod
	gapWindow  = 16
)

// allowance is the measured check-in allowance: three periods, or twice the
// longest recent gap between check-ins, whichever is longer.
func (m *machine) allowance() time.Duration {
	a := contract.SilentPeriods * m.period
	for _, g := range m.gaps {
		a = max(a, 2*g)
	}
	return max(a, contract.SilentPeriods*busyPeriod)
}

// written is what an attempt had on disk under reservations its worker has
// ended. The files stay until its result is delivered.
type written struct {
	bytes uint64
	gone  time.Time // the disk reading that came with the first report without it
	stays bool      // the worker can't delete them
}

// noteWritten follows what attempts still have on disk from m's last sample to
// c's. It goes with the first reading taken after they were reported gone.
func (m *machine) noteWritten(c contract.Checkin) {
	held := map[uint64]bool{}
	for w := range privateWrites(c.Sample) {
		held[w.ID] = true
	}
	for w := range privateWrites(m.sample) {
		if !held[w.ID] {
			if m.written == nil {
				m.written = map[contract.AttemptRef]written{}
			}
			on := m.written[w.Owner]
			on.bytes = contract.AddBytes(on.bytes, w.Peak-min(w.Peak, w.Remaining))
			m.written[w.Owner] = on
		}
	}
	for ref, on := range m.written {
		i := slices.IndexFunc(c.Attempts, func(r contract.AttemptReport) bool { return r.Ref == ref && r.Phase != contract.PhaseReleased })
		switch {
		case i >= 0:
			on.gone, on.stays = time.Time{}, c.Attempts[i].FilesStay
		case on.gone.IsZero():
			on.gone = c.Sample.DiskAt
		case c.Sample.DiskAt.After(on.gone):
			delete(m.written, ref)
			continue
		}
		m.written[ref] = on
	}
}

// diskLeaving is what attempts whose processes are gone will give back on m,
// and how many of them can't.
func (q *Queue) diskLeaving(m *machine) (n uint64, stay int) {
	leaves := func(ref contract.AttemptRef) bool {
		a := q.attempts[store.AttemptID(ref)]
		return a == nil || a.Phase == contract.PhaseExited
	}
	for w := range privateWrites(m.sample) {
		if leaves(w.Owner) && !m.written[w.Owner].stays {
			n = contract.AddBytes(n, w.Peak)
		}
	}
	for ref, on := range m.written {
		if on.stays {
			stay++
		} else if leaves(ref) {
			n = contract.AddBytes(n, on.bytes)
		}
	}
	return n, stay
}

// privateWrites are the reservations for files that go with their attempt.
func privateWrites(s contract.Sample) iter.Seq[contract.PendingWrite] {
	return func(yield func(contract.PendingWrite) bool) {
		for _, v := range s.Disk {
			for _, w := range v.Writes {
				if v.StateRoot && w.Content == "" && w.Owner.Job != "" && !yield(w) {
					return
				}
			}
		}
	}
}

type machineContact struct {
	session  string
	previous []string
	ledger   string
	arrived  time.Time
}

func (q *Queue) bindContact(m *store.Machine) {
	q.contactMu.Lock()
	defer q.contactMu.Unlock()
	c := q.contacts[m.ID]
	if c.session != m.Session {
		c.arrived = time.Time{}
	}
	c.session, c.previous, c.ledger = m.Session, m.Previous, m.Ledger
	q.contacts[m.ID] = c
}

// noteContact records transport liveness separately from accepted reports.
// A timed-out request is evidence until its arrival ages out. Its sample and
// directives still require a non-cancelled reconciliation under mu.
func (q *Queue) noteContact(c contract.Checkin) {
	q.contactMu.Lock()
	defer q.contactMu.Unlock()
	bound, ok := q.contacts[c.Machine]
	if !ok || bound.ledger != "" && bound.ledger != c.Ledger {
		return
	}
	if c.Session != bound.session && (slices.Contains(bound.previous, c.Session) ||
		c.PreviousSession == "" || c.PreviousSession != bound.session && !slices.Contains(bound.previous, c.PreviousSession)) {
		return
	}
	bound.arrived = q.clock.Now()
	q.contacts[c.Machine] = bound
}

// overtaken reports a check-in that arrives after a newer one from the same
// worker process. It can't know about a start the newer one was given, so
// reading its omission as "never arrived" would run the job a second time.
func (q *Queue) overtaken(c contract.Checkin) bool {
	m := q.machines[c.Machine]
	return m != nil && c.DeliveryNumber != 0 && c.DeliverySession == m.sender && c.DeliveryNumber <= m.delivery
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
	if c.Round != 0 && q.moved != nil {
		return q.answerMoved(c)
	}
	waiting := q.clock.Now()
	q.mu.state.Lock()
	if q.overtaken(c) {
		q.mu.state.Unlock()
		return contract.CheckinReply{}, contract.ErrStale
	}
	if q.mu.reserved {
		if err := ctx.Err(); err != nil {
			q.mu.state.Unlock()
			return contract.CheckinReply{}, err
		}
		if reply, ok := q.heartbeat(q.report(c)); ok {
			q.mu.state.Unlock()
			return reply, nil
		}
		// Reconcile from scratch after the previous decision installs or
		// rolls back. Never send a directive from the speculative pass.
		q.mu.wait(&q.mu.checkins)
	}
	q.mu.begin(waiting)
	defer q.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return contract.CheckinReply{}, err
	}
	if q.overtaken(c) { // while it waited
		return contract.CheckinReply{}, contract.ErrStale
	}
	now := q.clock.Now()
	var reply contract.CheckinReply
	c = q.report(c)
	changed, err := q.reconcileCheckin(q.tx, c, now, &reply)
	if err != nil {
		return contract.CheckinReply{}, err
	}
	if q.machines[c.Machine] == nil {
		return contract.CheckinReply{}, errorf("machine %s vanished", c.Machine)
	}
	// A start can be replayed with a different save. Leave every file
	// handed to a worker to ordinary retention in case it is still restoring.
	for _, d := range reply.Directives {
		if d.Launch != nil && d.Launch.Resume != nil {
			for _, f := range d.Launch.Resume.Files {
				delete(q.fresh, f.SHA256)
			}
		}
	}
	q.publishCheckin(c, now, changed, &reply)
	return reply, nil
}

// Run the same reconciliation against committed memory. Only a report
// requiring no durable work and returning no custody decisions can pass a
// writer. An expiry can turn an apparently steady live report into a
// recovery. Include every attempt on this machine, even omitted grants.
func (q *Queue) heartbeat(c contract.Checkin) (contract.CheckinReply, bool) {
	var reply contract.CheckinReply
	if w := q.pending; w != nil {
		if w.reportFence == c.Machine || w.machines[c.Machine] != nil {
			return reply, false
		}
		for _, a := range w.attempts {
			if a.Machine == c.Machine {
				return reply, false
			}
		}
	}
	var staged *txn
	stage := func(fn func(*txn) error) (err error) {
		staged, err = q.stage(fn)
		return err
	}
	now := q.clock.Now()
	_, err := q.reconcileCheckin(stage, c, now, &reply)
	if err != nil || staged != nil || reply.PrepareKey != "" ||
		len(reply.Directives)+len(reply.ReleaseAcks)+len(reply.DeletionAcks) != 0 {
		return contract.CheckinReply{}, false
	}
	// A missing attempt can be reported stale from the committed ledger.
	// The pending decision above cannot add one on this machine. Leave
	// refusals of still-tracked attempts to the ordinary reconciliation.
	for _, ref := range reply.Stale {
		if q.attempts[store.AttemptID(ref)] != nil {
			return contract.CheckinReply{}, false
		}
	}
	q.publishCheckin(c, now, false, &reply)
	return reply, true
}

// report is c with what the queue adds to its readings. It does so before
// anything looks at them, so that the check of a grant counts running work
// just as the plan that made the grant did.
func (q *Queue) report(c contract.Checkin) contract.Checkin {
	c = q.diskReport(c)
	if m := q.machines[c.Machine]; m != nil {
		c.Sample = withGrowth(m.sample, c.Sample)
	}
	return c
}

// The worker timestamps the free-space reading independently of memory.
// A retransmission cannot supersede newer receipts in the same session.
func (q *Queue) diskReport(c contract.Checkin) contract.Checkin {
	s := &c.Sample
	if m := q.machines[c.Machine]; m != nil && m.rec.Session == c.Session && s.DiskAt.Before(m.sample.DiskAt) {
		s.DiskAt, s.Disk, s.DiskStale = m.sample.DiskAt, m.sample.Disk, true
		return c
	}
	if !s.HasVolumeLedger() {
		return c
	}
	var state, cache bool
	seen := map[uint64]bool{}
	for _, v := range s.Disk {
		if v.WritesUnpaired || v.ID == "" || v.StateRoot && state || v.CacheRoot && cache {
			s.DiskStale = true
		}
		state, cache = state || v.StateRoot, cache || v.CacheRoot
		for _, row := range v.Writes {
			if row.ID == 0 || seen[row.ID] || row.Remaining > row.Peak {
				s.DiskStale = true
			}
			seen[row.ID] = true
		}
	}
	s.DiskStale = s.DiskStale || !state || !cache
	return c
}

// Reconciliation builds directives in private. Retained acknowledgements
// are filled in by the transaction when it checks the retained attempt.
func (q *Queue) reconcileCheckin(change func(func(*txn) error) error, c contract.Checkin, now time.Time, reply *contract.CheckinReply) (bool, error) {
	m := q.machines[c.Machine]
	if m == nil && c.Inventory == nil {
		// A machine the queue doesn't know (new, or forgotten after it left
		// while gone): its worker sends its inventory again.
		return false, apiErr(404, contract.CodeMachineUnknown, "machine is unknown; check in with its inventory")
	}
	if m != nil && m.rec.Ledger != "" && m.rec.Ledger != c.Ledger {
		return false, apiErr(409, contract.CodeMachineCustodyMissing, "the worker's custody ledger changed; reinstall as a new machine")
	}
	related := m == nil || m.rec.Session == "" || c.Session == m.rec.Session ||
		!slices.Contains(m.rec.Previous, c.Session) && m.succeeds(c.PreviousSession)
	reported := map[string]contract.AttemptReport{}
	for _, r := range c.Attempts {
		reported[store.AttemptID(r.Ref)] = r
	}
	custodyIncomplete := c.Ledger != "" && !c.LedgerComplete
	if m == nil {
		for _, a := range q.attempts {
			if a.Machine == c.Machine && a.Ledger != "" && a.Ledger != c.Ledger {
				return false, apiErr(409, contract.CodeMachineCustodyMissing, "the worker's custody ledger changed; reinstall as a new machine")
			}
		}
	}
	if (m == nil || !related) && c.PreviousSession == "" && q.missingLedger(c, reported, m != nil) {
		return false, apiErr(409, contract.CodeMachineCustodyMissing, "the worker has no prior custody ledger; reinstall as a new machine")
	}
	if !related && !m.lost {
		if wait := q.lossDeadlines(now)[c.Machine].deadline.Sub(now); wait > 0 {
			return false, &contract.APIError{Status: 409, Code: contract.CodeMachineSessionConflict,
				Message: "the previous worker session still holds this machine", RetryAfter: wait}
		}
	}
	changed := false
	err := change(func(w *txn) error {
		w.reportFence = c.Machine
		rec := q.checkinMachine(w, m, c)
		w.noteRAMReading(rec, c)
		if len(rec.CachedResults) > 0 {
			rec = w.machine(c.Machine)
			rec.CachedResults = nil
		}
		c.Sample = c.Sample.WithInteractiveReserve(rec.InteractiveReserveGB)
		w.checkinEvidence = c.Sample
		envMachine := contract.MachineView{Inventory: admissionInventory(rec), PublicEnvironments: c.PublicEnvironments, BuildStaging: c.BuildStaging}
		for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
			old := q.attempts[id]
			if old.Machine != c.Machine {
				continue
			}
			if !related && old.Executable() {
				q.expireGrant(w, w.attempt(id))
				old = w.attemptOr(id)
				if !old.Live() {
					continue
				}
			}
			r, present := reported[id]
			if !present && old.EndedAt != nil && !old.Unsent && completeLedger(c, old) {
				// This is the complete original launch ledger. Settlement
				// precludes another offer, and cleanup is the only way the
				// worker can drop an entry it used to launch work.
				a := w.attempt(id)
				a.ReleaseSource = "custody_ledger"
				q.releaseAttempt(w, a, nil)
				continue
			}
			if !present && !old.Unsent && !old.Executable() && old.Ledger == "" {
				// Omission and session ancestry cannot account for a historical
				// release. Preserve the original session for the exact receipt.
				continue
			}
			if old.Session != c.Session {
				inherited := related && m.succeeds(old.Session)
				exact := present && c.PreviousSession == old.Session && !old.Executable()
				if !inherited && !exact {
					continue
				}
				if m == nil {
					// Leave retired the inventory. Restore the proven
					// predecessor until the worker saves its new session.
					rec.Previous = []string{old.Session}
				}
				w.attempt(id).Session = c.Session
			}
			a := w.attemptOr(id)
			// A rollback can make the launch and completion inventories
			// identical. Remember a change on every affected live trial.
			if c.Inventory != nil && !a.Unsent && a.EndedAt == nil && a.ComparisonFingerprint != "" &&
				!a.ComparisonInvalidated && q.comparisonChanged(a, rec.Inventory) {
				a = w.attempt(id)
				a.ComparisonInvalidated = true
			}
			if present {
				q.tryRecover(w, a, r)
			} else if c.Ledger == "" || c.LedgerComplete || a.Unsent {
				if d := q.unreported(w, a, &envMachine, c); d != nil {
					reply.Directives = append(reply.Directives, *d)
				}
			}
		}
		for _, id := range slices.Sorted(maps.Keys(reported)) {
			r := reported[id]
			a := w.attemptOr(id)
			// A deletion receipt settles a released attempt. One the queue
			// still holds live (ended without a result: abandoned) is
			// released first; the worker repeats the receipt until acked.
			if a == nil && retainedReport(r) && (r.Phase != contract.PhaseReleased || r.Deletion != nil) {
				w.extra = append(w.extra, func(tx *store.Tx) error {
					return reconcileRetained(tx, c, r, w.now, reply)
				})
				continue
			}
			if r.Phase == contract.PhaseReleased && (a == nil || a.Machine == c.Machine && a.Session == c.Session && !a.Unsent) {
				reply.ReleaseAcks = append(reply.ReleaseAcks, r.Ref)
				if a == nil {
					continue // the previous acknowledgement may have been lost
				}
			}
			if a == nil || a.Machine != c.Machine || a.Session != c.Session || a.Unsent {
				reply.Stale = append(reply.Stale, r.Ref)
				continue
			}
			if d, stale := q.reconcile(w, a, r); stale {
				reply.Stale = append(reply.Stale, r.Ref)
			} else if d != nil {
				reply.Directives = append(reply.Directives, *d)
			}
		}
		for _, r := range c.Sample.Attempts {
			id := store.AttemptID(r.Ref)
			a := w.attemptOr(id)
			if _, ok := reported[id]; !ok || a == nil || a.Machine != c.Machine || a.Session != c.Session || !a.Executable() {
				continue
			}
			if peaks := mergePeakSamples(a.PeakSamples, r.HighWater, a.Expected); !maps.Equal(peaks, a.PeakSamples) {
				w.attempt(id).PeakSamples = peaks
			}
		}
		if changed := w.machines[c.Machine]; changed != nil {
			rec = changed
		}
		q.settlePreparations(w, rec, c)
		rec = cmp.Or(w.machines[c.Machine], rec)
		builds := q.selectedBuilds(w, rec, c, custodyIncomplete)
		if m != nil {
			if err := q.admitStarts(w, rec, envMachine.Inventory, c, builds, reply); err != nil {
				return err
			}
			if key := q.plan.Yields[c.Machine]; key != "" && reply.PrepareKey == "" && q.yields(key, c) {
				reply.PrepareInstead = key
			}
		}
		changed = len(w.jobs)+len(w.attempts)+len(w.machines) > 0
		return nil
	})
	return changed, err
}

// publishCheckin installs volatile placement inputs after the custody write.
func (q *Queue) publishCheckin(c contract.Checkin, now time.Time, changed bool, reply *contract.CheckinReply) {
	delete(q.following, c.Machine)
	q.publishContact(c, now, changed, reply)
	if m := q.machines[c.Machine]; m != nil && c.DeliveryNumber != 0 {
		m.sender, m.delivery = c.DeliverySession, c.DeliveryNumber
	}
	demand := q.currentDemand()
	releasePreparations(c, reply, demand.live)
	q.shareBuilds(c, reply)
	reply.NeededVersion = demand.version
	if c.NeededVersion != demand.version {
		reply.Needed = demand.needed
	}
}

// withGrowth works out how fast the most each attempt has held grew since the
// reading before, for workers that do not measure it themselves. Memory that
// goes and comes back is no growth.
func withGrowth(was, now contract.Sample) contract.Sample {
	dt := now.At.Sub(was.At).Seconds()
	before := map[contract.AttemptRef]contract.AttemptReading{}
	for _, r := range was.Attempts {
		before[r.Ref] = r
	}
	now.Attempts = slices.Clone(now.Attempts)
	for i := range now.Attempts {
		r := &now.Attempts[i]
		old, ok := before[r.Ref]
		switch {
		case r.Growth != nil || !ok || dt < 0:
		case dt == 0: // the same reading again
			r.Growth = old.Growth
		default:
			r.Growth = map[string]float64{}
			for pool, n := range r.HighWater {
				r.Growth[pool] = (float64(n) - float64(old.HighWater[pool])) / dt
			}
		}
	}
	return now
}

// learned gives running guesses the sizes they have turned out to have. Only a
// plan knows them, from history, so they come from the newest grant on their
// machine: what was decided last is what everything there is counted by.
func learned(running []contract.RunningAttempt, granted []*store.Attempt) {
	if len(granted) == 0 {
		return
	}
	for _, known := range slices.MaxFunc(granted, compareGrants).Guesses {
		for i := range running {
			if running[i].Ref == known.Ref {
				running[i].Known = known.Need
			}
		}
	}
}

// counts is what the attempts on c's machine count for where that is less than
// their grant. Its worker goes by the same numbers, so a launch or a build
// there finds the room the plan found.
func (q *Queue) counts(c contract.Checkin, now time.Time) (out []contract.Sized) {
	var running []contract.RunningAttempt
	var granted []*store.Attempt
	for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
		if a := q.attempts[id]; a.Machine == c.Machine && a.Live() {
			running, granted = append(running, q.attemptView(a)), append(granted, a)
		}
	}
	learned(running, granted)
	readings := map[contract.AttemptRef]*contract.AttemptReading{}
	for i := range c.Sample.Attempts {
		readings[c.Sample.Attempts[i].Ref] = &c.Sample.Attempts[i]
	}
	for i := range running {
		a := &running[i]
		need, less := map[string]uint64{}, false
		for pool, n := range room.Of(a, readings[a.Ref], now).Need {
			need[pool] = uint64(n)
			less = less || need[pool] < a.Expected[pool]
		}
		if less {
			out = append(out, contract.Sized{Ref: a.Ref, Need: need})
		}
	}
	return out
}

func (q *Queue) publishContact(c contract.Checkin, now time.Time, changed bool, reply *contract.CheckinReply) {
	// Heartbeats can change available memory without a durable commit.
	q.placementVersion.Add(1)
	// Speculative transfers belong to the policy snapshot that selected them.
	m := q.machines[c.Machine]
	if f := c.Sample.InputFetch; f != nil {
		// A worker reports just its last refusal. Keep earlier ones locally,
		// without enlarging check-ins or mutating snapshots already being planned.
		report := *f
		if prev := m.sample.InputFetch; prev != nil && f.Failed != "" {
			report.Refused = prev.Refused
			if id := prev.Failed; id != "" && id != f.Failed {
				report.Refused = map[string]string{}
				for job, why := range prev.Refused {
					if j := q.jobs[job]; j != nil && j.State == contract.StateQueued {
						report.Refused[job] = why
					}
				}
				if j := q.jobs[id]; j != nil && j.State == contract.StateQueued {
					report.Refused[id] = prev.Refusal(id)
				}
			}
		}
		c.Sample.InputFetch = &report
	}
	if hint := q.plan.Prefetch[c.Machine]; hint != "" && q.currentTransferPlan() &&
		(!q.plan.PublicModelsOnly[c.Machine] || c.Sample.InputFetch != nil) && c.Sample.InputFetch.Refusal(hint) == "" {
		reply.Prefetch = hint
	}
	q.checkinHints.heard(c.Machine, c.Session, now)
	custodyIncomplete := c.Ledger != "" && !c.LedgerComplete

	var offered string
	if reply.Recipe != nil {
		offered = reply.PrepareKey
	}
	building := len(contract.ActiveBuilds(c.Environments)) > 0
	preparing := offered != "" || c.BuildCleanup || c.BuildRAM > 0 || building
	// A lost builder can return with exactly its previous report. Its
	// availability changed even when the environment and sample did not.
	if changed || m.lost || m.setupPermits != c.SetupPermits || m.preparing != preparing || m.offered != offered || m.buildRAM != c.BuildRAM || m.rec.InteractiveReserveGB > 0 && m.supportsSharedHost != c.SupportsSharedHost ||
		roomChanged(m.sample, c.Sample, q.plan.DiskNeed[c.Machine], m.rec.Inventory.LogicalCPUs) || awaitingRAM(&m.rec, m.sample) != awaitingRAM(&m.rec, c.Sample) ||
		!slices.Equal(m.ready, c.Ready) || (c.Sample.HasVolumeLedger() || c.Sample.InputFetch != nil) && !slices.Equal(m.cached, c.Cached) ||
		m.prewarm != c.Prewarm || m.custodyIncomplete != custodyIncomplete || m.publicEnvironments != c.PublicEnvironments ||
		!sameEnvironments(m.environments, c.Environments, m.sample, c.Sample) || !maps.Equal(m.buildStaging, c.BuildStaging) ||
		(m.buildStaging == nil) != (c.BuildStaging == nil) {
		q.kickLocked()
	}
	m.custodyIncomplete, m.inFlight = custodyIncomplete, c.Incomplete
	if !m.lastSeen.IsZero() {
		m.gaps = append(m.gaps, now.Sub(m.lastSeen))
		if len(m.gaps) > gapWindow {
			m.gaps = m.gaps[1:]
		}
	}
	// A worker can drop acknowledged attempts just before the planner
	// grants their replacements. Keep the next check-in on the busy
	// cadence even when this report itself writes no custody changes.
	opened := m.sample.FreeCPUs < 1 && c.Sample.FreeCPUs >= 1
	fewerAttempts := len(c.Attempts) < m.reported
	m.noteWritten(c)
	if reading := completedRAMReading(c); reading.After(m.ramReading) {
		m.ramReading = reading
	}
	m.held = map[contract.AttemptRef]string{}
	var cleanup []contract.DiskCleanupHold
	for _, r := range c.Attempts {
		if r.DiskCleanupOnly() {
			since := r.DiskCleanupSince
			if since.After(now) {
				since = now
			}
			for _, previous := range m.diskCleanup {
				if previous.Ref == r.Ref && previous.Since.Before(since) {
					since = previous.Since
					break
				}
			}
			cleanup = append(cleanup, contract.DiskCleanupHold{Ref: r.Ref, Since: since,
				Reason: "The worker could not delete files. " + r.Held,
				Next:   "Inspect the path and its parent on the worker. Fix ownership or permissions, or detach a leftover mount, so the worker can retry."})
		}
		if r.Held != "" {
			m.held[r.Ref] = r.Held
		}
	}
	m.diskCleanup = cleanup
	m.sample, m.ready, m.cached, m.lastSeen, m.lost, m.reported = c.Sample, c.Ready, c.Cached, now, false, len(c.Attempts)
	m.setupPermits = c.SetupPermits
	m.prewarm, m.environments = c.Prewarm, c.Environments
	m.preparing, m.offered, m.buildRAM, m.supportsSharedHost = preparing, offered, c.BuildRAM, c.SupportsSharedHost
	m.buildStaging = c.BuildStaging
	m.publicEnvironments = c.PublicEnvironments
	for _, r := range c.Attempts {
		if a := q.attempts[store.AttemptID(r.Ref)]; a != nil && a.Session == c.Session && r.ApplicationProgress != nil {
			a.App = retainProgress(a.App, *r.ApplicationProgress, now)
		}
	}
	reply.Period = idlePeriod
	// The plan this report asks for comes after this reply. A machine that
	// just gained its first free core, as a new one does with its first full
	// reading, returns for its share of the waiting work.
	if changed || opened || fewerAttempts || c.Incomplete || len(reply.Directives) > 0 || len(reply.Offers) > 0 || len(reply.Stale) > 0 {
		reply.Period = busyPeriod
	}
	reply.CustodyProofs = true
	reply.Counts = q.counts(c, now)
	m.period = reply.Period
	reply.NoRetainedData = !m.rec.Inventory.RetainsData(m.rec.InteractiveReserveGB)
	reply.Off, reply.Leaving, reply.Tools = m.rec.Off, m.rec.Leaving, q.tools()
	if reply.PrepareKey != "" || building {
		reply.Period, m.period = busyPeriod, busyPeriod
	}
	scratch, waiting := q.plan.DiskNeed[c.Machine]
	for _, vol := range c.Sample.Disk {
		want, wanted := scratch, waiting
		var pending uint64
		for _, row := range vol.Writes {
			pending = contract.AddBytes(pending, row.Remaining)
		}
		volumes, production := q.plan.VolumeNeed[c.Machine], q.plan.ProductionNeed[c.Machine]
		if volumes != nil || production != nil {
			want, wanted = volumes[vol.ID]
		}
		if need, ok := production[vol.ID]; ok {
			if reply.ProductionDisk == nil {
				reply.ProductionDisk = map[string]uint64{}
			}
			reply.ProductionDisk[vol.ID] = need
		}
		if c.Machine == q.cfg.StoreHost && q.cfg.StoreVolume != nil && vol.ID == q.cfg.StoreVolume() && q.cfg.StoreDemand != nil {
			if demand := q.cfg.StoreDemand(); demand > 0 {
				want, wanted = max(want, contract.AddBytes(pending, demand)), true
			}
		}
		if wanted && vol.RoomBytes < want {
			if reply.DiskNeed == nil {
				reply.DiskNeed = map[string]uint64{}
			}
			// The worker sweep already deducts live reservations.
			want -= min(want, pending)
			reply.DiskNeed[vol.ID] = want
		}
	}
	if t, ok := q.fleet.Targets[m.rec.Inventory.Kind.OS+"/"+m.rec.Inventory.Kind.Arch]; ok {
		reply.Release = &t
	}
}

// A session can prove it already owns custody by naming one of its
// outstanding grants. Forgotten inventory can still have reservations.
func (q *Queue) missingLedger(c contract.Checkin, reports map[string]contract.AttemptReport, known bool) bool {
	for id, a := range q.attempts {
		if a.Machine != c.Machine {
			continue
		}
		known = true
		if _, present := reports[id]; present && a.Session == c.Session {
			return false
		}
	}
	return known
}

func sameEnvironments(a, b map[string]contract.EnvironmentPreparation, previous, current contract.Sample) bool {
	return maps.EqualFunc(a, b, func(x, y contract.EnvironmentPreparation) bool {
		if !reflect.DeepEqual(x.RetryRAM, y.RetryRAM) || !reflect.DeepEqual(x.RetryDisk, y.RetryDisk) {
			return false
		}
		return x.State == y.State && x.Detail == y.Detail && x.PrepareID == y.PrepareID &&
			reflect.DeepEqual(x.RetryAt, y.RetryAt) && reflect.DeepEqual(x.BuildElapsed, y.BuildElapsed) &&
			(x.RetryDisk == nil || x.RetryDisk.Waiting(previous) == x.RetryDisk.Waiting(current))
	})
}

// tools names every tool a live job needs (needs.tools), the only PATH
// facts placement reads; each worker reports which of them it has. A
// member's check-in sees only the jobs touching that machine, so the plan
// carries the fleet-wide names. The caller holds q.mu.
func (q *Queue) tools() []string {
	return slices.Compact(slices.Sorted(slices.Values(append(q.liveTools(), q.plan.Tools...))))
}

func (q *Queue) liveTools() []string {
	var out []string
	for id := range q.jobs {
		for _, v := range q.variants[id] {
			out = append(out, v.Tools...)
			out = append(out, v.ToolHints...)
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
		rec := &store.Machine{ID: c.Machine, Session: c.Session, Ledger: c.Ledger, Version: c.Version, Inventory: *c.Inventory, FirstSeen: w.now}
		w.machines[c.Machine] = rec
		return rec
	}
	rec := &m.rec
	settled := c.Session == rec.Session && c.PreviousSession == "" && len(rec.Previous) > 0
	if settled || c.Session != rec.Session || c.Ledger != rec.Ledger || c.Version != rec.Version || c.Inventory != nil && !reflect.DeepEqual(*c.Inventory, rec.Inventory) {
		rec = w.machine(c.Machine)
		switch {
		case c.Session != rec.Session:
			rec.RAMFloor = 0
			// Only a confirmed fault can carry over to a worker adopting
			// this session. Every worker starts its own sample sequence.
			rec.RAMFault.Reading = store.RAMReading{}
			if !rec.RAMFault.Confirmed || !m.succeeds(c.PreviousSession) {
				rec.RAMFault = store.RAMReadingFault{}
			}
			// A replacement worker must advertise what it can build and unpack itself.
			rec.Inventory.TargetedIsolatedStaging, rec.Inventory.UnhashedImages, rec.Inventory.SourceParts = false, false, false
			rec.Leaving, rec.Previous = false, nil
			// The installers are gone, but let a successor deliver a published marker even if its
			// first contact arrives while the cache inventory is uploading.
			for _, p := range rec.Preparations {
				if p.Fault != nil {
					continue
				}
				ended := p.End()
				if !p.Ended && p.Fingerprint != "" && m.succeeds(c.PreviousSession) {
					ended.Ended, ended.Recovering = false, true
				}
				rec.SetBuild(ended)
			}
			if m.succeeds(c.PreviousSession) {
				rec.Previous = append(slices.Clone(m.rec.Previous), m.rec.Session)
			}
		case settled:
			rec.Previous = nil
		}
		rec.Session, rec.Ledger, rec.Version = c.Session, c.Ledger, c.Version
		if c.Inventory != nil {
			rec.Inventory = *c.Inventory
			if rec.Inventory.Kind.OS != "linux" {
				rec.RAMFault = store.RAMReadingFault{}
			}
		}
	}
	return rec
}

func (w *txn) noteRAMReading(m *store.Machine, c contract.Checkin) {
	if m.Inventory.Kind.OS != "linux" || m.Off != "" || m.Leaving {
		return
	}
	fault := m.RAMFault
	reading := completedRAMReading(c)
	if !reading.After(fault.Reading) {
		return
	}
	if prev := w.q.machines[m.ID]; prev != nil && prev.rec.Session == m.Session && !reading.After(prev.ramReading) {
		return
	}
	if slices.ContainsFunc(c.Sample.Pools, func(p contract.Pool) bool { return p.Name == "ram" }) {
		if !fault.Since.IsZero() {
			w.machine(m.ID).RAMFault = store.RAMReadingFault{Reading: reading}
		}
		return
	}
	if fault.Since.IsZero() {
		fault.Since = w.now
	}
	fault.Reading = reading
	fault.Confirmed = fault.Confirmed || w.now.Sub(fault.Since) >= machineLossGrace
	w.machine(m.ID).RAMFault = fault
}

func completedRAMReading(c contract.Checkin) store.RAMReading {
	if c.Retry || c.Sample.MemoryStale {
		return store.RAMReading{}
	}
	return store.RAMReading{At: c.Sample.At, Sequence: c.Sample.Sequence}
}

// reconcile applies one reported attempt that this session holds. It
// returns the directive for it, or stale when the queue no longer owns a
// process that may still run.
func (q *Queue) reconcile(w *txn, a *store.Attempt, r contract.AttemptReport) (*contract.Directive, bool) {
	id := store.AttemptID(a.Ref)
	if r.PrivateData && (!a.PrivateData || !a.Reported || a.DeletionWaived) {
		a = w.attempt(id)
		a.PrivateData, a.Reported, a.DeletionWaived = true, true, false
	}
	alive := r.Phase != contract.PhaseExited && r.Phase != contract.PhaseReleased && r.Phase != contract.PhaseRefused
	if a.ExpiredAt != nil && a.EndedAt == nil {
		j := w.jobOr(a.Ref.Job)
		if j != nil && j.CancelledAt == nil && j.Pause == nil {
			switch r.Phase {
			case contract.PhaseRecovering:
				return nil, false // the worker cannot yet signal the tree
			case contract.PhaseRunning, contract.PhaseFrozen, contract.PhaseSaving:
				return stopDirective(a), false // still awaiting proof or a later offer
			case contract.PhaseStaging, contract.PhasePreparing:
				if a.Stop != nil {
					return stopDirective(a), false
				}
			}
		}
		a = w.attempt(id)
		q.settleExpiry(w, a)
	}
	if a.EndedAt != nil {
		// Stop waiting for executable custody once the worker proves that
		// only disk is left. Private deletion still needs its own receipt.
		if r.DiskCleanupOnly() && (a.ResultTransferred || a.Outcome != contract.OutcomeAccepted) {
			q.releaseAttempt(w, w.attempt(id), nil)
			return nil, false
		}
		switch r.Phase {
		case contract.PhaseRecovering:
			return nil, false // the worker cannot yet signal the tree
		case contract.PhaseReleased, contract.PhaseRefused:
			wa := w.attempt(id)
			q.releaseAttempt(w, wa, nil)
			if r.Phase == contract.PhaseReleased {
				return nil, false
			}
			a = refusedPrivate(wa, r)
		default:
			if alive && !r.PrivateData {
				return nil, true
			}
		}
		d := releaseDirective(a)
		return &d, false
	}
	if a.CanMove != r.CanMove || a.StaysWhy != r.StaysWhy {
		a = w.attempt(id)
		a.CanMove, a.StaysWhy = r.CanMove, r.StaysWhy
	}
	if r.StaysWhy != "" && !r.Stopping && alive && (a.Stop != nil && a.Stop.Save && !mustEnd(a.Stop.Cause) || a.Stop == nil && !a.WorkerStopAt.IsZero()) {
		a = w.attempt(id)
		w.withdrawStop(a)
	}
	localStop := r.Stopping && a.Stop == nil && a.WorkerStopAt.IsZero()
	if r.Stopping && (localStop || r.StopKind != "" && a.WorkerStop != r.StopKind || a.MemoryAtStop == nil && r.MemoryAtStop != nil) {
		wa := w.attempt(id)
		if localStop {
			wa.WorkerStopAt = w.now
			if r.Phase == contract.PhaseSaving && r.StopKind != contract.StopMemory {
				wa.WorkerStopGrace = q.window(wa.Machine)
				if wa.CanMove == contract.MoveProgram {
					wa.WorkerStopGrace += q.freezing(wa)
				} else if j := w.jobOr(a.Ref.Job); j != nil {
					if c := j.SaveFor(a.VariantKey); c != nil && c.SaveSeconds > 0 {
						wa.WorkerStopGrace += time.Duration(c.SaveSeconds * float64(time.Second))
					}
				}
			}
			wa.ReleaseBy = w.now.Add(wa.WorkerStopGrace + q.window(wa.Machine))
		}
		recordWorkerStop(wa, r.StopKind, r.MemoryAtStop)
		a = wa
	}
	if r.Phase == contract.PhaseSaving && r.Stopping && r.SaveProgress.Advanced(a.WorkerSaveProgress) {
		wa := w.attempt(id)
		wa.WorkerSaveProgress = a.WorkerSaveProgress.Merge(r.SaveProgress)
		window := q.window(a.Machine)
		if by := w.now.Add(window); by.After(wa.ReleaseBy) {
			wa.ReleaseBy = by
		}
		if until := wa.ReleaseBy.Add(window); wa.Replacement != nil && until.After(wa.Replacement.Until) {
			replacement := *wa.Replacement
			replacement.Until = until
			wa.Replacement = &replacement
		}
		a = wa
	}
	if alive && a.Class == "interactive" && a.LaunchProofSHA256 == "" && contract.ValidSHA(r.LaunchProofSHA256) {
		a = w.attempt(id)
		a.LaunchProofSHA256 = r.LaunchProofSHA256
	}
	if r.EnvironmentView != nil && (a.EnvironmentView == nil || *a.EnvironmentView != *r.EnvironmentView) {
		a = w.attempt(id)
		a.EnvironmentView = r.EnvironmentView
	}
	if !a.Reported || a.Phase != r.Phase || r.StartedAt != nil && a.StartedAt == nil {
		wa := w.attempt(id)
		if r.Phase == contract.PhaseExited && wa.Phase != r.Phase {
			wa.ExitedAt = w.now
		}
		wa.Reported, wa.Phase = true, r.Phase
		if r.StartedAt != nil {
			q.started(w, wa, *r.StartedAt, r.RunBeforeReport)
		}
		a = wa
	}
	refusal := ""
	if r.Phase == contract.PhaseRunning && r.Cause != nil && r.Cause.Code == contract.CauseCheckpointRefused {
		refusal = r.Cause.Reason
	}
	if a.CheckpointRefusal != refusal {
		a = w.attempt(id)
		a.CheckpointRefusal = refusal
		w.job(a.Ref.Job) // wake waiters on the change
	}
	// A draining resident can be replaced before Complete arrives. Fence
	// that placement after started clears the previous attempt's holds.
	if r.Stopping && r.Refused != nil && r.Cause != nil && r.Cause.Code == contract.CauseDiskHeadroom {
		if j := w.jobOr(a.Ref.Job); pipelineResident(j) && j.Refusals.Disk(a.Machine).At.Before(r.Refused.At) {
			w.waitForRoom(w.job(j.ID), a, r.Cause, r.Refused, contract.PoolPeak{})
		}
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
			case r.Cause != nil && placementState[r.Cause.Code]:
				outcome = contract.OutcomePlanned
			}
		}
		if outcome == contract.OutcomeHostFault && r.Cause.ReservationSuperseded() {
			m := w.machine(wa.Machine)
			floor := r.RefusedSequence
			if wa.PlannedOn.Session == wa.Session {
				floor = max(floor, wa.PlannedOn.Sequence)
			}
			if floor == 0 {
				q.fenceMemoryReading(w, wa.Machine, time.Time{})
			} else {
				m.RAMFloor = max(m.RAMFloor, floor)
			}
		}
		if j := w.jobOr(a.Ref.Job); j != nil && j.Spec.Logs != "none" && len(r.RefusalLog) > 0 {
			tail := r.RefusalLog[max(0, len(r.RefusalLog)-contract.PreparationLogTailLimit):]
			w.log(store.LogRow{Job: a.Ref.Job, Attempt: a.Ref.Attempt, At: w.now, Raw: tail})
		}
		q.endAttempt(w, wa, outcome, r.Cause, nil, &r)
		q.afterRelease(w, a.Ref.Job)
		d := releaseDirective(refusedPrivate(wa, r))
		return &d, false
	case contract.PhaseReleased:
		q.releaseAttempt(w, w.attempt(id), r.Cause)
		return &contract.Directive{Ref: a.Ref, Action: contract.ActRelease}, false
	case contract.PhaseExited:
		if j := w.jobOr(a.Ref.Job); j != nil && j.Attempt == a.Ref.Attempt {
			return nil, false // the result arrives through Complete
		}
		// The job ended before its attempt (a failed job still stops it):
		// Complete refuses the result, so release the attempt without it.
		wa := w.attempt(id)
		q.releaseAttempt(w, wa, nil)
		d := releaseDirective(wa)
		return &d, false
	}
	if j := w.jobOr(a.Ref.Job); a.Stop == nil && r.Priority != "" && j != nil && contract.JobTier(a.Class, r.Priority) != contract.JobTier(a.Class, j.Priority) {
		return &contract.Directive{Ref: a.Ref, Action: contract.ActRank, Priority: cmp.Or(j.Priority, "normal")}, false
	}
	return stopDirective(a), false
}

// refusedPrivate: a refused attempt carries no result, so once released
// the queue holds all it needs and the worker deletes the attempt's
// private data with a receipt.
func refusedPrivate(a *store.Attempt, r contract.AttemptReport) *store.Attempt {
	if r.PrivateData {
		a.ResultTransferred = true
	}
	return a
}

func releaseDirective(a *store.Attempt) contract.Directive {
	return contract.Directive{Ref: a.Ref, Action: contract.ActRelease, ResultAccepted: a.ResultTransferred,
		ResultAbandoned: !a.ResultTransferred && a.Outcome != contract.OutcomeAccepted}
}

func stopDirective(a *store.Attempt) *contract.Directive {
	if s := a.Stop; s != nil {
		// A saving order can carry a kill flag persisted by an older queue's
		// timer. The worker still owns that stop.
		if s.Kill && !s.Save {
			return &contract.Directive{Ref: a.Ref, Action: contract.ActKill, Cause: s.Cause}
		}
		return &contract.Directive{Ref: a.Ref, Action: contract.ActStop, Save: s.Save, Grace: s.Grace, Cause: s.Cause}
	}
	return nil
}

// mustEnd: these stops end an attempt whether or not its work can be saved.
func mustEnd(c contract.StopCause) bool {
	return c == contract.StopCancel || c == contract.StopMemory || c == contract.StopSplit
}

// withdrawStop takes back a stop that found the work can't be saved. The attempt runs on
// where it is, and its view says why it stays.
func (w *txn) withdrawStop(a *store.Attempt) {
	a.Stop, a.ReleaseBy, a.Replacement, a.MemoryAtStop = nil, time.Time{}, nil, nil
	a.WorkerStop, a.WorkerStopAt, a.WorkerStopGrace, a.WorkerSaveProgress = "", time.Time{}, 0, contract.SaveProgress{}
	if j := w.jobOr(a.Ref.Job); j != nil && j.Attempt == a.Ref.Attempt && !j.State.Terminal() {
		j = w.job(j.ID)
		if j.State == contract.StateStopping {
			j.State = contract.StateRunning
		}
		w.note(j.ID, "stays on "+a.Machine+": "+a.StaysWhy)
	}
}

// releaseAttempt records exact release before settlement so cancellation
// sees both changes in the same write.
func (q *Queue) releaseAttempt(w *txn, a *store.Attempt, cause *contract.Cause) {
	if a.Live() && a.EndedAt != nil {
		q.fenceMemoryStop(w, a, time.Time{})
	}
	a.Released = true
	q.settleExpiry(w, a)
	q.endAttempt(w, a, q.stopOutcome(a), cause, nil, nil)
	q.afterRelease(w, a.Ref.Job)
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
func (q *Queue) unreported(w *txn, a *store.Attempt, mv *contract.MachineView, c contract.Checkin) *contract.Directive {
	if a.Executable() && !a.Reported && a.Stop == nil {
		// A start reply might have been lost or crossed a re-exec. The
		// custodian's complete inventory and AttemptRef make replay safe.
		if j := w.jobOr(a.Ref.Job); j != nil && j.Attempt == a.Ref.Attempt {
			if v, ok := grantedVariant(q.variants[j.ID], a); ok {
				l := q.launch(j, a, v, mv)
				return &contract.Directive{Ref: a.Ref, Action: contract.ActStart, Launch: &l}
			}
			q.withdrawGrant(w, a, c, nil, "saved variant unavailable")
			return nil
		}
	}
	a = w.attempt(store.AttemptID(a.Ref))
	if completeLedger(c, a) {
		a.ReleaseSource = "custody_ledger"
	}
	q.releaseAttempt(w, a, &contract.Cause{Operation: "worker", Class: "dropped"})
	return nil
}

func (q *Queue) comparisonChanged(a *store.Attempt, inv contract.Inventory) bool {
	v, ok := grantedVariant(q.variants[a.Ref.Job], a)
	return !ok || a.ComparisonFingerprint != inv.ComparisonFingerprint(v)
}

// An unseen grant can only replay its saved route. If compilation no longer
// produces that variant, the queue must plan a new grant before sending it.
func grantedVariant(vs []contract.Variant, a *store.Attempt) (contract.Variant, bool) {
	if a.Variant < 0 || a.Variant >= len(vs) {
		return contract.Variant{}, false
	}
	v := vs[a.Variant]
	kind := contract.MachineKind{OS: a.Target.OS, Arch: a.Target.Arch}
	if a.VariantKey != "" && contract.VariantKeyOn(v, kind) != a.VariantKey {
		return contract.Variant{}, false
	}
	return v, true
}

// afterRelease settles a cancelled job whose last attempt just released.
func (q *Queue) afterRelease(w *txn, job string) {
	if j := w.jobOr(job); j != nil && j.CancelledAt != nil {
		q.settleCancel(w, w.job(job))
	}
}

// roomChanged reports a change in free room at the granularity jobs ask
// for: one core or one GiB.
func roomChanged(a, b contract.Sample, scratch uint64, cores int) bool {
	// The last speculative refusal changes admission. Byte progress already
	// rides the existing disk write samples.
	if (a.InputFetch == nil) != (b.InputFetch == nil) || a.InputFetch != nil && (a.InputFetch.Failed != b.InputFetch.Failed || a.InputFetch.Failure != b.InputFetch.Failure) {
		return true
	}
	aMeasured, bMeasured := a.MeasuredCPUs(cores), b.MeasuredCPUs(cores)
	if a.LauncherPending != b.LauncherPending {
		return true
	}
	if a.DiskStale != b.DiskStale || a.Relieves != b.Relieves || a.DarwinRepair != b.DarwinRepair || a.MemoryStale != b.MemoryStale || !slices.Equal(a.DarwinJobsUnavailable, b.DarwinJobsUnavailable) || a.DarwinJobsTaken != b.DarwinJobsTaken || int(a.FreeCPUs) != int(b.FreeCPUs) ||
		(aMeasured != a.FreeCPUs || bMeasured != b.FreeCPUs) && aMeasured != bMeasured || len(a.Pools) != len(b.Pools) || len(a.Attempts) != len(b.Attempts) {
		return true
	}
	for i := range a.Pools {
		x, y := a.Pools[i], b.Pools[i]
		if x.Name != y.Name || x.FreeBytes>>30 != y.FreeBytes>>30 || x.Ceiling() != y.Ceiling() || x.BlocksStart() != y.BlocksStart() || x.NoGPUServer != y.NoGPUServer || x.AtReserve() != y.AtReserve() {
			return true
		}
	}
	if len(a.Disk) != len(b.Disk) {
		return true
	}
	for i, x := range a.Disk {
		y := b.Disk[i]
		fits := func(v contract.DiskVolume) bool {
			return v.RoomBytes >= scratch
		}
		reach := func(v contract.DiskVolume, production bool) uint64 { return v.Reach(production) >> 30 }
		if !slices.Equal(x.Writes, y.Writes) || x.WritesUnpaired != y.WritesUnpaired || x.StateRoot != y.StateRoot || x.CacheRoot != y.CacheRoot || x.ID != y.ID || x.LentBytes != y.LentBytes || x.TotalBytes != y.TotalBytes || (x.RoomBytes == 0) != (y.RoomBytes == 0) ||
			x.FreeBytes>>30 != y.FreeBytes>>30 || scratch > 0 && x.FreeBytes != y.FreeBytes || fits(x) != fits(y) ||
			reach(x, true) != reach(y, true) || reach(x, false) != reach(y, false) {
			return true
		}
	}
	return false
}

// compareGrants is durable across check-in order and queue restart.
func compareGrants(a, b *store.Attempt) int {
	return cmp.Or(a.GrantedAt.Compare(b.GrantedAt), cmp.Compare(a.GrantOrder, b.GrantOrder), compare(a.Ref.Job, b.Ref.Job))
}

// deliveryRoom builds a single fresh ledger for both start and builder
// admission. Pending first offers are replayed in durable grant order.
func (q *Queue) deliveryRoom(w *txn, rec *store.Machine, c contract.Checkin, inv contract.Inventory, pending map[contract.AttemptRef]bool, heads []string) (contract.Delivery, []*store.Attempt, map[string][]*store.Attempt, *contract.MachineView) {
	sample := c.Sample
	mv := &contract.MachineView{Inventory: inv, PublicEnvironments: c.PublicEnvironments, BuildStaging: c.BuildStaging}
	mv.SetupPermits, mv.Environments, mv.Preparing = c.SetupPermits, c.Environments, rec.Receipts(c.Environments, "")
	mv.Ready, mv.Cached, mv.AwaitingRAM = c.Ready, c.Cached, awaitingRAM(rec, sample)
	mv.CustodyIncomplete = c.Ledger != "" && !c.LedgerComplete
	mv.ID, mv.Role, mv.Sample, mv.BuildRAM = rec.ID, inv.Role, sample, c.BuildRAM
	mv.LastProductionEnd = rec.LastProductionEnd
	mv.Session, mv.Version = rec.Session, rec.Version
	mv.DevicesOff, mv.Off, mv.Fresh = rec.DevicesOff, rec.Off, true
	mv.Holds = q.hostHolds[rec.ID].Active(w.now)
	for _, id := range q.plan.ProductionReservations[rec.ID] {
		if j := w.jobOr(id); j != nil && j.State == contract.StateQueued && j.CancelledAt == nil && coreReason(j) == nil {
			mv.PendingProduction = true
			break
		}
	}
	mv.Lending = !(sample.Owner.Personal || inv.Personal) || sample.Owner.LendingOn
	expired := map[string][]*store.Attempt{}
	var peers, granted []*store.Attempt
	jobs := make([]contract.JobView, 0, len(q.attempts))
	index := map[string]int{}
	peerRunning := map[string][]contract.RunningAttempt{}
	ids := slices.Sorted(maps.Keys(q.attempts))
	for _, id := range ids {
		a := w.attemptOr(id)
		if !a.Live() {
			continue
		}
		if a.ExpiredAt != nil && !a.PeerOffered {
			expired[a.Ref.Job] = append(expired[a.Ref.Job], a)
		}
		if a.Machine == rec.ID {
			granted = append(granted, a)
		}
		held := !pending[a.Ref] || !a.Unsent
		ra := q.attemptView(a)
		if a.Machine == rec.ID && !held && a.Class == "production" && !ra.Stopping && !ra.Exited {
			mv.PendingProduction = true
		}
		if a.Machine == rec.ID && held {
			mv.Running = append(mv.Running, ra)
		} else if len(heads) > 0 && a.Machine != rec.ID && !a.Unsent {
			peerRunning[a.Machine] = append(peerRunning[a.Machine], ra)
		}
		j := w.jobOr(a.Ref.Job)
		if j == nil {
			continue
		}
		i, ok := index[j.ID]
		if !ok {
			i = len(jobs)
			index[j.ID] = i
			jobs = append(jobs, q.capacityJob(j, w.jobOr(j.Parent)))
		}
		if (a.Machine == rec.ID || len(heads) > 0) && jobs[i].SetupDisk == nil {
			setDisk(&jobs[i], j)
		}
		if held && a.Executable() && j.Attempt == a.Ref.Attempt {
			if a.Unsent && a.Machine != rec.ID {
				peers = append(peers, a)
			} else {
				jobs[i].Running = &ra
			}
		}
	}
	remote := map[string]bool{}
	// Only read queued heads named by the competing grants. Committed
	// job state retires holds on cancellation, pause and confirmation.
	for _, id := range heads {
		if _, ok := index[id]; ok {
			continue
		}
		j := w.jobOr(id)
		if j == nil || j.State != contract.StateQueued || j.Opening == nil || j.CancelledAt != nil {
			continue
		}
		v := q.capacityJob(j, w.jobOr(j.Parent))
		if j.Opening.Machine != rec.ID {
			if q.machines[j.Opening.Machine] == nil {
				continue
			}
			remote[j.Opening.Machine] = true
		}
		v.Opening = j.Opening
		if j.Parent != "" && v.Group == "" {
			v.Group, v.GroupLimit = j.Parent, j.Opening.GroupLimit
		}
		setDisk(&v, j)
		v.Ephemeral = j.Spec.WorkerData == contract.WorkerDataEphemeral
		index[id] = len(jobs)
		jobs = append(jobs, v)
	}
	fed := q.forProduction()
	for i := range jobs {
		j := w.jobOr(jobs[i].ID)
		jobs[i].ProductionHelper = fed[j.ID] || fed[j.Parent]
	}
	learned(mv.Running, granted)
	room := q.rechecks(w.now, *mv, jobs)
	for id := range remote {
		room.IncludePeer(q.machineView(q.machines[id], w.now, peerRunning[id]))
	}
	return room, peers, expired, mv
}

func deliveryStart(a *store.Attempt) contract.Start {
	return contract.Start{AfterOpenings: a.AfterOpenings, BuildRoom: a.BuildRoom, Job: a.Ref.Job, Machine: a.Machine, Variant: a.Variant, Devices: a.Devices, Whole: a.Whole, Cores: a.Cores, Expected: a.Expected, MemorySources: a.MemorySources, WholePeaks: a.WholePeaks}
}

// First offers and replays need the same permission and physical devices.
// Only a first offer needs to charge capacity again.
func (q *Queue) startBlocker(j *store.Job, l *contract.Launch, m *contract.MachineView) string {
	if p := store.PieceHold(q.jobs[j.Parent]); p != nil {
		return "parent " + p.Parent + " is paused: " + p.Reason
	}
	job := q.jobView(j, nil)
	v := &l.Variant
	if why, _ := job.Never(v, m, false); why != "" {
		return why
	}
	if !m.Lending {
		return contract.ReasonOwnerBusy
	}
	if !job.QualifiedDevices(*v, m.Ready, l.Devices) {
		return contract.CauseQualificationFailed
	}
	lane, _ := m.Inventory.Lane(v.Target)
	if m.Inventory.DarwinPlainJobFailure != "" && m.NeedsDarwinJobSlot(v, lane, job.Extension) {
		return "plain macOS job storage is unsafe"
	}
	for _, id := range l.Devices {
		i := slices.IndexFunc(m.Inventory.Devices, func(d contract.Device) bool { return d.ID == id })
		if i < 0 || m.DevicesOff[id] != "" {
			return "device unavailable"
		}
		d := m.Inventory.Devices[i]
		if d.Fault != "" || !lane.DeviceFor(*v, d, "") {
			return "device unavailable"
		}
		if identity, ok := l.DeviceIdentities[id]; l.DeviceIdentities != nil && (!ok || identity != d.Identity) {
			return "device identity changed"
		}
		if q.policy.DeviceHeld(m.ID, d, &job, v) {
			return contract.ReasonExtensionDeviceHold
		}
	}
	return ""
}

// admitStarts checks grants in plan order against the check-in that would
// deliver them. Reconciliation and first offer share one custody write.
func (q *Queue) admitStarts(w *txn, rec *store.Machine, inv contract.Inventory, c contract.Checkin, builds []*contract.Build, reply *contract.CheckinReply) error {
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
	sample := c.Sample
	// An incomplete round can still provide current capacity for planning.
	// Delivery needs its own complete evidence. Keep the grant for that
	// round so republishing evidence does not withdraw and replan it.
	if c.Incomplete || sample.LauncherPending || len(starts) == 0 && len(builds) == 0 {
		return nil
	}
	var heads []string
	for _, b := range builds {
		heads = append(heads, q.builderOpenings(w, b)...)
	}
	for _, d := range starts {
		a := w.attemptOr(store.AttemptID(d.Ref))
		if a.Unsent {
			heads = append(heads, a.AfterOpenings...)
		}
	}
	delivery, peers, expired, mv := q.deliveryRoom(w, rec, c, inv, pending, heads)
	slices.SortFunc(starts, func(x, y contract.Directive) int {
		a, b := w.attemptOr(store.AttemptID(x.Ref)), w.attemptOr(store.AttemptID(y.Ref))
		return compareGrants(a, b)
	})
	slices.SortFunc(peers, compareGrants)
	// Offer builds at their original rank, using the same ledger as starts
	// on both sides of them. A failed probe leaves no reservation. Each
	// check-in begins one build, so the next is judged by a reading that
	// already shows it.
	// A planner with its own delivery checks also checks the class of a
	// build on workers without volume accounting.
	_, checksBuilds := q.cfg.Planner.(contract.Deliverer)
	offerBuilds := func(n int) {
		for _, b := range builds[:n] {
			if reply.PrepareKey != "" {
				break
			}
			if (sample.HasVolumeLedger() || checksBuilds) && (b.Stage == nil || !delivery.CanStage(*b.Stage, b.Recipe.Key)) {
				continue
			}
			disk := b.Recipe.PreparationDisk(b.Scratch, c.BuildStaging)
			if sample.HasVolumeLedger() {
				disk = b.Recipe.BuildDisk(c.BuildStaging)
			}
			if (c.ParallelBuilds || len(contract.ActiveBuilds(c.Environments)) == 0) &&
				delivery.AdmitPreparation(q.builderOpenings(w, b), b.Recipe.Key, disk, "") {
				q.offerPreparation(w, rec, c, b, reply)
			} else if q.canReplace(b, c) && delivery.AdmitPreparation(q.builderOpenings(w, b), b.Recipe.Key, disk, b.Replaces) {
				reply.PrepareKey, reply.PrepareInstead = b.Recipe.Key, b.Replaces
			}
		}
		builds = builds[n:]
	}
	for _, d := range starts {
		id := store.AttemptID(d.Ref)
		a := w.attemptOr(id)
		if !a.Executable() || !a.Live() {
			continue
		}
		lostRAMLimit := a.MemorySources["ram"] == contract.MemoryHardLimit &&
			(d.Launch.MemoryLimit != a.Expected["ram"] || !inv.EnforcesColdRAMLimit(d.Launch.Variant))
		lostRAMProbe := a.MemorySources["ram"] == contract.MemoryRAMProbe &&
			(!d.Launch.RAMProbe || d.Launch.MemoryLimit != a.Expected["ram"] || !inv.EnforcesRAMProbe(d.Launch.Variant))
		var withdrawn string
		switch {
		case lostRAMProbe:
			withdrawn = "worker can no longer enforce the trial RAM limit"
		case a.Session != c.Session:
			withdrawn = "worker session changed"
		case a.Stop != nil:
			withdrawn = "stop: " + string(a.Stop.Cause)
		case !q.hostOpen(rec, w.jobOr(a.Ref.Job).Spec, w.now):
			withdrawn = "worker off, held or leaving"
		case a.ComparisonFingerprint != "" && a.ComparisonFingerprint != inv.ComparisonFingerprint(d.Launch.Variant):
			withdrawn = "worker changed since reference placement"
		case w.jobOr(a.Ref.Job).Spec.Needs.Translate == "" && !contract.WrittenKey(a.VariantKey):
			withdrawn = "automatic GPU translation is retired"
		case len(a.RebuiltBy) > 0 && formVersion(a) != formsOf(inv):
			withdrawn = "worker's GPU translation changed since placement"
		case rec.InteractiveReserveGB > 0 && !c.SupportsSharedHost:
			withdrawn = "worker cannot enforce the interactive reserve"
		case mv.CustodyIncomplete:
			withdrawn = contract.ReasonCustodyUnconfirmed
		case lostRAMLimit:
			withdrawn = "worker cannot enforce the granted RAM limit"
		case d.Launch.StartBy != nil && w.now.After(*d.Launch.StartBy):
			withdrawn = "start deadline passed"
		default:
			withdrawn = q.startBlocker(w.jobOr(a.Ref.Job), d.Launch, mv)
		}
		if withdrawn != "" {
			q.withdrawGrant(w, a, c, nil, withdrawn)
			continue
		}
		if !allowsEnvironment(&inv, d.Launch.Variant) || a.Unsent && d.Launch.CacheOnly &&
			d.Launch.Variant.MissingBeforeGrant(d.Launch.WorkerData == contract.WorkerDataEphemeral, mv, c.Ready) != nil {
			q.withdrawGrant(w, a, c, &contract.Cause{Operation: "environment", Code: contract.CauseEnvironmentNotReady}, contract.CauseEnvironmentNotReady)
			continue
		}
		// A stale report or the initial
		// session handshake supplies no capacity verdict. Wait for the
		// next paired sample before deciding whether to withdraw.
		if sample.MemoryStale || sample.DiskStale || mv.AwaitingRAM || sample.At.IsZero() && len(sample.Pools) == 0 {
			continue
		}
		if a.Unsent {
			// Already offered work owns its slots. Merge unsent grants
			// across hosts in the same order used within this check-in.
			for len(peers) > 0 && compareGrants(peers[0], a) < 0 {
				delivery.ReservePeer(deliveryStart(peers[0]))
				peers = peers[1:]
			}
			if i := slices.IndexFunc(builds, func(b *contract.Build) bool { return b.Recipe.Key == a.AfterPrewarm }); i >= 0 {
				offerBuilds(i + 1)
			}
			deficit, diskShort := delivery.Check(deliveryStart(a))
			if deficit != "" {
				var cause *contract.Cause
				if diskShort {
					cause = &contract.Cause{Operation: "grant", Code: contract.CauseDiskHeadroom}
				}
				q.withdrawGrant(w, a, c, cause, deficit)
				continue
			}
		} else if !delivery.ResendFits(a.Expected, a.Whole, a.Devices) {
			continue
		}
		if a.Unsent {
			for _, old := range expired[a.Ref.Job] {
				if old.EndedAt == nil || old.Machine != a.Machine {
					previous := w.attempt(store.AttemptID(old.Ref))
					q.settleExpiry(w, previous)
					previous.PeerOffered = old.Machine != a.Machine
				}
			}
			offered := w.attempt(id)
			offered.Unsent, offered.Ledger = false, c.Ledger
			if offered.MemorySources["ram"] == contract.MemoryRAMProbe {
				w.job(a.Ref.Job).RAMProbeTried = true
			}
		}
		if (d.Launch.WorkerData == contract.WorkerDataEphemeral || !rec.Inventory.RetainsData(rec.InteractiveReserveGB)) &&
			!w.attemptOr(id).PrivateData {
			w.attempt(id).PrivateData = true
		}
		reply.Directives = append(reply.Directives, d)
	}
	offerBuilds(len(builds))
	return nil
}

// completeLedger reports whether c lists everything the worker holds from
// the ledger a was sent to. A worker saves a start there before its next
// check-in, so an omitted start never arrived.
func completeLedger(c contract.Checkin, a *store.Attempt) bool {
	return c.LedgerComplete && c.Ledger != "" && a.Ledger == c.Ledger
}

// withdrawGrant releases a grant c does not report, so its job is placed
// again. One already sent may be running unless c is complete.
func (q *Queue) withdrawGrant(w *txn, a *store.Attempt, c contract.Checkin, cause *contract.Cause, why string) {
	if !a.Unsent && !completeLedger(c, a) {
		return
	}
	wa := w.attempt(store.AttemptID(a.Ref))
	if !wa.Unsent {
		wa.ReleaseSource = "custody_ledger"
	}
	wa.Released = true
	q.endAttempt(w, wa, contract.OutcomePlanned, cause, nil, nil)
	// This is a queue decision, not a worker fault. A pause or cancellation
	// in between keeps its own reason.
	if j := w.jobOr(a.Ref.Job); j != nil && j.Attempt == a.Ref.Attempt && j.State == contract.StateQueued {
		w.note(j.ID, "grant withdrawn before delivery: "+why)
	}
}

func awaitingRAM(m *store.Machine, s contract.Sample) bool {
	return m.RAMFloor != 0 && s.Sequence <= m.RAMFloor ||
		!m.MemoryStopAt.IsZero() && !s.At.After(m.MemoryStopAt)
}

// current returns the live, unended current attempt a worker report names.
func (q *Queue) current(ref contract.AttemptRef, machine, session string) *store.Attempt {
	m := q.machines[machine]
	a := q.attempts[store.AttemptID(ref)]
	j := q.jobs[ref.Job]
	if m == nil || m.rec.Session != session || a == nil || j == nil || a.Machine != machine || a.Session != session || !a.Executable() || a.Unsent || j.Attempt != ref.Attempt {
		return nil
	}
	return a
}

// publicationFence distinguishes a suspended original from a settled one.
// An overdue settlement must commit before returning stale to the worker.
func (q *Queue) publicationFence(ref contract.AttemptRef, machine, session string) error {
	if q.current(ref, machine, session) != nil {
		return nil
	}
	a := q.attempts[store.AttemptID(ref)]
	if a != nil && a.Machine == machine && a.Session == session && a.ExpiredAt != nil && a.EndedAt == nil {
		if !expiryOverdue(a, q.clock.Now()) {
			return apiErr(503, contract.CodeCustodyPending, "check in to reconcile attempt custody")
		}
		if err := q.tx(func(w *txn) error {
			q.settleOverdueExpiry(w, a)
			return nil
		}); err != nil {
			return err
		}
	}
	return contract.ErrStale
}

var slowCompletions slowlog.Logger

// Complete accepts an attempt's result. Outputs are verified in the store
// outside the lock; the attempt is rechecked before the commit.
func (q *Queue) Complete(ctx context.Context, r contract.AttemptResult) error {
	received := q.clock.Now()
	q.mu.Lock()
	firstWait := q.clock.Now().Sub(received)
	err, epoch, spec := q.publicationFence(r.Ref, r.Machine, r.Session), q.beginFileCheck(), q.specOf(r.Ref.Job)
	q.mu.Unlock()
	defer q.endFileCheck(epoch)
	if err != nil {
		return err
	}
	verify := q.clock.Now()
	files := resultFiles(r)
	statErr := q.checkHeld(ctx, "outputs", spec, files)
	publish := q.clock.Now()
	var finalWait time.Duration
	defer func() {
		now := q.clock.Now()
		if elapsed := now.Sub(received); elapsed >= slowlog.Threshold {
			slowCompletions.Printf("queue: slow complete elapsed=%s turn_wait=%s verify=%s publish=%s",
				elapsed.Round(time.Millisecond), (firstWait + finalWait).Round(time.Millisecond),
				publish.Sub(verify).Round(time.Millisecond), (now.Sub(publish) - finalWait).Round(time.Millisecond))
		}
	}()
	q.mu.Lock()
	finalWait = q.clock.Now().Sub(publish)
	defer q.mu.Unlock()
	if err := q.publicationFence(r.Ref, r.Machine, r.Session); err != nil {
		return err
	}
	return q.complete(r, epoch, files, statErr, received)
}

func resultFiles(r contract.AttemptResult) contract.FileManifest {
	files := contract.FileManifest{}
	if r.Success {
		maps.Copy(files, r.Outputs)
	}
	for name, ref := range r.Kept {
		files["kept/"+name] = ref
	}
	return files
}

func (q *Queue) complete(r contract.AttemptResult, epoch uint64, files contract.FileManifest, statErr error, received time.Time) error {
	if err := q.fenced("outputs", epoch, files); err != nil {
		return err
	}
	if statErr != nil {
		return statErr
	}
	return q.tx(func(w *txn) error {
		a := w.attempt(store.AttemptID(r.Ref))
		a.Kept, a.Phase = r.Kept, contract.PhaseExited
		if r.EnvironmentView != nil {
			a.EnvironmentView = r.EnvironmentView
		}
		if r.Released {
			a.Released = true
		}
		if r.StartedAt != nil {
			q.started(w, a, *r.StartedAt, 0) // the command began and ended between two check-ins
		}
		j := w.job(r.Ref.Job)
		w.name(j.Spec, refs(r.Kept)...)
		a.ResultTransferred = true
		if !r.ExitedAt.IsZero() && r.Upload >= 0 && r.AfterExit >= r.Upload {
			a.ResultTiming = &contract.ResultTiming{
				UploadSeconds:       r.Upload.Seconds(),
				WorkerFinishSeconds: (r.AfterExit - r.Upload).Seconds(),
				QueueFinishSeconds:  max(0, w.now.Sub(received)).Seconds(),
			}
			if r.StartedAt != nil && r.Command != nil && *r.Command >= 0 {
				seconds := r.Command.Seconds()
				a.ResultTiming.CommandSeconds = &seconds
			}
		}
		outcome := r.Outcome
		if a.StartedAt == nil && j.Attempt == a.Ref.Attempt {
			outcome = sidecarOutcome(j, a, &r)
		}
		switch {
		case j.CancelledAt != nil:
			outcome = contract.OutcomeCancelled
		case r.Success && checkReference(j.Spec.Reference, &r):
			outcome = contract.OutcomeJobFault
		case r.Success && q.formWithdrawn(j, a):
			outcome = contract.OutcomePlanned // it finished before its stop arrived, so it runs again as written
			r.Success, r.Outputs = false, nil
		case r.Success:
			outcome = contract.OutcomeAccepted
		case a.Stop != nil && (outcome != contract.OutcomeJobFault || r.Cause != nil && r.Cause.Class == "command_exit"):
			// A command that ends once it was told to stop did as it was told,
			// even if a worker that started since took that for its own end.
			outcome = q.stopOutcome(a)
		case outcome == "" || outcome == contract.OutcomeAccepted:
			outcome = contract.OutcomeJobFault
		}
		q.endAttempt(w, a, outcome, r.Cause, &r, nil)
		if a.Released {
			q.afterRelease(w, j.ID)
		}
		return nil
	})
}

// Complete has verified these output identities outside the transaction.
func checkReference(want contract.FileManifest, r *contract.AttemptResult) bool {
	for name, ref := range want {
		got, exists := r.Outputs[name]
		if got.SameBytes(ref) {
			continue
		}
		reason := "result differs from the project reference, check the command, inputs and expected output"
		if !exists {
			reason = fmt.Sprintf("project reference requires a file at %q; for a folder output, declare and reference a specific file inside it", name)
		}
		r.Success, r.ExitCode = false, nil
		r.Cause = &contract.Cause{Class: "job", Operation: "outputs", Code: "reference_mismatch", Reason: reason}
		return true
	}
	return false
}

// Complete can release the attempt before its reply reaches the worker.
// Confirm that transfer from the retained record, just like private cleanup.
func retainedReport(r contract.AttemptReport) bool {
	return r.PrivateData || r.Phase == contract.PhaseExited
}

func reconcileRetained(tx *store.Tx, c contract.Checkin, r contract.AttemptReport, now time.Time, reply *contract.CheckinReply) error {
	var a store.Attempt
	ok, err := tx.Get(store.Attempts, store.AttemptID(r.Ref), &a)
	if err != nil {
		return err
	}
	if !ok && r.PrivateData {
		return reconcileExpiredDeletion(tx, c, r, now, reply)
	}
	if !ok || a.Ref != r.Ref || a.Machine != c.Machine || a.Live() || a.EndedAt == nil ||
		!r.PrivateData && (a.Session != c.Session || !a.ResultTransferred || a.Phase != contract.PhaseExited) {
		reply.Stale = append(reply.Stale, r.Ref)
		return nil
	}
	changed := r.PrivateData && !a.Unsent && (!a.PrivateData || !a.Reported || a.DeletionWaived)
	if changed {
		a.PrivateData, a.Reported, a.DeletionWaived = true, true, false
	}
	switch {
	case r.Phase != contract.PhaseReleased:
		// A refusal reply can be lost before the worker journals release.
		// A restart then reports the original staging record again.
		if r.Phase != contract.PhaseRecovering {
			reply.Directives = append(reply.Directives, releaseDirective(&a))
		}
	case !a.ResultTransferred && a.Outcome == contract.OutcomeAccepted:
		// An accepted outcome whose result never arrived is not settled.
		reply.Stale = append(reply.Stale, r.Ref)
	case verifiedDeletion(r.Deletion, c.Machine):
		if a.Deletion == nil || !a.Deletion.Verified {
			a.Deletion = r.Deletion
			changed = true
		}
		reply.DeletionAcks = append(reply.DeletionAcks, r.Ref)
	}
	if changed {
		return tx.PutAttempt(&a)
	}
	return nil
}

func reconcileExpiredDeletion(tx *store.Tx, c contract.Checkin, r contract.AttemptReport, now time.Time, reply *contract.CheckinReply) error {
	d, ok, err := tx.ExpiredDeletion(r.Ref)
	if err != nil {
		return err
	}
	if !ok || d.Machine != c.Machine {
		reply.Stale = append(reply.Stale, r.Ref)
		return nil
	}
	if r.Phase != contract.PhaseReleased {
		if r.Phase != contract.PhaseRecovering {
			reply.Directives = append(reply.Directives, contract.Directive{Ref: r.Ref, Action: contract.ActRelease,
				ResultAccepted: d.ResultAccepted, ResultAbandoned: d.ResultAbandoned})
		}
		return nil
	}
	if !verifiedDeletion(r.Deletion, c.Machine) || !d.ResultAccepted && !d.ResultAbandoned {
		return nil
	}
	if d.SettledAt == 0 {
		d.SettledAt = now.UnixNano()
		if err := tx.PutExpiredDeletion(r.Ref, d); err != nil {
			return err
		}
	}
	reply.DeletionAcks = append(reply.DeletionAcks, r.Ref)
	return nil
}

func verifiedDeletion(d *contract.DeletionReceipt, machine string) bool {
	return d != nil && d.Verified && !d.NothingHeld && d.Machine == machine && !d.At.IsZero() &&
		slices.Equal(d.Removed, []string{"attempt_tree", "custody_payload"})
}

// PublishCheckpoint accepts a generation for the current attempt only,
// above the accepted generation, after every file is safe to restore.
func (q *Queue) PublishCheckpoint(ctx context.Context, p contract.CheckpointPublication) (contract.CheckpointAck, error) {
	var epoch uint64
	check := func() (contract.CheckpointAck, bool, error) {
		if err := q.publicationFence(p.Ref, p.Machine, p.Session); err != nil {
			return contract.CheckpointAck{}, false, err
		}
		ack, ok := q.checkpointGeneration(p)
		return ack, ok, nil
	}
	q.mu.Lock()
	ack, ok, err := check()
	epoch = q.beginFileCheck()
	spec := q.specOf(p.Ref.Job)
	q.mu.Unlock()
	defer q.endFileCheck(epoch)
	if !ok {
		return ack, err
	}
	files := checkpointFiles(p)
	release, absent, statErr := q.holdLocal(ctx, spec, files)
	if release != nil {
		defer release()
	}
	if statErr == nil && len(absent) == 0 {
		statErr = q.checkHeld(ctx, "checkpoint", spec, files)
	}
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
	if len(absent) != 0 {
		// An older worker clears its holds after this reply. Its next
		// presence checks must also ask for local copies of these parts.
		if err := q.tx(func(w *txn) error {
			a := w.attempt(store.AttemptID(p.Ref))
			a.Sending = slices.Clone(a.Sending)
			for _, f := range absent {
				if !slices.Contains(a.Sending, f) {
					a.Sending = append(a.Sending, f)
				}
			}
			return nil
		}); err != nil {
			return contract.CheckpointAck{}, err
		}
		return contract.CheckpointAck{}, &contract.APIError{Status: 503, Code: contract.CodeFileStoreBusy,
			Field: "checkpoint", Message: "some checkpoint parts are not stored locally; upload them again"}
	}
	return q.acceptCheckpoint(p, files)
}

func checkpointFiles(p contract.CheckpointPublication) contract.FileManifest {
	if p.Sending != nil {
		return nil // none is here yet
	}
	files := contract.FileManifest{contract.CheckpointMarker: p.Marker}
	maps.Copy(files, p.Checkpoint.Files)
	return files
}

func (q *Queue) checkpointGeneration(p contract.CheckpointPublication) (contract.CheckpointAck, bool) {
	var accepted int64
	j, a := q.jobs[p.Ref.Job], q.attempts[store.AttemptID(p.Ref)]
	if q.formWithdrawn(j, a) {
		return contract.CheckpointAck{Generation: p.Checkpoint.Generation}, false // nothing will go on from it
	}
	if c := j.SaveFor(a.VariantKey); c != nil {
		accepted = c.Generation
	}
	if p.Checkpoint.Generation <= accepted {
		return contract.CheckpointAck{Generation: accepted}, false
	}
	return contract.CheckpointAck{}, true
}

func (q *Queue) acceptCheckpoint(p contract.CheckpointPublication, files contract.FileManifest) (contract.CheckpointAck, error) {
	s := q.jobs[p.Ref.Job].Spec
	if p.Sending != nil {
		for _, f := range p.Sending {
			if q.condemned[f.SHA256] {
				return contract.CheckpointAck{}, reupload("checkpoint", "sending", f)
			}
			if q.named != nil {
				q.named[f.SHA256] = true
			}
		}
		return contract.CheckpointAck{}, q.tx(func(w *txn) error {
			a := w.attempt(store.AttemptID(p.Ref))
			w.drop = append(w.drop, slices.DeleteFunc(slices.Clone(a.Sending), func(r contract.FileRef) bool { return slices.Contains(p.Sending, r) })...)
			a.Sending = p.Sending
			return nil
		})
	}
	// A job that keeps its own saves may call its files what it likes.
	program := !s.Resumable && contract.ProgramCheckpoint(p.Checkpoint.Generation, p.Checkpoint.Files)
	if program {
		if why := s.Stays(&contract.Launch{WorkerData: s.WorkerData}, ""); why != "" {
			return contract.CheckpointAck{}, apiErr(409, contract.CodeCheckpointPolicy, "this job may not be saved whole: "+why)
		}
	}
	err := q.tx(func(w *txn) error {
		a := w.attempt(store.AttemptID(p.Ref))
		a.LastSave, a.Sending = w.now, nil
		j := w.job(p.Ref.Job)
		j.Thrown = 0
		c := store.Checkpoint{Generation: p.Checkpoint.Generation, Files: p.Checkpoint.Files, Marker: p.Marker, Target: a.Target,
			Program: program, Needs: p.Checkpoint.Needs,
			SaveSeconds: p.SaveSeconds, Attempt: a.Ref.Attempt, Machine: a.Machine, At: w.now}
		w.save = s.Resumable
		if w.save {
			if contract.WrittenKey(a.VariantKey) {
				w.replaced = j.Checkpoint
			} else if old, ok := j.FormSaves[a.VariantKey]; ok {
				w.replaced = &old.Checkpoint
			}
		}
		if j.Checkpoint.Whole() {
			w.dropSave(j.Checkpoint, refs(files)...)
		}
		if !contract.WrittenKey(a.VariantKey) {
			s := store.FormSave{Checkpoint: c, RebuiltBy: a.RebuiltBy}
			if j.FormSaves = maps.Clone(j.FormSaves); j.FormSaves == nil {
				j.FormSaves = map[string]store.FormSave{}
			}
			j.FormSaves[a.VariantKey] = s
		} else {
			j.Checkpoint = &c
			for form, s := range j.FormSaves {
				if s.Generation <= c.Generation {
					w.dropFormSave(j, form)
				}
			}
		}
		w.name(j.Spec, refs(files)...)
		return nil
	})
	if err != nil {
		return contract.CheckpointAck{}, err
	}
	return contract.CheckpointAck{Accepted: true, Generation: p.Checkpoint.Generation}, nil
}

// AppendLogs stores log chunks of attempts this session holds. A batch
// naming anything else is refused whole. A chunk with a span continues the
// stream exactly where the stored log ends, so a retry never duplicates.
func (q *Queue) AppendLogs(ctx context.Context, b contract.LogBatch) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	var kept []contract.LogChunk
	live := make(map[contract.AttemptRef]bool)
	for _, c := range b.Chunks {
		a := q.attempts[store.AttemptID(c.Ref)]
		if a == nil || a.Machine != b.Machine || a.Session != b.Session || a.ExpiredAt != nil && a.EndedAt != nil { // another took over, and writes that again
			return contract.ErrStale
		}
		j, err := q.find(c.Ref.Job) // a final chunk can arrive after Complete
		if err != nil {
			return err
		}
		if j.Spec.Logs == "none" {
			continue // acknowledge the old worker without moving the stored cursor
		}
		if c.Span != nil && (c.Text != "" || !c.Span.Valid()) {
			return fieldErr(contract.CodeRequestInvalid, "chunks", "log span is invalid")
		}
		kept = append(kept, c)
		live[c.Ref] = a.Executable()
	}
	if len(kept) == 0 {
		return nil
	}
	return q.tx(func(w *txn) error {
		w.extra = append(w.extra, func(tx *store.Tx) error {
			for _, c := range kept {
				if err := appendLog(tx, c, w.now, live[c.Ref], contract.RunningLogBytes); err != nil {
					return err
				}
			}
			return nil
		})
		return nil
	})
}

func appendLog(tx *store.Tx, c contract.LogChunk, now time.Time, live bool, limit int64) error {
	row := store.LogRow{Job: c.Ref.Job, Attempt: c.Ref.Attempt, At: now, Text: c.Text}
	var last *store.LogRow
	if c.Span != nil || live {
		var err error
		last, err = lastLog(tx, c.Ref)
		if err != nil {
			return err
		}
	}
	if c.Span != nil {
		span := c.Span
		from := span.Offset
		var notice string
		if span.SkipFrom != nil {
			from = *span.SkipFrom
			notice = logGapNote(span.Offset - from)
		}
		// A row stored without an offset can't say where the stream stands.
		if last == nil || last.End != 0 {
			var end int64
			if last != nil {
				end = last.End
			}
			if from != end {
				return &contract.APIError{Status: 409, Code: contract.LogCursorConflict, Message: "log offset differs from the stored log", LogOffset: &end}
			}
		}
		row.End = span.Offset + span.Count
		row.Apart, row.Tail = span.Apart, span.Tail
		if utf8.Valid(span.Data) {
			row.Text = notice + string(span.Data)
		} else if notice != "" {
			row.Raw = append([]byte(notice), span.Data...)
		} else {
			row.Raw = span.Data
		}
	}
	if live && !row.Tail {
		if err := keepRunningLog(tx, &row, last, limit); err != nil {
			return err
		}
	}
	_, err := tx.Append(store.Logs, row, row.Job, now.UnixNano())
	return err
}

// Sleep treats a sleeping machine's attempts as moved now: they resume
// elsewhere from their last accepted save, with no retry charge. The machine
// takes no new work until it checks in again after waking.
func (q *Queue) Sleep(ctx context.Context, n contract.SleepNotice) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.sleep(n)
}

func (q *Queue) sleep(n contract.SleepNotice) error {
	m := q.machines[n.Machine]
	if m == nil || m.rec.Session != n.Session || n.Delivery != 0 && m.sender == n.Session && n.Delivery < m.delivery {
		return contract.ErrStale
	}
	err := q.tx(func(w *txn) error {
		w.reportFence = n.Machine
		for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
			a := q.attempts[id]
			if a.Machine == n.Machine && a.Session == n.Session && a.Executable() {
				a = w.attempt(id)
				if a.Unsent {
					a.Released = true
				}
				q.endAttempt(w, a, contract.OutcomePlanned, &contract.Cause{Operation: "machine", Class: "sleep"}, nil, nil)
			}
			if n.Gone && a.Machine == n.Machine {
				q.releaseAttempt(w, w.attempt(id), nil)
			}
		}
		return nil
	})
	if err == nil {
		m.lost = true
		if n.Delivery != 0 {
			m.sender, m.delivery = n.Session, n.Delivery // an older check-in can't wake it
		}
	}
	return err
}

// started records that the attempt's command began at the worker's stamp
// at. The queue may hear of a start late (a check-in after a restart grace,
// or only the result), so the start window is judged by when the command
// began, never by when the report arrived: a production start after its
// cutoff fails the job start_deadline_exceeded, and finish stops the
// attempt; its result is not accepted.
func (q *Queue) started(w *txn, a *store.Attempt, at time.Time, elapsed time.Duration) {
	if a.StartedAt != nil {
		return
	}
	a.StartedAt = tptr(w.now)
	a.WorkerStartedAt = tptr(at)
	// Compare durations, never absolute times from different machines.
	// A clock jump cannot establish more execution than the grant age.
	if elapsed > 0 && elapsed <= w.now.Sub(a.GrantedAt) {
		a.RunBeforeReport = elapsed
	}
	j := w.job(a.Ref.Job)
	j.CutOff = false
	if j.StartWait != nil {
		q.endStartWait(j, w.now)
	}
	late := j.Starts == 0 && j.StartBy != nil && at.After(*j.StartBy)
	if j.Attempt == a.Ref.Attempt {
		j.Opening = nil
	}
	j.Starts++
	q.launched(w, j, a)
	w.note(j.ID, "started")
	if late && j.Attempt == a.Ref.Attempt && !j.State.Terminal() && j.CancelledAt == nil {
		q.finish(w, j, contract.StateFailed, "start_deadline_exceeded", "production start deadline exceeded")
	}
}

func (q *Queue) prefetchAllowed(r contract.PrefetchRequest, host *store.Machine) bool {
	return r.Job != "" && q.plan.Prefetch[r.Machine] == r.Job && q.currentTransferPlan() &&
		r.Session != "" && host.Session == r.Session && r.Ledger != "" && host.Ledger == r.Ledger &&
		host.Off == "" && !host.Leaving && host.Inventory.RetainsData(host.InteractiveReserveGB)
}

func (q *Queue) prefetchable(j *store.Job, machine string) bool {
	return j != nil && j.State == contract.StateQueued && j.Spec.WorkerData != contract.WorkerDataEphemeral && q.policyAllows(j.Spec, machine)
}

// FetchPrefetch snapshots the selected job. Copy its manifest outside the queue lock.
func (q *Queue) FetchPrefetch(ctx context.Context, r contract.PrefetchRequest) (contract.PrefetchInputs, error) {
	q.mu.RLock()
	// An event can expose the commit before its changes are installed.
	// A reader after that event must not see the previous authorization.
	if w := q.pending; w != nil && w.baseSeq < q.eventCursor() {
		q.mu.RUnlock()
		return contract.PrefetchInputs{}, contract.ErrStale
	}
	id, standing := standbyJob(r.Job)
	m, j := q.machines[r.Machine], q.jobs[id]
	if m == nil || m.lost || q.plan.PublicModelsOnly[r.Machine] && m.sample.InputFetch == nil || !q.prefetchAllowed(r, &m.rec) ||
		standing && (j == nil || !j.Checkpoint.Whole() || j.Checkpoint != q.standbySaves[id]) ||
		!standing && !q.prefetchable(j, r.Machine) {
		q.mu.RUnlock()
		return contract.PrefetchInputs{}, contract.ErrStale
	}
	spec, dep, save := j.Spec, j.Dependency, j.Checkpoint
	publicOnly := q.plan.PublicModelsOnly[r.Machine]
	q.mu.RUnlock()
	if standing {
		return standbyInputs(spec, dep, save), nil
	}
	inputs := launchInputs(spec, dep)
	inputs.AllowGatedModels = !publicOnly
	return inputs, nil
}

func launchInputs(s contract.Spec, dep *contract.DependencyState) contract.PrefetchInputs {
	l := contract.PrefetchInputs{SharedInputs: s.SharedInputs, Models: s.ModelSnapshots}
	if len(s.Files) > 0 || dep != nil {
		l.Inputs = contract.FileManifest{}
		for k, v := range s.Files {
			if k == contract.SourceBundle {
				src := v
				l.Source = &src // unpacked into the work folder, never copied as a file
				continue
			}
			l.Inputs[k] = v
		}
		if dep != nil {
			for k, v := range dep.Files {
				l.Inputs[k] = v
			}
		}
	}
	return l
}

// launch is everything the worker needs to run one attempt.
func (q *Queue) launch(j *store.Job, a *store.Attempt, v contract.Variant, mv *contract.MachineView) contract.Launch {
	v = v.ForInventory(mv.Inventory)
	// Only activate optional tools that this grant's lane verified.
	lane, _ := mv.Inventory.Lane(a.Target)
	v.ToolHints = slices.DeleteFunc(slices.Clone(v.ToolHints), func(tool string) bool { return !slices.Contains(lane.Tools, tool) })
	s := j.Spec
	inputs := launchInputs(s, j.Dependency)
	l := contract.Launch{
		ComparisonFingerprint: a.ComparisonFingerprint,
		CacheOutputs:          a.CacheOutputs,
		PlannedOn:             a.PlannedOn,
		Ref:                   a.Ref, Project: s.Project, Class: s.Class, Priority: j.Priority, Command: s.Run.Command, Workdir: s.Run.Workdir, Env: s.Run.Env,
		Sidecars: s.Run.Sidecars, Devices: a.Devices, DeviceIdentities: a.DeviceIdentities, WholeDevices: a.Whole, Cores: a.Cores, Threads: a.Threads, Expected: a.Expected,
		Inputs: inputs.Inputs, Source: inputs.Source, SharedInputs: inputs.SharedInputs, Models: inputs.Models, Outputs: s.Outputs, KeepOnFailure: s.KeepOnFailure,
		Resumable: s.Resumable, CheckpointPolicy: s.CheckpointPolicy, Logs: s.Logs, WorkerData: s.WorkerData,
		Extension: q.extensionFor(s), Args: s.Args, Variant: v, FormVersion: formVersion(a),
		OOMScoreAdj: 1000, DiskBytes: attemptDisk(j).Writes(v),
		NoGPUServer: j.GPUServerLosses >= maxGPUServerLosses,
	}
	if j.Trial != nil {
		l.Trial = j.Trial.Kind
	}
	if pipelineResident(j) {
		l.Pipeline, l.Outputs = j.Pipeline.Launch, nil
	}
	if s.Class == "production" {
		l.OOMScoreAdj = 500
	}
	if e := s.Execution; e != nil {
		l.Command, l.Workdir, l.Env, l.Sidecars = e.Main.Command, e.Main.Workdir, e.Main.Env, e.Sidecars
	}
	// A relative window waits for a setup, whose length nobody knows yet.
	if j.StartBy != nil && j.Starts == 0 && !(a.Prepare && j.Spec.StartBy == nil) {
		l.StartBy = q.startBy(j, q.clock.Now())
	}
	if !mv.Inventory.RetainsData(0) {
		l.NoRetainedData = true
		l.KeepEnvironment = v.KeepsEnvironment(s.WorkerData == contract.WorkerDataEphemeral, mv.Inventory)
		l.Variant.MinScratch = attemptDisk(j).DiskDemand(v, mv, true)
		l.WorkerData = contract.WorkerDataEphemeral
	}
	ephemeral := l.WorkerData == contract.WorkerDataEphemeral
	l.RetainEnvironment = ephemeral && v.RetainsPublicEnvironment(mv)
	l.CacheOnly = v.PreparesBeforeGrant(ephemeral, mv)
	l.Check = a.Prepare && v.Extension != ""
	if len(s.ExtensionCheck) > 0 && v.Extension != "" {
		l.Check, l.CheckOnly = true, true // `myce extension check`: qualify, run nothing else
	}
	if a.MemorySources["ram"] == contract.MemoryRAMProbe {
		l.RAMProbe, l.MemoryLimit = true, a.Expected["ram"]
	} else if s.MemoryLimitGB != nil {
		l.MemoryLimit = uint64(*s.MemoryLimitGB * (1 << 30))
	}
	l.CheckpointGrace, _ = time.ParseDuration(s.CheckpointGrace)
	if d, err := time.ParseDuration(s.WallTime); err == nil {
		l.WallTime = d
	}
	if c := j.SaveFor(a.VariantKey); c != nil {
		l.Resume = &contract.FileCheckpoint{Generation: c.Generation, Files: c.Files}
		if c.Whole() {
			l.Resume.Shown = q.shownSince(contract.AttemptRef{Job: j.ID, Attempt: c.Attempt}, a.Ref.Attempt)
		}
		l.SaveTime = time.Duration(c.SaveSeconds * float64(time.Second))
	}
	l.StaysWhy = s.Stays(&l, j.NoGuest)
	if m := q.machines[a.Machine]; m != nil {
		l.InteractiveReserveGB = m.rec.InteractiveReserveGB
		if lane, ok := m.rec.Inventory.Lane(a.Target); ok && slices.Contains(lane.Sandbox, contract.SandboxMoves) {
			l.SavesWhole = l.StaysWhy == ""
		}
		if len(m.rec.Inventory.Lanes) != 0 && a.Target.OS != "" {
			l.Variant.Target = a.Target
		}
		l.Interruption = q.interruption(m)
	}
	return l
}

// shownSince counts the output the queue has of a job's attempts from the one
// that made its save up to before. Those after it have only shown more of
// what that save says was printed. A read that fails shows some of it twice.
func (q *Queue) shownSince(from contract.AttemptRef, before int) (n int64) {
	if q.db == nil {
		return 0
	}
	err := q.db.Read(func(tx *store.Tx) error {
		for at := from; at.Attempt < before; at.Attempt++ {
			last, err := lastShown(tx, at)
			if err != nil {
				return err
			}
			if last != nil {
				n += last.End
				if at != from {
					n -= last.Apart
				}
			}
		}
		return nil
	})
	if err != nil {
		log.Printf("queue: %v: how much of its output is shown: %v", from, err)
		return 0
	}
	return n
}

// interruption estimates the running time of one attempt between unexpected
// host failures. Concurrent attempts each contribute their own run time.
func (q *Queue) interruption(m *machine) time.Duration {
	// Start with the checkpoint helper's two-hour default as one observation.
	const prior = 2 * time.Hour
	run, losses := prior, 1
	cutoff := q.clock.Now().Add(-RecordRetention)
	for _, o := range q.obs {
		if o.Machine != m.rec.ID || o.Form != nil || o.Run <= 0 || o.At.Before(cutoff) {
			continue
		}
		run += o.Run
		if o.Outcome == contract.OutcomeHostFault {
			losses++
		}
	}
	return run / time.Duration(losses)
}

// Placement can use a host sample that has already changed when a grant
// arrives. These refusals do not charge the job or the route for that race.
var placementState = map[string]bool{
	"device_busy": true, "device_unavailable": true, contract.CauseDarwinJobAccountUnavailable: true,
	contract.CauseEnvironmentNotReady: true, contract.CauseSetupBusy: true, contract.CauseImplementationChanged: true,
	contract.CauseContactLost: true,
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
