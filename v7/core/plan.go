package core

import (
	"cmp"
	"fmt"
	"log"
	"maps"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/pour"
	"mycelium/v7/room"
	"mycelium/v7/store"
)

// Worker transfers use the policy that selected their plan.
func (q *Queue) currentTransferPlan() bool {
	return q.plan.Failed == nil && !q.holdsChanged && q.planPolicyRevision == q.policy.Revision
}

// kickLocked asks for a plan pass. Passes are coalesced: at most one runs
// and one is pending. The caller holds q.mu.
func (q *Queue) kickLocked() {
	// A changed placement input invalidates empty-device advice until the
	// next plan commits. Counts come directly from the read's custody.
	q.plan.ReplicaReasons = nil
	q.dirty = true
	if q.db == nil || q.planning || q.closed {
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
			if err := q.planPass(); err != nil {
				log.Printf("queue: background planning failed: %v", err)
			}
		}
	}()
}

// planPass learns outside the lock, then snapshots, plans and applies in
// one hold of q.mu. The plan reads exactly the state its grants and stops
// commit on, so no input it ranks, admits or routes by (a submit, a tool, a
// limit, the policy, a device, a cancel) can change between its decision and
// its commit. The pass is CPU only: about 4 ms over 500
// queued jobs on 12 machines.
func (q *Queue) planPass() error {
	q.planMu.Lock()
	defer q.planMu.Unlock()
	q.lockForPlan()
	var writeWaits func()
	defer func() {
		q.mu.Unlock()
		if writeWaits != nil {
			writeWaits()
		}
	}()
	if err := q.syncPipelineResidents(); err != nil {
		return err
	}
	publish, hints, logWaits, err := q.stagePlan()
	if err == nil {
		publish()
		writeWaits = logWaits
		q.wake(hints)
	}
	return err
}

// decide asks the planner in charge. One that crashes costs this pass and
// raises an alert: the last plan stands, with nothing in it left to do.
func (q *Queue) decide(s contract.Snapshot) (p contract.Plan) {
	defer func() {
		if r := recover(); r != nil {
			since := s.Now
			if f := q.plan.Failed; f != nil {
				since = f.Since
			}
			log.Printf("queue: ALERT: the planner crashed: %v\n%s", r, debug.Stack())
			p = q.plan
			p.At, p.Starts, p.Stops, p.Fences = s.Now, nil, nil, nil
			p.Failed = &contract.PlanFailure{Since: since, Text: fmt.Sprint(r)}
		}
	}()
	return q.cfg.Planner.Plan(s)
}

// rechecks is the planner's own check of its grants at delivery. If that
// crashes, the grants left are withdrawn, and their jobs planned again.
type rechecks struct{ contract.Delivery }

func (q *Queue) rechecks(now time.Time, m contract.MachineView, jobs []contract.JobView) *rechecks {
	d := &rechecks{}
	d.guard(func() {
		if own, ok := q.cfg.Planner.(contract.Deliverer); ok {
			d.Delivery = own.Delivery(now, q.policy, m, jobs)
		} else {
			d.Delivery = pour.New().(contract.Deliverer).Delivery(now, q.policy, m, jobs)
		}
	})
	return d
}

func (d *rechecks) guard(f func()) {
	defer func() {
		if r := recover(); r != nil {
			log.Printf("queue: ALERT: the planner crashed checking a grant: %v\n%s", r, debug.Stack())
			d.Delivery = nil
		}
	}()
	f()
}

func (d *rechecks) ask(f func(contract.Delivery)) {
	if d.Delivery != nil {
		d.guard(func() { f(d.Delivery) })
	}
}

func (d *rechecks) IncludePeer(m contract.MachineView) {
	d.ask(func(to contract.Delivery) { to.IncludePeer(m) })
}

func (d *rechecks) ReservePeer(s contract.Start) {
	d.ask(func(to contract.Delivery) { to.ReservePeer(s) })
}

func (d *rechecks) Check(s contract.Start) (lacks string, disk bool) {
	lacks = "the planner crashed checking it"
	d.ask(func(to contract.Delivery) { lacks, disk = to.Check(s) })
	return lacks, disk
}

func (d *rechecks) ResendFits(expected map[string]uint64, whole bool, devices []string) (ok bool) {
	d.ask(func(to contract.Delivery) { ok = to.ResendFits(expected, whole, devices) })
	return ok
}

func (d *rechecks) CanStage(j contract.JobView, recipe string) (ok bool) {
	d.ask(func(to contract.Delivery) { ok = to.CanStage(j, recipe) })
	return ok
}

func (d *rechecks) AdmitPreparation(openings []string, recipe string, disk uint64, replaces string) (ok bool) {
	d.ask(func(to contract.Delivery) { ok = to.AdmitPreparation(openings, recipe, disk, replaces) })
	return ok
}

func (q *Queue) stagePlan() (func(), []contract.WorkerSession, func(), error) {
	snap := q.snapshot()
	macTools := fillEstimates(&snap, q.estimator)
	p := q.decide(snap)
	if p.Failed == nil {
		for id, tools := range macTools {
			r := p.Reasons[id]
			switch r.Code {
			case "", contract.ReasonStarting, contract.ReasonUpstream, contract.ReasonPaused, contract.ReasonNeedsYou:
				continue
			}
			r.Detail = "This command calls " + strings.Join(tools, ", ") + " and needs a Mac that has it. " + cmp.Or(r.Detail, r.Clears)
			override := "To bypass tool detection, cancel this job and rerun with --no-tool-hints and a new --key."
			if r.Next != "" {
				r.Next = strings.TrimRight(r.Next, ".") + ". "
			}
			r.Next += override
			p.Reasons[id] = r
		}
	}
	if id := p.ColdJob; id != "" && p.Failed == nil {
		r := p.Reasons[id]
		if store, ok := q.cfg.Blobs.(interface{ ColdWait() string }); ok && r.Machine == snap.StoreHost && r.Code == contract.ReasonDiskHeadroom {
			if why := store.ColdWait(); why != "" {
				r.Detail += "; cold storage: " + why
				p.Reasons[id] = r
			}
		}
	}
	at := q.standby(snap, &p)
	saves := q.standbySaves
	if p.Failed == nil {
		saves = nil
		if len(p.Standby) > 0 {
			saves = make(map[string]*store.Checkpoint, len(p.Standby))
			for id := range p.Standby {
				if j := q.jobs[id]; j != nil {
					saves[id] = j.Checkpoint
				}
			}
		}
	}

	publish, err := q.apply(p)
	if err != nil {
		return nil, nil, nil, err
	}
	// A grant can depend on finishing a build first. Wake only for a new
	// selection, never for a repeated plan while the worker is preparing.
	var hints []contract.WorkerSession
	for _, m := range snap.Machines {
		if slices.ContainsFunc(p.Builds[m.ID], func(b *contract.Build) bool { return q.plan.Build(m.ID, b.Recipe.Key) == nil }) ||
			p.Prefetch[m.ID] != "" && p.Prefetch[m.ID] != q.plan.Prefetch[m.ID] {
			hints = append(hints, contract.WorkerSession{Machine: m.ID, Session: m.Session})
		}
	}
	before := q.plan.Reasons
	return func() {
		publish()
		q.standbySaves = saves
		if b, ok := q.cfg.Blobs.(interface{ StandBy(map[string]string) }); ok {
			b.StandBy(at)
		}
		q.portAdvice = pour.ComparePorts(snap, p)

		if q.cfg.Show != nil {
			q.cfg.Show(snap, p, q.obs)
		}
	}, hints, func() { logWaitChanges(snap, before, p.Reasons, log.Print) }, nil
}

// logWaitChanges uses only the committed plan and its snapshot. The plan
// mutex keeps passes in order while journal writes run outside the queue lock.
func logWaitChanges(snap contract.Snapshot, before, after map[string]contract.Reason, write func(...any)) {
	var at string
	var machines map[string]*contract.MachineView
	cpu, ram := map[string]string{}, map[string]string{}
	for id, r := range after {
		old := before[id]
		w, previous := r.Wait, old.Wait
		if r.Code == "" || old.Code == r.Code && old.Machine == r.Machine && previous.Kind == w.Kind &&
			previous.DeferredMachine == w.DeferredMachine && previous.DeferredVariant == w.DeferredVariant {
			continue
		}
		if at == "" {
			at = snap.Now.Format(time.RFC3339Nano)
		}
		var line strings.Builder
		fmt.Fprintf(&line, "queue: wait job=%s at=%s code=%s", id, at, r.Code)
		if r.Machine != "" {
			fmt.Fprintf(&line, " machine=%q", r.Machine)
		}
		if w.Kind != "" {
			fmt.Fprintf(&line, " kind=%s", w.Kind)
		}
		if w.DeferredMachine != "" {
			fmt.Fprintf(&line, " route=forecast_deferred deferred_machine=%q deferred_variant=%d", w.DeferredMachine, w.DeferredVariant)
		}
		memory := waitHasRAMEvidence(r)
		if w.CPU != nil || memory {
			if machines == nil {
				machines = make(map[string]*contract.MachineView, len(snap.Machines))
				for i := range snap.Machines {
					machines[snap.Machines[i].ID] = &snap.Machines[i]
				}
			}
			mv := machines[r.Machine]
			if w.CPU != nil {
				fmt.Fprintf(&line, " want_cores=%.2f spare_cores=%.2f planned_cores=%.2f", w.CPU.Want, w.CPU.Spare, w.CPU.Planned)
				if mv != nil {
					if _, ok := cpu[r.Machine]; !ok {
						cpu[r.Machine] = waitCPUEvidence(mv)
					}
					line.WriteString(cpu[r.Machine])
				}
			} else if mv != nil {
				if _, ok := ram[r.Machine]; !ok {
					ram[r.Machine] = mv.Sample.RAMEvidence(room.RAM(mv, snap.Now), len(mv.Running))
				}
				line.WriteByte(' ')
				line.WriteString(ram[r.Machine])
			}
		}
		if g := w.Growth; g != nil {
			fmt.Fprintf(&line, " want_bytes=%d spare_bytes=%d incoming_growth_bytes=%d running_growth_bytes=%d shared_growth_bytes=%d",
				g.Want, g.Spare, g.Incoming, g.Running, g.Shared)
		}
		write(line.String())
	}
	for id, r := range before {
		if r.Code == "" || after[id].Code != "" {
			continue
		}
		if at == "" {
			at = snap.Now.Format(time.RFC3339Nano)
		}
		write(fmt.Sprintf("queue: wait job=%s at=%s end=true", id, at))
	}
}

func waitHasRAMEvidence(r contract.Reason) bool {
	if r.Code == contract.ReasonMemoryReading || r.Code == contract.ReasonMemoryHeadroom {
		return true
	}
	switch r.Wait.Kind {
	case "ram", "ram_reading", "ram_pressure", "prior_ram_refusal", "guest_ram", "cuda_launch_ram",
		"unknown_size_growth", "unknown_size_readings", "ram_beside_service":
		return true
	default:
		return false
	}
}

func waitCPUEvidence(mv *contract.MachineView) string {
	var booked, launching float64
	for _, a := range mv.Running {
		booked += a.Cores
		if a.Launching && !a.Exited {
			launching += a.Cores
		}
	}
	var line strings.Builder
	fmt.Fprintf(&line, " worker_idle_cores=%.2f worker_free_cores=%.2f booked_cores=%.2f launching_cores=%.2f",
		mv.Sample.MeasuredCPUs(mv.Inventory.LogicalCPUs), mv.Sample.FreeCPUs, booked, launching)
	if reading := mv.Sample.CPU; reading != nil {
		fmt.Fprintf(&line, " worker_read_idle_cores=%.2f", reading.Idle)
	}
	return line.String()
}

// Views can see a completed trial before the next planning pass. Share
// one build for that committed prefix, evaluated outside the queue lock.
type pendingEstimator struct {
	build func() contract.Estimator
}

func (p *pendingEstimator) Estimate(input contract.EstimateInput, variant contract.Variant, machine contract.MachineView) contract.Estimate {
	return p.build().Estimate(input, variant, machine)
}

func (p *pendingEstimator) Refused(r contract.RebuiltBy) string { return p.build().Refused(r) }

func (p *pendingEstimator) Unsuited(program contract.WorkKey) string {
	return p.build().Unsuited(program)
}

// The caller holds q.mu. Retention replaces both the prefix and its slice.
func (q *Queue) estimatesAt(now time.Time) contract.Estimator {
	if q.db != nil && q.cfg.Learn != nil && (q.estimator == nil || q.estAt != len(q.obs)) {
		build, prior, obs := q.cfg.Learn, q.learned, slices.Clip(q.obs)
		q.estimator = &pendingEstimator{sync.OnceValue(func() contract.Estimator { return build(prior, obs, now) })}
		q.estAt = len(obs)
	}
	return q.estimator
}

// Return holding q.mu with current evidence. A later comparison can
// revoke an earlier match while we learn, even during immediate admission.
func (q *Queue) lockForPlan() {
	q.mu.Lock()
	for {
		pending, ok := q.estimatesAt(q.clock.Now()).(*pendingEstimator)
		if !ok {
			return
		}
		q.mu.Unlock()
		est := pending.build()
		q.mu.Lock()
		if q.estimator == pending && q.estAt == len(q.obs) {
			q.estimator = est
			return
		}
	}
}

type outputSource struct {
	job, piece string
}

func gatheredOutput(parent, output string) outputSource {
	piece, _, _ := strings.Cut(output, "/")
	return outputSource{parent, piece}
}

// ColdTarget follows the current plan, including withdrawals during a long copy.
func (q *Queue) ColdTarget() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	j := q.jobs[q.plan.ColdJob]
	if j == nil || j.State != contract.StateQueued || q.plan.Failed != nil || q.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})] != nil {
		return 0
	}
	return q.plan.ColdFree
}

// StoreProductionActive reports whether an offered production attempt may
// still be preparing or running on the worker that shares the queue disk.
func (q *Queue) StoreProductionActive() bool {
	q.mu.RLock()
	defer q.mu.RUnlock()
	for _, a := range q.attempts {
		if q.cfg.StoreHost != "" && a.Machine == q.cfg.StoreHost && a.Class == "production" &&
			!a.Unsent && a.Live() && a.EndedAt == nil && a.Phase != contract.PhaseExited {
			return true
		}
	}
	return false
}

// snapshot builds the planner's input from memory. The caller holds q.mu.
func (q *Queue) snapshot() contract.Snapshot {
	now := q.clock.Now()
	s := contract.Snapshot{Now: now, Policy: q.policy, Usage: map[string]float64{}, BuildTiers: q.recipeTiers()}
	if q.cfg.StoreVolume != nil {
		s.StoreHost, s.StoreVolume = q.cfg.StoreHost, q.cfg.StoreVolume()
	}
	for p, u := range q.usage {
		s.Usage[p] = decay(u, now).Seconds
	}
	fed := q.forProduction()
	running := map[string][]contract.RunningAttempt{}
	current := map[string]*contract.RunningAttempt{}
	replacementUntil := map[string]time.Time{}
	residentRecovering := map[string]bool{}
	for _, j := range q.jobs {
		if activePipelineItem(j) {
			ref := j.Pipeline.Attempts[j.Attempt-1].Replica
			if pipelineRecoveryPending(q.attempts[store.AttemptID(ref)]) {
				residentRecovering[ref.Job] = true
			}
		}
	}
	for _, id := range slices.Sorted(maps.Keys(q.attempts)) {
		a := q.attempts[id]
		j := q.jobs[a.Ref.Job]
		ra := q.attemptView(a)
		if a.StartedAt != nil {
			if j != nil && a.EndedAt == nil {
				through := now
				if a.ExpiredAt != nil {
					through = *a.ExpiredAt
				}
				s.Usage[j.Spec.Project] += through.Sub(*a.StartedAt).Seconds() * float64(max(1, len(a.Devices)))
			}
		}
		running[a.Machine] = append(running[a.Machine], ra)
		if r := a.Replacement; r != nil && r.Until.After(replacementUntil[r.For]) {
			replacementUntil[r.For] = r.Until
		}
		if j != nil && a.Executable() && j.Attempt == a.Ref.Attempt {
			c := ra
			current[j.ID] = &c
		}
	}
	for _, m := range q.machines {
		s.Machines = append(s.Machines, q.machineView(m, now, running[m.rec.ID]))
	}
	slices.SortFunc(s.Machines, func(a, b contract.MachineView) int { return compare(a.ID, b.ID) })
	// Results can arrive before the next full inventory. Only price the
	// bound files of an accepted attempt. Disk admission still uses Cached.
	producers := map[contract.AttemptRef]*contract.MachineView{}
	pieces := map[outputSource]*contract.MachineView{}
	for i := range s.Machines {
		m := &s.Machines[i]
		if m.Inventory.RetainsData(0) {
			for _, ref := range q.machines[m.ID].rec.CachedResults {
				producers[ref.AttemptRef] = m
				if ref.Parent != "" {
					pieces[outputSource{ref.Parent, ref.Piece}] = m
				}
			}
		}
	}
	for _, j := range q.jobs {
		if len(j.Children) > 0 || pipelineTask(j) || residentRecovering[j.ID] {
			continue // logical work runs only through physical jobs
		}
		v := q.jobView(j, current[j.ID])
		v.ProductionHelper = fed[j.ID] || fed[j.Parent]
		if dep := j.Dependency; dep != nil && !v.Ephemeral && (producers[dep.Execution] != nil || len(pieces) > 0) {
			for name, ref := range dep.Files {
				m := producers[dep.Execution]
				if m == nil && j.Spec.After != nil && j.Spec.After.Piece == "" {
					m = pieces[gatheredOutput(dep.Execution.Job, j.Spec.After.Outputs[name])]
				}
				if m == nil {
					continue
				}
				if m.RecentInputs == nil {
					m.RecentInputs = map[string]bool{}
				}
				m.RecentInputs[contract.FileKey(ref)] = true
			}
		}
		v.ReplacementUntil = replacementUntil[j.ID]
		if r := j.ReplacementRelease; r != nil && q.awaitingReplacementSample(r, now) && r.Until.After(v.ReplacementUntil) {
			v.ReplacementUntil = r.Until
		}
		s.Jobs = append(s.Jobs, v)
	}
	slices.SortFunc(s.Jobs, func(a, b contract.JobView) int { return compare(a.ID, b.ID) })
	q.viewCopies(&s)
	return s
}

// attemptView describes both current executions and reservations with no
// execution authority. A check-in can infer release only for related custody.
func (q *Queue) attemptView(a *store.Attempt) contract.RunningAttempt {
	inactive := !a.Executable()
	v := contract.RunningAttempt{
		LaunchProofSHA256: a.LaunchProofSHA256,
		Ref:               a.Ref, Variant: a.Variant, Machine: a.Machine, Devices: a.Devices, Whole: a.Whole, Cores: a.Cores, Threads: a.Threads, Expected: a.Expected,
		StartedAt: a.GrantedAt, Launching: a.StartedAt == nil, Prepare: a.Prepare, Exited: a.Phase == contract.PhaseExited, ExitedAt: a.ExitedAt,
		Stopping: a.Stop != nil || inactive || !a.WorkerStopAt.IsZero(), Inactive: inactive,
		UnconfirmedCustody: inactive && !q.machines[a.Machine].succeeds(a.Session),
		Resumable:          a.Resumable && a.StaysWhy == "", Backfill: a.Backfill, LetInBy: a.LetInBy, LastSave: a.LastSave, Class: a.Class, ReleaseBy: a.ReleaseBy, CutOff: a.CutOff,
	}
	if v.UnconfirmedCustody {
		if a.EndedAt != nil {
			v.CustodyInactiveAt = *a.EndedAt
		}
		if a.ExpiredAt != nil && a.ExpiredAt.After(v.CustodyInactiveAt) {
			v.CustodyInactiveAt = *a.ExpiredAt
		}
	}
	if j := q.jobs[a.Ref.Job]; j != nil {
		v.Trial = j.Trial != nil
	}
	if a.StartedAt != nil {
		v.StartedAt = *a.StartedAt
		v.RunBeforeReport = a.RunBeforeReport
	} else {
		v.ForecastStart = a.ForecastStart
	}
	if v.CanMove, v.StaysWhy = a.CanMove, a.StaysWhy; v.CanMove == contract.MoveProgram {
		v.Resumable, v.LastSave = true, q.clock.Now() // stopping it loses nothing
	}
	v.SizedFrom(a.MemorySources)
	if a.Stop != nil {
		v.StopTo = a.Stop.To
		v.StopAt = a.Stop.At
		v.StopFor = a.Stop.For
	} else {
		v.StopAt = a.WorkerStopAt
	}
	return v
}

// holdReplacementRelease transfers the guard in the same transaction that
// drops physical custody. A check-in sample can predate release in that check-in.
func (w *txn) holdReplacementRelease(a *store.Attempt) {
	r := a.Replacement
	j := w.jobOr(r.For)
	if j == nil || j.State != contract.StateQueued || j.ReplacementRelease != nil && !r.Until.After(j.ReplacementRelease.Until) {
		return
	}
	floor := w.checkinEvidence.At
	if m := w.q.machines[a.Machine]; m != nil && m.sample.At.After(floor) {
		floor = m.sample.At
	}
	w.job(j.ID).ReplacementRelease = &store.ReplacementRelease{Ref: a.Ref, Machine: a.Machine, SampleAfter: floor, Until: r.Until}
}

func (q *Queue) awaitingReplacementSample(r *store.ReplacementRelease, now time.Time) bool {
	if !now.Before(r.Until) {
		return false
	}
	m := q.machines[r.Machine]
	if m == nil || m.sample.MemoryStale || !m.sample.At.After(r.SampleAfter) {
		return true
	}
	return !slices.ContainsFunc(m.sample.Pools, func(p contract.Pool) bool { return p.Name == "ram" }) ||
		slices.ContainsFunc(m.sample.Attempts, func(a contract.AttemptReading) bool { return a.Ref == r.Ref })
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

func admissionInventory(rec *store.Machine) contract.Inventory {
	inv := rec.Inventory
	if rec.InteractiveReserveGB > 0 {
		inv.Role = "interactive"
	}
	return inv
}

// AlertMachines avoids loading jobs and retained results on every alert tick.
func (q *Queue) AlertMachines() contract.View {
	q.mu.Lock()
	defer q.mu.Unlock()
	v := contract.View{At: q.clock.Now(), OpenedAt: q.openedAt}
	for _, m := range q.machines {
		v.Machines = append(v.Machines, q.machineView(m, v.At, nil))
	}
	return v
}

func (q *Queue) machineView(m *machine, now time.Time, running []contract.RunningAttempt) contract.MachineView {
	allowance := m.allowance()
	// Silence uses the measured allowance that admission and host state
	// use: a busy period plus the round trip and decision is not a miss.
	elapsed, silentAfter := now.Sub(m.lastSeen), m.allowance()
	if m.lastSeen.IsZero() {
		elapsed, silentAfter = now.Sub(q.openedAt), machineLossGrace
	}
	silent := m.lost || m.away || elapsed > silentAfter
	inv := admissionInventory(&m.rec)
	v := contract.MachineView{
		AgentHost: m.rec.AgentHost,
		Holds:     q.hostHolds[m.rec.ID].Active(now),
		LastSeen:  m.lastSeen,
		ID:        m.rec.ID, Session: m.rec.Session, Version: m.rec.Version, Refusals: m.rec.Refusals, Inventory: inv, Sample: m.sample.WithInteractiveReserve(m.rec.InteractiveReserveGB), Role: inv.Role,
		Fresh: !silent && !m.lastSeen.IsZero(), Silent: silent, Lost: m.lost, Allowance: allowance,
		Off: m.rec.Off, DevicesOff: m.rec.DevicesOff, Ready: m.ready, Cached: m.cached, Running: running, AwaitingRAM: awaitingRAM(&m.rec, m.sample),
		LastProductionEnd: m.rec.LastProductionEnd,
		Unsized:           m.unsized,
		SetUp:             m.setUp,
		CustodyIncomplete: m.custodyIncomplete,
		SetupPermits:      m.setupPermits,
		Preparing:         m.rec.Receipts(m.environments, m.offered),
		Prewarm:           m.prewarm,
		BuildCleanup:      m.buildCleanupHold(),
		BuildRAM:          m.buildRAM, PublicEnvironments: m.publicEnvironments, Environments: m.environments, BuildStaging: m.buildStaging,
	}
	v.DiskLeaving, v.FilesStay = q.diskLeaving(m)
	if !inv.RetainsData(0) {
		v.Prewarm, v.PublicEnvironments = false, false
		v.Ready, v.Cached = nil, nil
		// Negative check evidence excludes a route and grants no cache credit.
		for _, key := range m.ready {
			if strings.HasPrefix(key, "check_failed:") || inv.KeepsEnvironments() && !strings.HasPrefix(key, "qualified:") {
				v.Ready = append(v.Ready, key)
			}
		}
	}
	if v.Off == "" && m.rec.InteractiveReserveGB > 0 && !m.supportsSharedHost {
		v.Off = "worker upgrade required for shared host profile"
	}
	if v.Off == "" && m.rec.Leaving {
		v.Off = "leaving"
	}
	o := m.sample.Owner
	v.Lending = !(o.Personal || v.Inventory.Personal) || (v.Off == "" && o.LendingOn)
	return v
}

func productionKinds(rows []contract.ParityApproval, project, class string, x *contract.Extension) []string {
	if !x.NeedsProductionParity(class) {
		return nil
	}
	return contract.ApprovedKinds(rows, project, "extension:"+x.Name)
}

// capacityJob projects only the fields needed to account for an attempt.
func (q *Queue) capacityJob(j, parent *store.Job) contract.JobView {
	_, inParts := j.Spec.Files[contract.FirstSourcePart]
	v := contract.JobView{ID: j.ID, Project: j.Spec.Project, Class: j.Spec.Class, Priority: j.Priority, State: j.State,
		Queued: j.Queued, WaitingSince: j.WaitingSince, Deadline: j.Spec.Deadline, GiveUpAt: j.Spec.GiveUpAt,
		Extension: j.Spec.Extension, Variants: q.variants[j.ID], Refusals: j.Refusals,
		NoGPUServer: j.GPUServerLosses >= maxGPUServerLosses, SourceInParts: inParts}
	s := j.Spec
	v.LostOverRAM, v.ResidentStage, v.NeedsNAS = j.LostOverRAM, pipelineResident(j), s.NeedsNAS()
	if s.WallTime != "" {
		if d, err := time.ParseDuration(s.WallTime); err == nil && d > 0 {
			v.WallTime = d
		}
	}
	v.Allowed, v.Excluded, v.Closed = q.policy.AllowedMachines(s), s.ExcludedMachines, q.policy.Closed(s.EffectiveClass())
	v.PinHost, v.PinDevice = pinsOf(s)
	v.PlacementCost = s.PlacementCost
	v.Recheck = len(s.ExtensionCheck) > 0
	v.VerifiedOnly = s.VerifiedOnly
	v.CheckIdentity = s.CheckIdentity()
	if !v.Recheck {
		v.ParityKinds = productionKinds(q.approvals, s.Project, s.EffectiveClass(), q.extensionFor(s))
	}
	v.ResumeTargets = q.resumeTargets(j, j.Checkpoint, v.Variants)
	for form, s := range j.FormSaves {
		if v.FormSaves == nil {
			v.FormSaves = map[string][]contract.ExecutionTarget{}
		}
		v.FormSaves[form] = q.resumeTargets(j, &s.Checkpoint, v.Variants)
	}
	if v.Frozen, v.NoGuest = j.Checkpoint.Whole(), j.NoGuest; v.Frozen {
		v.Needs = j.Checkpoint.Needs
	}
	if parent != nil && parent.Spec.FanOut != nil {
		v.Group, v.GroupLimit = parent.ID, parent.Spec.FanOut.MaxConcurrency
		v.Replica = replicaSet(parent)
		v.ReplicaDrain = time.Duration(j.Spec.ReplicaDrainSeconds) * time.Second
	}
	v.Spare = j.Spec.ReplicaSpare && (v.Replica || j.Priority == "low")
	return v
}

// Older submissions can predate restore validation. A nonportable save
// stays on its writer unless both ends were tested with the frozen recipe.
func (q *Queue) resumeTargets(j *store.Job, c *store.Checkpoint, variants []contract.Variant) []contract.ExecutionTarget {
	if c == nil || contract.PortableCheckpoint(c.Generation, c.Files) {
		return nil
	}
	writer := c.Target
	if writer.OS == "" || writer.Arch == "" || writer.Platform == "" {
		return []contract.ExecutionTarget{} // never fill an unknown writer from the destination
	}
	targets := []contract.ExecutionTarget{writer}
	rc := j.Spec.ResumeCompatibility
	if rc == nil || j.Spec.ValidateResumeCompatibility(variants) != nil {
		return targets
	}
	tested := false
	for _, proof := range rc.Targets {
		if proof.Target == writer {
			tested = true
		} else {
			targets = append(targets, proof.Target)
		}
	}
	if !tested {
		return targets[:1]
	}
	return targets
}

// jobView is one job as the planner sees it.
func (q *Queue) jobView(j *store.Job, running *contract.RunningAttempt) contract.JobView {
	s := j.Spec
	v := q.capacityJob(j, q.jobs[j.Parent])
	if err := q.policy.ValidateTranslation(s); err != nil {
		v.TranslationBlocker = err.Error()
	}
	v.RAMLimit, v.RAMProbeTried, v.RAMProbeFloor = s.ColdRAMLimit(), j.RAMProbeTried, j.RAMProbeFloor
	setDisk(&v, j)
	v.MemoryWork, v.Inputs = memoryWork(j), inputKeys(j)
	v.CheckoutMemory = j.CheckoutMemoryRecipe
	v.ModelInputs = contract.InputKeys(nil, nil, s.ModelSnapshots)
	v.PriceInputs = len(s.ModelSnapshots) != 0 || v.SetupDisk != nil && (len(v.Inputs) > 0 || j.NewestSave() != nil)
	v.Entry, v.PortField = s.Name, "needs.platform"
	if s.Execution != nil || s.Extension != "" || s.ExtensionDigest != "" {
		v.PortField = "target-specific variant"
	} else if len(s.Targets) > 0 {
		v.PortField = "targets"
	}
	if parent := q.jobs[j.Parent]; parent != nil {
		v.Entry = parent.Spec.Name
	}
	v.Opening = j.Opening
	v.StartBy = q.startBy(j, q.clock.Now())
	v.Work = q.work(j)
	v.Program = q.program(j)
	v.Resumable, v.Preemptible = s.Resumable, s.Preemptible
	v.Thrown = j.Thrown
	v.Logs = s.Logs != "none"
	v.YieldTo, v.CarryTo, v.CutOff = j.YieldTo, j.CarryTo, j.CutOff
	v.Running = running
	v.Ready = s.After == nil || j.Dependency != nil && j.Dependency.State == "ready"
	if !v.Ready {
		v.Upstream = q.producer(j)
	}
	for p := j; p.Spec.After != nil; {
		v.Stage++
		if p = q.jobs[p.Spec.After.Job]; p == nil {
			break
		}
	}
	if v.ResidentStage {
		v.Stage = j.Pipeline.Index
	}
	v.Reason = coreReason(j)
	// Wait for cleanup while the failed launch's custodian is connected.
	// After machine loss the refusal proves the command never started.
	// Its old reservation still counts until exact release.
	if j.State == contract.StateQueued && j.Cause != nil && j.Cause.Code == contract.CauseLaunchBusy {
		ref := contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}
		if a := q.attempts[store.AttemptID(ref)]; a != nil && a.Live() && a.EndedAt != nil && a.StartedAt == nil &&
			a.Cause != nil && a.Cause.Code == contract.CauseLaunchBusy {
			if m := q.machines[a.Machine]; m.succeeds(a.Session) && !m.lost {
				by := a.EndedAt.Add(q.window(a.Machine))
				v.Reason = &contract.Reason{Code: contract.ReasonReleasing, Machine: a.Machine, Owner: contract.OwnerMycelium,
					By: &by, Clears: "the worker confirms release of the failed launch", Next: "Mycelium retries after release"}
			}
		}
	}
	return v
}

// setDisk keeps the aggregate for earlier workers and identifies the
// cache share on workers that report separate state and cache volumes.
func setDisk(v *contract.JobView, j *store.Job) {
	v.Ephemeral = j.Spec.WorkerData == contract.WorkerDataEphemeral
	var setup contract.SetupDisk
	v.PrivateDisk = diskEstimate(j, &setup)
	if v.PrivateDisk.InputBytes > 0 {
		v.SetupDisk = &setup
	}
}

func attemptDisk(j *store.Job) contract.DiskNeeds {
	return diskEstimate(j, nil)
}

// Price both the download and each writable copy. Only a known content
// identity can share a download. Never page in a manifest for admission.
func diskEstimate(j *store.Job, setup *contract.SetupDisk) contract.DiskNeeds {
	var deps contract.FileManifest
	if j.Dependency != nil {
		deps = j.Dependency.Files
	}
	spec := j.Spec
	shared, files := ownFiles(j)
	spec.Files = files
	d := spec.StagingDisk(shared, deps, setup)
	if j.NewestSave() != nil {
		size := func(c *store.Checkpoint) (n uint64) {
			for _, f := range c.Files {
				n = contract.AddBytes(n, uint64(max(0, f.SizeBytes)))
			}
			return n
		}
		var restore uint64 // of whichever the next run goes on from
		if j.Checkpoint != nil {
			restore = size(j.Checkpoint)
		}
		for _, s := range j.FormSaves {
			restore = max(restore, size(&s.Checkpoint))
		}
		d.InputBytes = contract.AddBytes(d.InputBytes, restore)
		if setup != nil {
			setup.RestoreBytes = restore
			if c := j.Checkpoint; c != nil && restore == size(c) {
				setup.Restore = map[string]uint64{}
				for _, f := range c.Files {
					setup.Restore[contract.FileKey(f)] = uint64(max(0, f.SizeBytes))
				}
			}
			setup.Copies = contract.AddBytes(setup.Copies, restore)
		}
	}
	return d
}

// inputKeys are the input cache keys a job's attempt stages (its uploaded
// and dependency files, shared inputs and model snapshots).
func inputKeys(j *store.Job) []string {
	shared, files := ownFiles(j)
	if j.Dependency != nil && len(j.Dependency.Files) > 0 {
		files = maps.Clone(files)
		if files == nil {
			files = contract.FileManifest{}
		}
		maps.Copy(files, j.Dependency.Files)
	}
	keys := contract.InputKeys(files, j.Spec.SharedInputs, j.Spec.ModelSnapshots)
	if shared == nil {
		return keys
	}
	if len(keys) == 0 {
		return shared.Keys()
	}
	all := slices.Clone(shared.Keys())
	for _, key := range keys {
		if i, ok := slices.BinarySearch(all, key); !ok {
			all = slices.Insert(all, i, key)
		}
	}
	return all
}

// ownFiles are the files a job adds to the list it shares with its
// fan-out, or all its files when one of them takes a shared file's place.
func ownFiles(j *store.Job) (*contract.SharedFiles, contract.FileManifest) {
	if j.Common == nil {
		return nil, j.Spec.Files
	}
	replaced := func(files contract.FileManifest) bool {
		for name := range files {
			if _, ok := j.Common.Files[name]; ok {
				return true
			}
		}
		return false
	}
	if replaced(j.OwnInputs) || j.Dependency != nil && replaced(j.Dependency.Files) {
		return nil, j.Spec.Files
	}
	return j.Common, j.OwnInputs
}

// coreReason describes an explicit pause or a pause already recorded by an
// older release. Every other wait comes from the plan.
func coreReason(j *store.Job) *contract.Reason {
	if j.State != contract.StatePaused {
		return nil
	}
	target, detail := j.ID, ""
	if j.Pause != nil {
		target = cmp.Or(j.Pause.Parent, target)
		detail = j.Pause.Reason
	}
	if j.NeedsYou != "" {
		return &contract.Reason{Code: contract.ReasonNeedsYou, Owner: contract.OwnerYou, Clears: "the job's inputs or checkpoint are fixed and it is resumed",
			Next: "fix the job, then myce resume " + j.ID, ResumeJob: target, Detail: j.NeedsYou}
	}
	return &contract.Reason{Code: contract.ReasonPaused, Owner: contract.OwnerYou, Clears: "the job is resumed",
		Next: "myce resume " + target, ResumeJob: target, Detail: detail}
}

// fillEstimates asks the estimator about every route.
func fillEstimates(s *contract.Snapshot, est contract.Estimator) map[string][]string {
	if est == nil {
		return nil
	}
	preferTools := make(map[string]bool)
	macTools := make(map[string][]string)
	for i := range s.Jobs {
		j := &s.Jobs[i]
		j.Estimates = map[contract.RouteKey]contract.Estimate{}
		if j.NoGuest == "" && !j.Frozen { // what is frozen ran in one
			j.NoGuest = est.Unsuited(j.Program)
		}
		for _, v := range j.Variants {
			if len(v.ToolHints) == 0 {
				continue
			}
			mac := v.MacToolHints()
			for _, m := range s.Machines {
				if !m.Fresh || m.Silent || m.Off != "" || s.Policy.MachineRestriction(j.Project, j.Class, m.ID) != "" {
					continue
				}
				all := v.HasToolHints(m.Inventory)
				lane, _ := m.Inventory.Lane(v.Target)
				apple := lane.HasMacTools(mac)
				if !all && !apple {
					continue
				}
				_, why := pour.StaticFit(j, &v, &m)
				blocked, pending := j.Never(&v, &m, false)
				if why == "" && blocked == "" && pending == "" {
					preferTools[j.ID] = preferTools[j.ID] || all
					if apple {
						macTools[j.ID] = mac
					}
					if preferTools[j.ID] && (len(mac) == 0 || apple) {
						break
					}
				}
			}
		}
	}
	for _, m := range s.Machines {
		var cached map[string]bool
		for i := range s.Jobs {
			j := &s.Jobs[i]
			if cached == nil && j.PriceInputs && !j.Ephemeral {
				cached = m.TransferHints()
			}
			input := j.EstimateInput(cached)
			for vi, v := range j.Variants {
				if v.HasEnvironment() {
					v = v.ForInventory(m.Inventory)
				}
				e := est.Estimate(input, v, m)
				if mac := macTools[j.ID]; len(mac) > 0 {
					lane, _ := m.Inventory.Lane(v.Target)
					if !lane.HasMacTools(mac) {
						e.Refused = "needs a Mac with " + strings.Join(mac, ", ")
					}
				}
				if preferTools[j.ID] && e.Duration == contract.Unknown && e.Success == 1 && len(e.Comparisons) == 0 && !v.HasToolHints(m.Inventory) {
					// Use the hint on cold routes without changing a learned estimate.
					e.Success /= 3
				}
				j.Estimates[contract.RouteKey{Variant: vi, Machine: m.ID}] = e
			}
		}
	}
	return macTools
}

func (w *txn) grant(st contract.Start, order int, wj *store.Job, v contract.Variant) *store.Attempt {
	m := w.q.machines[st.Machine]
	wj.ReplacementRelease = nil
	carried := wj.CarryTo == st.Machine
	wj.YieldTo, wj.CarryTo = "", ""
	if est := w.q.estimator; est != nil && wj.NoGuest == "" && !wj.Checkpoint.Whole() {
		wj.NoGuest = est.Unsuited(w.q.program(wj)) // as the plan had it
	}
	wj.Attempt = max(wj.Attempt, wj.LastGranted) + 1
	kind := m.rec.Inventory.KindFor(v.Target)
	a := &store.Attempt{
		HostChoice: st.HostChoice,
		Ref:        contract.AttemptRef{Job: wj.ID, Attempt: wj.Attempt}, Machine: st.Machine, Session: m.rec.Session,
		Variant: st.Variant, VariantKey: contract.VariantKeyOn(v, kind), Target: v.Target.On(kind), Devices: st.Devices, Whole: st.Whole, Cores: st.Cores,
		Expected: st.Expected, WholePeaks: st.WholePeaks, MemorySources: st.MemorySources, GrantOrder: order,
		AfterOpenings: st.AfterOpenings, AfterPrewarm: st.AfterPrewarm, BuildRoom: st.BuildRoom, Guesses: st.Guesses, Unsent: true, Backfill: st.Backfill, LetInBy: st.LetInBy,
		UnifiedMemory: kind.MemoryLayout == "unified", Prepare: st.Prepare, Class: wj.Spec.Class, Resumable: wj.Spec.Resumable, Carried: carried, CutOff: wj.CutOff, GrantedAt: w.now,
		RAMRoom: w.refusalSample(st.Machine).UsableRAM(),
	}
	if v.Form != nil && v.Form.Kind == contract.FormCUDAOnMetal {
		a.RebuiltBy = []contract.RebuiltBy{{Form: a.VariantKey, Program: w.q.program(wj), Version: formsOf(m.rec.Inventory)}}
	}
	if wj.Refusals.Disk(st.Machine).Kind != "" {
		a.DiskRoom = m.sample.FreeRoom()
	}
	if len(wj.Spec.Reference) > 0 {
		a.ComparisonFingerprint = m.rec.Inventory.ComparisonFingerprint(v)
	}
	a.ReadyEnvironment = !st.Prepare && v.HasEnvironment()
	a.ForecastStart = st.ForecastStart
	// Bind physical identity when granting, before a new inventory can
	// remap a selector on first delivery or a lost-reply retry.
	bindResident := pipelineResident(wj)
	if identity := wj.Spec.CheckIdentity(); identity != "" && len(st.Devices) == 1 {
		a.DeviceIdentities = map[string]string{st.Devices[0]: identity}
	} else if len(st.Devices) != 0 {
		a.DeviceIdentities = make(map[string]string, len(st.Devices))
		if bindResident {
			a.PipelineFingerprints = make(map[string]string, len(st.Devices))
		}
		for _, d := range m.rec.Inventory.Devices {
			if slices.Contains(st.Devices, d.ID) {
				a.DeviceIdentities[d.ID] = d.Identity
				if bindResident {
					a.PipelineFingerprints[d.ID] = d.Fingerprint
				}
			}
		}
	}
	if pipelineResident(wj) {
		a.PipelineParent = wj.Pipeline.Pipeline
		if parent := w.view(a.PipelineParent); parent != nil && !parent.PiecesRan {
			w.job(parent.ID).PiecesRan = true
		}
	}
	// Only the previous plan still has the wait for this grant.
	previous := &w.q.plan
	if !previous.At.Before(wj.WaitingSince) {
		if r := previous.PlacementReason(wj.ID); r != nil && r.Code != contract.ReasonStarting {
			a.LastWaitReason = r.Code
		}
	}
	a.PlannedOn = contract.PlanSample{Session: m.rec.Session, Sequence: m.sample.Sequence}
	w.attempts[store.AttemptID(a.Ref)] = a
	wj.State = contract.StateRunning
	reason := "granted: " + st.Why
	if st.HostChoice != "" {
		reason += " " + st.HostChoice
	}
	w.note(wj.ID, reason)
	return a
}

func (q *Queue) applyStop(w *txn, sp contract.Stop) {
	j := q.jobs[sp.Ref.Job]
	wa := w.attempt(store.AttemptID(sp.Ref))
	if wa == nil || wa.Class == "production" && priorityStop(sp.Cause) {
		return
	}
	stop := store.StopOrder{Cause: sp.Cause, Save: sp.Save && saves(j, wa), Grace: sp.Grace,
		For: sp.For, To: sp.To, RAMAtReserve: sp.Cause == contract.StopMemory}
	w.orderStop(wa, stop)
	if wa.Unsent {
		q.releaseAttempt(w, wa, nil)
	} else {
		if sp.Replacement {
			// Give a cooperative drain one more check-in after its
			// release forecast before stopping more work for this job.
			wa.Replacement = &store.ReplacementStop{For: sp.For, Until: w.now.Add(q.leaves(wa, stop) + 2*q.window(wa.Machine))}
		}
		wa.MemoryAtStop = q.machines[wa.Machine].sample.MemoryAtStop(wa.Ref)
		w.job(j.ID).State = contract.StateStopping
		reason := "stop: " + string(sp.Cause)
		// Keep the requesting job's live tier at the decision, without
		// copying its identity or command into another project's history.
		if head := w.jobOr(sp.For); head != nil && priorityStop(sp.Cause) {
			recovery := "restart from scratch"
			if wa.StartedAt == nil {
				recovery = "start unconfirmed"
			} else if wa.Stop.Save {
				recovery = "checkpoint requested"
			}
			reason += " (" + cmp.Or(head.Priority, "normal") + " priority " + head.Spec.EffectiveClass() + ", " + recovery + ")"
		}
		w.note(j.ID, reason)
	}
}

// A gather waits for the logical parent but reads only the pieces named
// in its output mapping. Each producer makes its own cache reservation.
func (q *Queue) wantedOutputs() map[outputSource]bool {
	wanted := map[outputSource]bool{}
	for _, consumer := range q.jobs {
		if !waitingForDependency(consumer) || consumer.Spec.WorkerData == contract.WorkerDataEphemeral {
			continue
		}
		after := consumer.Spec.After
		parent := q.jobs[after.Job]
		if after.Piece != "" || parent == nil || len(parent.Children) == 0 {
			wanted[outputSource{after.Job, after.Piece}] = true
			continue
		}
		for _, output := range after.Outputs {
			wanted[gatheredOutput(after.Job, output)] = true
		}
	}
	return wanted
}

// apply stages a plan computed in the same hold of q.mu, and pauses or
// resumes each production start window by what the job now waits on. The
// caller holds q.mu.
func (q *Queue) apply(p contract.Plan) (func(), error) {
	spells := projectIdleSlots(p, q.capacitySpells)
	err := q.tx(func(w *txn) error {
		recordCapacityChanges(w, q.plan, p)
		recordClosedCapacitySpells(w, q.plan.At, p.At, q.capacitySpells, spells)
		q.settleBuilds(w)
		var wanted map[outputSource]bool
		if len(p.Starts) != 0 {
			wanted = q.wantedOutputs()
		}
		var granted []*store.Attempt
		for order, st := range p.Starts {
			// A failed build can end a job this plan was about to start.
			if j := w.jobOr(st.Job); j != nil && j.State == contract.StateQueued && j.Trial == nil && store.PieceHold(w.jobOr(j.Parent)) == nil {
				a := w.grant(st, order, w.job(st.Job), q.variants[st.Job][st.Variant])
				a.CacheOutputs = j.Spec.WorkerData != contract.WorkerDataEphemeral &&
					(wanted[outputSource{job: st.Job}] || wanted[outputSource{j.Parent, j.Piece}])
				granted = append(granted, a)
			}
		}
		q.setThreads(w, granted)
		for _, sp := range p.Stops {
			q.applyStop(w, sp)
		}
		for id, j := range q.jobs {
			// Keep the original turn through an unconfirmed launch. Only
			// a confirmed start or loss of eligibility ends it.
			if current := w.jobOr(id); current != nil && current.State == contract.StateQueued && !reflect.DeepEqual(j.Opening, p.Openings[id]) {
				w.job(id).Opening = p.Openings[id]
			}
			if r := j.ReplacementRelease; r != nil && !q.awaitingReplacementSample(r, w.now) {
				w.job(id).ReplacementRelease = nil
			}
			if j.Spec.Class != "production" || j.StartBy == nil || j.Spec.StartBy != nil || j.Starts > 0 {
				continue // only a relative window, until the command starts
			}
			cur := w.jobOr(id)
			q.updateStartWait(w, cur, p)
		}
		return nil
	})
	return func() {
		p.Tools = q.liveTools()
		q.plan, q.planPolicyRevision = p, q.policy.Revision
		q.holdsChanged = false
		q.capacitySpells = spells
	}, err
}

// settingUp says whether a machine that keeps reporting is still preparing j's
// attempt: it installs an environment or repeats an extension's check first.
func (q *Queue) settingUp(j *store.Job, a *store.Attempt, now time.Time) bool {
	if j.State != contract.StateRunning || a == nil || !a.Prepare || a.StartedAt != nil || !a.Live() {
		return false
	}
	m := q.machines[a.Machine]
	return m != nil && now.Sub(m.lastSeen) <= m.allowance() &&
		(a.Phase == "" || a.Phase == contract.PhaseStaging || a.Phase == contract.PhasePreparing)
}

func (q *Queue) updateStartWait(w *txn, j *store.Job, p contract.Plan) {
	if j == nil {
		return
	}
	a := w.attemptOr(store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}))
	wait := j.CancelledAt == nil && (j.State == contract.StateQueued && pausesWindow(p.Reasons[j.ID].Code) || q.settingUp(j, a, w.now))
	switch {
	case !wait && j.StartWait != nil:
		q.endStartWait(w.job(j.ID), w.now)
	case wait && j.StartWait == nil && !w.now.After(*j.StartBy):
		w.job(j.ID).StartWait = tptr(w.now)
	}
}

// producer is the job a waiting consumer's `after:` names: one piece of a
// fan-out, or the job itself.
func (q *Queue) producer(j *store.Job) string {
	a := j.Spec.After
	if a == nil {
		return ""
	}
	p := q.jobs[a.Job]
	if p == nil {
		return a.Job
	}
	last := ""
	for _, id := range p.Children {
		switch c := q.jobs[id]; {
		case c == nil:
		case a.Piece != "":
			if c.Piece == a.Piece {
				return id
			}
		case !c.State.Terminal():
			if last != "" {
				return a.Job
			}
			last = id
		}
	}
	return cmp.Or(last, a.Job)
}

func needsInputs(state contract.JobState) bool {
	return state == contract.StateQueued || state == contract.StateRunning || state == contract.StateStopping
}

// Cache entries carry a class for retention. Resolve equal bands by
// label so both readers choose the same representative.
var demandClasses = func() []string {
	classes := contract.JobClasses()
	slices.SortFunc(classes, func(a, b string) int {
		if d := contract.JobTier(a, "") - contract.JobTier(b, ""); d != 0 {
			return d
		}
		return compare(a, b)
	})
	return classes
}()

func demandRank(class string) int {
	if rank := slices.Index(demandClasses, class); rank >= 0 {
		return rank
	}
	return len(demandClasses)
}

// demand is every cache key live work needs, kept until a job or an
// extension changes. Its maps are never edited once published, and a
// version names one set of keys for this queue process.
type demand struct {
	version string
	live    map[string]string // what jobs need
	needed  map[string]string // live, and what registered extensions keep
	stale   bool
}

func (q *Queue) currentDemand() demand {
	if q.demand.version != "" && !q.demand.stale {
		return q.demand
	}
	var live map[string]string
	needed := q.collectDemand(func(jobs map[string]string) { live = maps.Clone(jobs) })
	version := q.demand.version
	if version == "" || !maps.Equal(needed, q.demand.needed) {
		version = newID()
	}
	q.demand = demand{version: version, live: live, needed: needed}
	return q.demand
}

func (q *Queue) collectDemand(onLive func(map[string]string)) map[string]string {
	out := map[string]string{}
	need := func(key, class string) {
		if old, ok := out[key]; key != "" && (!ok || demandRank(class) < demandRank(old)) {
			out[key] = class
		}
	}
	protected := map[string]bool{}
	for _, digest := range q.latestExt {
		protected[digest] = true
	}
	type group struct{ inputs, class string }
	walked := map[group]bool{} // pieces share a manifest and a class
	for _, j := range q.jobs {
		if !needsInputs(j.State) {
			continue
		}
		if j.Spec.ExtensionDigest != "" {
			protected[j.Spec.ExtensionDigest] = true
		}
		if j.Inputs != "" {
			g := group{j.Inputs, j.Spec.Class}
			if !walked[g] {
				walked[g] = true
				for _, k := range j.Common.Keys() {
					need(k, j.Spec.Class)
				}
			}
			own := *j
			own.Common, own.Spec.Files = nil, j.OwnInputs
			j = &own
		}
		for _, k := range inputKeys(j) {
			need(k, j.Spec.Class)
		}
		variantDemand(q.variants[j.ID], j.Spec.Class, need)
	}
	onLive(out)
	for digest := range protected {
		registrationDemand(q.exts[digest], need)
	}
	return out
}

func (q *Queue) recipeTiers() map[string]int {
	tiers := map[string]int{}
	for _, j := range q.jobs {
		if !needsInputs(j.State) {
			continue
		}
		tier := contract.BuildTier(j.Spec.ReplicaSpare, j.Spec.Class, j.Priority)
		for _, v := range q.variants[j.ID] {
			variantDemand([]contract.Variant{v}, j.Spec.Class, func(key, _ string) {
				recordRecipeTier(tiers, key, tier)
			})
		}
	}
	return tiers
}

func recordRecipeTier(tiers map[string]int, key string, tier int) {
	if prior, ok := tiers[key]; key != "" && (!ok || tier < prior) {
		tiers[key] = tier
	}
}

func variantDemand(variants []contract.Variant, class string, need func(string, string)) {
	for _, v := range variants {
		if v.Environment != nil {
			need(v.Environment.Key, class)
			need(v.Environment.ImageKey, class)
		}
		for _, recipe := range v.SidecarEnvironments {
			need(recipe.Key, class)
			need(recipe.ImageKey, class)
		}
	}
}
func registrationDemand(extension contract.Extension, need func(string, string)) {
	for _, variant := range extension.Variants {
		for _, recipe := range variant.Environments {
			need(recipe.Key, "production")
			if recipe.Key != "" {
				need(contract.RegisteredImageProtection(recipe.Key), "production")
			}
		}
	}
}
