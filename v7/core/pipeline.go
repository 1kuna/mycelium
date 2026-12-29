package core

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/store"
)

type pipelineStageKey struct {
	parent string
	index  int
}

func residentStageKey(j *store.Job) pipelineStageKey {
	return pipelineStageKey{j.Pipeline.Pipeline, j.Pipeline.Index}
}

func pipelineReady(j *store.Job, now time.Time) bool {
	return j.State == contract.StateQueued && j.CancelledAt == nil &&
		(j.Spec.After == nil || dependencyReady(j)) &&
		(j.Spec.Deadline == nil || now.Before(*j.Spec.Deadline))
}

// The ordinary planner receives one job per requested resident. Individual
// items have no physical grant, and a stopping model remains an ordinary holder.
func (q *Queue) syncPipelineResidents() error {
	return q.tx(func(w *txn) error { return q.stagePipelineResidents(w, newID) })
}

func (q *Queue) stagePipelineResidents(w *txn, nextID func() string) error {
	type demand struct {
		ready, units, busy, total int
		queued                    []*store.Job
		serving                   []*store.Attempt
		disk                      contract.Refusals
	}
	stages := map[pipelineStageKey]*demand{}
	active := map[contract.AttemptRef]bool{}
	now := q.clock.Now()
	for _, j := range q.jobs {
		if !pipelineTask(j) {
			continue
		}
		key := residentStageKey(j)
		d := stages[key]
		if d == nil {
			d = new(demand)
			stages[key] = d
		}
		d.total++
		if pipelineReady(j, now) {
			d.ready++
			d.units = min(d.units, math.MaxInt-j.Pipeline.Units) + j.Pipeline.Units
		}
		if activePipelineItem(j) {
			active[j.Pipeline.Attempts[j.Attempt-1].Replica] = true
		}
	}
	for _, j := range q.jobs {
		if !pipelineResident(j) {
			continue
		}
		key := residentStageKey(j)
		d := stages[key]
		if d == nil {
			d = new(demand)
			stages[key] = d
		}
		// Replicas share the same stage input requirements. A new
		// physical job ID must not bypass an outstanding volume refusal.
		for _, r := range j.Refusals {
			if m := q.machines[r.Machine]; r.Kind != contract.RefusedDisk ||
				m != nil && !r.Lacks(&contract.MachineView{Sample: m.sample, Ready: m.ready, Cached: m.cached}) {
				continue
			}
			if d.disk.Disk(r.Machine).At.Before(r.At) {
				d.disk = d.disk.With(r)
			}
		}
		ref := contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}
		switch {
		case j.State == contract.StateQueued && j.CancelledAt == nil:
			if active[ref] && pipelineRecoveryPending(q.attempts[store.AttemptID(ref)]) {
				continue // keep the original grant recoverable without starting it again
			}
			d.queued = append(d.queued, j)
		case pipelineServing(q.attempts[store.AttemptID(ref)]):
			d.serving = append(d.serving, q.attempts[store.AttemptID(ref)])
			if active[ref] {
				d.busy++
			}
		}
	}
	if len(stages) == 0 {
		return nil
	}
	slots := 0
	for _, m := range q.machines {
		if m.rec.Inventory.ResidentStages {
			slots += max(1, len(m.rec.Inventory.Devices))
		}
	}
	slots = max(1, slots) // keep a placement diagnosis even before a capable worker joins
	keys := slices.SortedFunc(maps.Keys(stages), func(a, b pipelineStageKey) int {
		if a.parent == b.parent {
			return a.index - b.index
		}
		return compare(a.parent, b.parent)
	})
	for _, key := range keys {
		d := stages[key]
		slices.SortFunc(d.serving, func(a, b *store.Attempt) int { return compare(a.Ref.Job, b.Ref.Job) })
		parent := w.view(key.parent)
		want := 0
		var stage contract.PipelineStage
		if parent != nil && parent.CancelledAt == nil && parent.State != contract.StatePaused && d.total > 0 {
			stage = parent.Spec.Pipeline.Stages[key.index]
			ready := min(d.ready, q.pipelineRoom(parent, key.index, w.view))
			// A busy replica can serve another batch once its current
			// one settles. Meanwhile free cards may take a batch each.
			batches := (ready + stage.Batch.MaxItems - 1) / stage.Batch.MaxItems
			if ready > 0 && stage.Batch.MaxUnits > 0 {
				batches = max(batches, min(ready, 1+(d.units-1)/stage.Batch.MaxUnits))
			}
			serving := len(d.serving)
			want = max(0, min(slots-serving, batches-(serving-d.busy)))
			for _, a := range d.serving {
				if j := w.view(a.Ref.Job); j.Priority != parent.Priority {
					w.setPriority(w.job(j.ID), parent.Priority)
				}
			}
		} else {
			for _, a := range d.serving {
				q.stop(w, w.attempt(store.AttemptID(a.Ref)), contract.StopPipeline)
			}
		}
		slices.SortFunc(d.queued, func(a, b *store.Job) int { return compare(a.ID, b.ID) })
		for i, j := range d.queued {
			if i >= want {
				q.cancel(w, w.job(j.ID), "resident has no ready items")
				continue
			}
			if j.Priority != parent.Priority {
				w.setPriority(w.job(j.ID), parent.Priority)
			}
			for _, r := range d.disk {
				if j.Refusals.Disk(r.Machine).At.Before(r.At) {
					j = w.job(j.ID)
					j.Refusals = j.Refusals.With(r)
				}
			}
		}
		for i := len(d.queued); i < want; i++ {
			idle, _ := time.ParseDuration(stage.IdleTimeout)
			spec := stage.Job
			if parent.Spec.Logs == "none" {
				spec.Logs = "none"
			}
			spec.JobPriority = parent.Priority
			resident := &store.Job{ID: nextID(), Spec: spec, Refusals: d.disk, Pipeline: &store.PipelineMember{
				PipelineJob: contract.PipelineJob{Pipeline: key.parent, Stage: stage.Name},
				Index:       key.index,
				Launch:      &contract.PipelineLaunch{PipelineBatch: stage.Batch, IdleTimeout: idle, Outputs: spec.Outputs},
			}}
			q.initialize(w, resident)
			w.create(resident)
		}
	}
	return nil
}

func activePipelineItem(j *store.Job) bool {
	return pipelineTask(j) && j.Attempt > 0 && (j.State == contract.StateRunning || j.State == contract.StateStopping)
}

func pipelineRecoveryPending(a *store.Attempt) bool {
	return a != nil && a.ExpiredAt != nil && a.EndedAt == nil
}

func pipelineServing(a *store.Attempt) bool {
	return a != nil && a.Executable() && a.Stop == nil && a.WorkerStopAt.IsZero() && a.Phase != contract.PhaseExited
}

func (q *Queue) pipelineWaitReason(j *store.Job) *contract.Reason {
	if pipelineResident(j) {
		ref := contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}
		if a := q.attempts[store.AttemptID(ref)]; pipelineRecoveryPending(a) {
			return &contract.Reason{Code: contract.ReasonMachineSilent, Owner: contract.OwnerMycelium,
				Machine: a.Machine, Clears: "the worker reconciles its model reservation or the recovery window ends",
				By: tptr(a.ExpiredAt.Add(machineLossGrace))}
		}
		return nil
	}
	if !pipelineTask(j) {
		return nil
	}
	by := tptr(q.clock.Now().Add(idlePeriod))
	if j.Spec.After != nil && !dependencyReady(j) {
		return &contract.Reason{Code: contract.ReasonUpstream, Owner: contract.OwnerMycelium,
			By: by, Clears: "the preceding stage accepts this item's required outputs"}
	}
	for _, id := range slices.Sorted(maps.Keys(q.plan.Reasons)) {
		if resident := q.jobs[id]; pipelineResident(resident) && residentStageKey(resident) == residentStageKey(j) {
			if r := q.plan.PlacementReason(id); r != nil {
				return r
			}
		}
	}
	return &contract.Reason{Code: contract.ReasonWaitingForRoom, Owner: contract.OwnerMycelium,
		By: by, Clears: "a stage resident and downstream queue have room for another item"}
}

// Each active upstream item reserves a place for its committed successor.
func (q *Queue) pipelineRoom(parent *store.Job, stage int, view func(string) *store.Job) int {
	stages := parent.Spec.Pipeline.Stages
	if stage+1 == len(stages) || stages[stage+1].QueueLimit == 0 {
		return len(parent.Children)
	}
	room := stages[stage+1].QueueLimit
	for _, id := range parent.Children {
		if j := view(id); j != nil {
			index := j.Pipeline.Index
			if index == stage && activePipelineItem(j) ||
				index == stage+1 && dependencyReady(j) && j.State != contract.StateRunning && !j.State.Terminal() && j.CancelledAt == nil {
				room--
			}
		}
	}
	return max(0, room)
}

func (q *Queue) PullPipeline(ctx context.Context, r contract.PipelinePull) (contract.PipelineLeases, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.pullPipeline(ctx, r)
}

func (q *Queue) pullPipeline(ctx context.Context, r contract.PipelinePull) (contract.PipelineLeases, error) {
	var reply contract.PipelineLeases
	if err := ctx.Err(); err != nil {
		return reply, err
	}
	if err := q.publicationFence(r.Replica, r.Machine, r.Session); err != nil {
		return reply, err
	}
	a := q.current(r.Replica, r.Machine, r.Session)
	resident := q.jobs[r.Replica.Job]
	if !pipelineResident(resident) {
		return reply, contract.ErrStale
	}
	p := resident.Pipeline
	stage := p.Launch
	if r.Ready.Protocol != stage.Protocol || r.Ready.MaxItems < 1 {
		return reply, pipelineField("ready", "advertise the configured protocol and a positive batch limit")
	}
	parent := q.jobs[p.Pipeline]
	reply.Drain = !pipelineServing(a) || parent == nil || parent.CancelledAt != nil || parent.State == contract.StatePaused
	if parent == nil {
		return reply, nil
	}
	var candidates []*store.Job
	unfinished, held := false, false
	now := q.clock.Now()
	for _, id := range parent.Children {
		j := q.jobs[id]
		if j == nil || j.Pipeline.Index != p.Index {
			continue
		}
		unfinished = true
		if activePipelineItem(j) && j.Pipeline.Attempts[j.Attempt-1].Replica == r.Replica {
			held = true
			ref := contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}
			if pipelineItemCancelled(j, now) || reply.Drain {
				reply.Cancel = append(reply.Cancel, ref)
			}
			if !r.Observe {
				reply.Tasks = append(reply.Tasks, pipelineLease(j))
			}
		} else if !r.Observe && pipelineReady(j, now) {
			candidates = append(candidates, j)
		}
	}
	reply.Drain = reply.Drain || !unfinished
	// Finish leases already issued here before retiring the resident.
	if !held && !reply.Drain {
		s := resident.Spec
		kinds := productionKinds(q.approvals, s.Project, s.EffectiveClass(), q.extensionFor(s))
		reply.Drain = !q.policyAllows(s, r.Machine) || !a.Target.ApprovedBy(kinds) || !q.residentRouteAvailable(a, s, now)
	}
	if r.Observe || reply.Drain || len(reply.Tasks) > 0 {
		return reply, nil
	}
	room := q.pipelineRoom(parent, p.Index, func(id string) *store.Job { return q.jobs[id] })
	if room == 0 {
		reply.Drain = true
		return reply, nil
	}
	slices.SortStableFunc(candidates, func(a, b *store.Job) int {
		if a.Spec.Deadline != nil && b.Spec.Deadline != nil {
			if n := a.Spec.Deadline.Compare(*b.Spec.Deadline); n != 0 {
				return n
			}
		} else if a.Spec.Deadline != nil {
			return -1
		} else if b.Spec.Deadline != nil {
			return 1
		}
		return a.WaitingSince.Compare(b.WaitingSince)
	})
	if a.PipelineReadyAt != nil && len(candidates) == 0 {
		return reply, nil
	}
	err := q.tx(func(w *txn) error {
		wa := w.attempt(store.AttemptID(r.Replica))
		if wa.PipelineReadyAt == nil {
			wa.PipelineReadyAt = tptr(w.now)
		}
		limit := min(stage.MaxItems, r.Ready.MaxItems, room)
		if !wa.PipelineDispatched {
			limit = 1
		}
		units := 0
		remaining := pipelineInputRoom(q.machines[r.Machine].sample)
		for _, j := range candidates {
			if len(reply.Tasks) == limit {
				break
			}
			if stage.MaxUnits > 0 && j.Pipeline.Units > stage.MaxUnits-units {
				continue
			}
			lease := pipelineLease(j)
			size := lease.InputBytes()
			// The worker can reclaim space for the first item. Additional
			// items must fit alongside everything staged for this request.
			if len(reply.Tasks) > 0 && size > remaining {
				continue
			}
			remaining -= min(remaining, size)
			j := w.job(j.ID)
			m := editPipeline(j)
			m.Attempts = append(m.Attempts, contract.PipelineTaskAttempt{Replica: r.Replica, Machine: r.Machine, LeasedAt: w.now})
			j.Attempt = len(m.Attempts)
			j.Starts++
			j.State = contract.StateRunning
			w.note(j.ID, "resident accepted task lease")
			lease.Ref.Attempt = j.Attempt
			reply.Tasks = append(reply.Tasks, lease)
			wa.PipelineDispatched = true
			units += j.Pipeline.Units
		}
		return nil
	})
	return reply, err
}

// Item trees live under the attempt root. A separate cache volume
// cannot contribute space to them.
func pipelineInputRoom(sample contract.Sample) uint64 {
	if sample.DiskStale {
		return 0
	}
	for _, volume := range sample.Disk {
		if !volume.StateRoot {
			continue
		}
		room := volume.RoomBytes
		for _, write := range volume.Writes {
			room -= min(room, write.Remaining)
		}
		return room
	}
	// Older workers lack volume roles. Keep the worker's own admission
	// check authoritative for those reports.
	return math.MaxUint64
}

// A resident can outlive its original placement. Check new batches against
// current maintenance and holds, keeping issued leases in the same custody.
func (q *Queue) residentRouteAvailable(a *store.Attempt, s contract.Spec, now time.Time) bool {
	m := q.machines[a.Machine]
	if !q.hostOpen(&m.rec, s, now) {
		return false
	}
	// Pipeline stages cannot be qualification jobs.
	v := contract.Variant{Extension: s.ExtensionDigest}
	for _, id := range a.Devices {
		identity, fingerprint := a.DeviceIdentities[id], a.PipelineFingerprints[id]
		if identity == "" || fingerprint == "" || m.rec.DevicesOff[id] != "" {
			return false
		}
		if !slices.ContainsFunc(m.rec.Inventory.Devices, func(d contract.Device) bool {
			return d.ID == id && d.Identity == identity && d.Fingerprint == fingerprint && d.Fault == "" &&
				!q.policy.DeviceHeld(a.Machine, d, &contract.JobView{}, &v)
		}) {
			return false
		}
	}
	return true
}

func pipelineLease(j *store.Job) contract.PipelineLease {
	files := make(contract.FileManifest, len(j.Spec.Files))
	maps.Copy(files, j.Spec.Files)
	names := slices.Clone(j.Pipeline.Inputs)
	if dependencyReady(j) {
		maps.Copy(files, j.Dependency.Files)
		names = append(names, slices.Sorted(maps.Keys(j.Dependency.Files))...)
	}
	return contract.PipelineLease{Ref: contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}, Key: j.Pipeline.Task,
		TaskID: j.Pipeline.TaskID, Inputs: files, Names: names, Units: j.Pipeline.Units, Deadline: j.Spec.Deadline}
}

func editPipeline(j *store.Job) *store.PipelineMember {
	m := *j.Pipeline
	m.Attempts = slices.Clone(m.Attempts)
	j.Pipeline = &m
	return &m
}

func pipelineItemCancelled(j *store.Job, now time.Time) bool {
	return j.CancelledAt != nil || j.Pause != nil || j.Spec.Deadline != nil && !now.Before(*j.Spec.Deadline)
}

// SettlePipeline takes custody without publishing when the worker requests
// preparation. Only the exact deletion receipt publishes the held result.
func (q *Queue) SettlePipeline(ctx context.Context, r contract.PipelineSettlement) error {
	preparing := pipelinePreparing(r)
	if preparing {
		if r.Abandoned || r.Error != "" || len(r.Outputs) == 0 {
			return pipelineField("custody", "prepare a successful result with outputs before scoped deletion")
		}
	} else if r.DeletedAt.IsZero() {
		return pipelineField("deleted_at", "verify removal of the scoped task tree before settling")
	}
	err := q.receivePipeline(ctx, r, preparing)
	if err == errPipelineSettled {
		err = nil
	}
	if preparing && err == nil {
		// The worker can delete its copy as soon as it receives this
		// reply, including a reply to a replay after a lost response.
		err = q.Confirm()
	}
	return err
}

func (q *Queue) receivePipeline(ctx context.Context, r contract.PipelineSettlement, preparing bool) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	verify, err := q.pipelineSettlementNeedsFiles(r)
	if err != nil {
		return err
	}
	if verify {
		epoch, spec := q.epoch, q.specOf(r.Ref.Job)
		q.mu.Unlock()
		statErr := q.checkHeld(ctx, "outputs", spec, r.Outputs)
		q.mu.Lock()
		verify, err = q.pipelineSettlementNeedsFiles(r)
		if err != nil {
			return err
		}
		if verify {
			var api *contract.APIError
			switch {
			case !preparing && errors.As(statErr, &api) && api.Code == contract.CodeFileStoreBusy:
				// Previous-release workers have already deleted their copy.
				r.Abandoned, r.Error = true, "the stored copy of its result was lost or damaged"
			default:
				if err := q.fenced("outputs", epoch, r.Outputs); err != nil {
					return err
				}
				if statErr != nil {
					return statErr
				}
			}
		}
	}
	if !preparing {
		return q.settlePipeline(r)
	}
	if !verify {
		return nil // already holds this exact result
	}
	return q.tx(func(w *txn) error {
		j := w.job(r.Ref.Job)
		r.Outputs = maps.Clone(r.Outputs)
		editPipeline(j).Prepared = &r
		w.name(j.Spec, refs(r.Outputs)...)
		return nil
	})
}

// Caller holds q.mu. Only a current item attempt can take custody, even
// if a concurrent pause or cancellation will later discard the result.
func (q *Queue) pipelineSettlementNeedsFiles(r contract.PipelineSettlement) (bool, error) {
	j, err := q.checkPipelineSettlement(r)
	if err != nil {
		return false, err
	}
	if j.Pipeline.Prepared != nil && j.Pipeline.Prepared.Ref == r.Ref {
		if r.Abandoned || r.Error != "" || !maps.Equal(j.Pipeline.Prepared.Outputs, r.Outputs) {
			return false, pipelineField("outputs", "use the result already held for this item attempt")
		}
		return false, nil
	}
	if r.Custody && !pipelinePreparing(r) {
		return false, apiErr(503, contract.CodeCustodyPending, "the queue has no prepared result for this task attempt")
	}
	return pipelinePreparing(r) || pipelinePublishes(j, r, q.clock.Now()), nil
}

func pipelinePreparing(r contract.PipelineSettlement) bool {
	return r.Custody && r.DeletedAt.IsZero()
}

func (q *Queue) settlePipeline(r contract.PipelineSettlement) error {
	return q.tx(func(w *txn) error {
		j := w.job(r.Ref.Job)
		member := editPipeline(j)
		lease := &member.Attempts[r.Ref.Attempt-1]
		if held := member.Prepared; held != nil && held.Ref == r.Ref {
			r.Outputs, r.Timing = held.Outputs, held.Timing
			member.Prepared = nil
		}
		lease.DeletedAt, lease.Timing = &r.DeletedAt, r.Timing
		if q.attempts[store.AttemptID(r.Replica)] != nil {
			w.attempt(store.AttemptID(r.Replica)).PipelineSettledAt = tptr(w.now)
		}
		if !activePipelineItem(j) || j.Attempt != r.Ref.Attempt {
			return nil
		}
		switch {
		case j.CancelledAt != nil:
			q.settleCancel(w, j)
		case j.Spec.Deadline != nil && !w.now.Before(*j.Spec.Deadline):
			q.finish(w, j, contract.StateFailed, "task_deadline", "the task deadline elapsed")
		case j.Pause != nil:
			q.pause(w, j, *j.Pause)
		case r.Abandoned:
			q.requeue(w, j, cmp.Or(r.Error, "resident stopped before accepting the item"))
		case r.Error != "":
			if j.Spec.Logs == "none" {
				r.Error = "the resident reported an item failure"
			}
			q.finish(w, j, contract.StateFailed, "pipeline_task_failed", r.Error)
		default:
			j.Outputs = r.Outputs
			q.finish(w, j, contract.StateSucceeded, "", "")
		}
		return nil
	})
}

func (q *Queue) checkPipelineSettlement(r contract.PipelineSettlement) (*store.Job, error) {
	j := q.jobs[r.Ref.Job]
	if j == nil && q.db != nil {
		j = q.lookup(r.Ref.Job) // finished: a repeat after a lost reply
	}
	if !pipelineTask(j) || r.Ref.Attempt < 1 || r.Ref.Attempt > len(j.Pipeline.Attempts) {
		return nil, contract.ErrStale
	}
	lease := j.Pipeline.Attempts[r.Ref.Attempt-1]
	if lease.Replica != r.Replica || lease.Machine != r.Machine {
		return nil, contract.ErrStale
	}
	if lease.DeletedAt != nil {
		return nil, errPipelineSettled
	}
	if err := q.publicationFence(r.Replica, r.Machine, r.Session); err != nil {
		return nil, err
	}
	if pipelinePreparing(r) {
		if !activePipelineItem(j) || j.Attempt != r.Ref.Attempt {
			return nil, contract.ErrStale
		}
	} else if !pipelinePublishes(j, r, q.clock.Now()) {
		return j, nil
	}
	// Mapped outputs are explicit files. Optional additional folders or
	// globs have already been checked by the worker's normal collector.
	for name := range j.Spec.Outputs {
		if contract.PipelineInputName(name) {
			if _, ok := r.Outputs[name]; !ok {
				return nil, pipelineField("outputs", "missing declared task output "+name)
			}
		}
	}
	return j, nil
}

func pipelinePublishes(j *store.Job, r contract.PipelineSettlement, now time.Time) bool {
	return activePipelineItem(j) && j.Attempt == r.Ref.Attempt && !pipelineItemCancelled(j, now) && !r.Abandoned && r.Error == ""
}

var errPipelineSettled = pipelineField("ref", "task lease already settled")

// A settled/expired resident cannot accept an item again. Its physical
// grant is still accounted by the normal release and recovery path.
func (q *Queue) tickPipelineItems(w *txn) {
	var items []string
	for id, j := range q.jobs {
		if pipelineTask(j) {
			items = append(items, id)
		}
	}
	slices.Sort(items)
	// Stopping a resident sends every item it holds back to the queue to run
	// again. Only a resident with nothing left to finish can be stopped for
	// being slow to give up a cancelled or overdue item.
	working := map[contract.AttemptRef]bool{}
	for _, id := range items {
		if j := w.jobOr(id); activePipelineItem(j) && !pipelineItemCancelled(j, w.now) {
			working[j.Pipeline.Attempts[j.Attempt-1].Replica] = true
		}
	}
	for _, id := range items {
		j := w.jobOr(id)
		if activePipelineItem(j) {
			last := j.Pipeline.Attempts[j.Attempt-1]
			a := w.attemptOr(store.AttemptID(last.Replica))
			if a != nil && a.EndedAt == nil && a.Live() {
				cutoff := j.CancelledAt
				if cutoff == nil {
					cutoff = j.Spec.Deadline
				}
				// It may have reached this item only after finishing the others.
				if last := a.PipelineSettledAt; cutoff != nil && last != nil && last.After(*cutoff) {
					cutoff = last
				}
				if pipelineServing(a) && !working[a.Ref] && cutoff != nil && !w.now.Before(cutoff.Add(q.window(a.Machine))) {
					q.stop(w, w.attempt(store.AttemptID(a.Ref)), contract.StopPipeline)
				}
				continue
			}
			j = w.job(j.ID)
			if j.Pipeline.Prepared != nil {
				editPipeline(j).Prepared = nil
			}
			if j.CancelledAt != nil {
				q.settleCancel(w, j)
				continue
			}
			q.requeue(w, j, "resident custody ended before item settlement")
			if pause := j.Pause; pause != nil && j.State == contract.StateQueued {
				q.pause(w, j, *pause)
			}
		}
		if j.CancelledAt == nil && !j.State.Terminal() && j.Spec.Deadline != nil && !w.now.Before(*j.Spec.Deadline) {
			q.finish(w, w.job(j.ID), contract.StateFailed, "task_deadline", "the task deadline elapsed")
		}
	}
}

func (q *Queue) holdsPipelineItem(w *txn, j *store.Job) bool {
	if !pipelineTask(j) {
		return false
	}
	for _, lease := range j.Pipeline.Attempts {
		a := q.attempts[store.AttemptID(lease.Replica)]
		if w != nil {
			a = w.attemptOr(store.AttemptID(lease.Replica))
		}
		if lease.DeletedAt == nil && a != nil && a.Live() {
			return true
		}
	}
	return false
}

// A resident that exhausts normal placement retries or fails its command
// reports one stage fault against the unfinished items it leaves behind.
func (q *Queue) failPipelineStage(w *txn, resident *store.Job) {
	parent := w.view(resident.Pipeline.Pipeline)
	if parent == nil || parent.State.Terminal() {
		return
	}
	for _, j := range q.jobs {
		if j.ID != resident.ID && pipelineResident(j) && residentStageKey(j) == residentStageKey(resident) &&
			pipelineServing(w.attemptOr(store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt}))) {
			return
		}
	}
	for _, id := range parent.Children {
		j := w.view(id)
		if j != nil && j.Pipeline.Index == resident.Pipeline.Index && !j.State.Terminal() && j.CancelledAt == nil && j.Pipeline.Prepared == nil {
			q.finish(w, w.job(id), contract.StateFailed, resident.Diagnostic, resident.Reason)
		}
	}
}
