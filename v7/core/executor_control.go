package core

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/store"
)

// plannerState is the decoded control projection of a committed root.
// Entries are immutable. A decision builds its working maps from this
// projection, and publication installs a successor from the sealed edits.
type plannerState struct {
	index            uint64
	term             uint64
	replan           bool // new demand or freed capacity since the last committed plan
	hasQueued        bool
	jobs             map[int64]*liveJob
	byID             map[string]*liveJob
	attempts         map[int64]store.PagedAttempt
	hosts            map[int64]*machine
	usage            map[int64]projectUse
	approvals        []contract.ParityApproval
	policy           contract.Policy
	keys             []string
	tiers            map[string]int
	doc              store.PolicyDoc
	history          planHistory
	learned          *learn.State
	obs              map[int64]contract.Observation
	estimate         contract.Estimator
	runs             []contract.Observation // what estimate learned from, in row order
	observationCount int
	staging          stagingPages
	ordered          []contract.WorkerSession // workers this publication gave a new order
}

// These inputs depend on the job and its mounted files, not the clock or
// any worker report. Sharing them avoids walking a parent manifest for
// every piece on every plan pass.
type plannerInputs struct {
	keys  []string
	disk  contract.DiskNeeds
	setup *contract.SetupDisk
}

func mountedInputs(j *store.Job) plannerInputs {
	var v contract.JobView
	setDisk(&v, j)
	return plannerInputs{inputKeys(j), v.PrivateDisk, v.SetupDisk}
}

type projectUse struct {
	project string
	use     store.Use
}

func columnOf(key paged.Key, table string) bool {
	column := store.Column(table, 0, "data")
	return key.Space == column.Space && key.Owner == column.Owner && key.Ordinal == column.Ordinal
}

func controlChange(key paged.Key) bool {
	if retentionChange(key) {
		return true
	}
	switch key.Space {
	case paged.Column:
		return columnOf(key, store.Machines) || columnOf(key, store.Usage) ||
			columnOf(key, store.Policies) || columnOf(key, store.Parity) || columnOf(key, store.Settings) ||
			columnOf(key, store.Observations)
	case paged.Worker:
		return key.Owner == workerSample || key.Owner == workerStaging
	default:
		return key == planKey
	}
}

func (e *executor) planner() *plannerState {
	state, _ := e.data.CurrentProjection().(*plannerState)
	return state
}

func loadPlanner(v *paged.View, term uint64) (*plannerState, error) {
	return loadPlannerBase(v, term, nil)
}

func loadPlannerBase(v *paged.View, term uint64, cold *livePass) (*plannerState, error) {
	p := &plannerState{}
	keys := []paged.Key{planKey, store.Column(store.Policies, 0, "data")}
	tables := []string{store.Machines, store.Usage}
	if cold == nil {
		tables = append(tables, store.Observations)
		keys = append(keys, store.Column(store.Settings, 0, "data"))
	}
	for _, table := range tables {
		if err := planRows(v, table, func(_ *paged.View, row int64) error {
			keys = append(keys, store.Column(table, row, "data"))
			return nil
		}); err != nil {
			return nil, err
		}
	}
	scans := []func(*paged.View, paged.Key) (paged.Key, paged.Key, error){store.NextLiveAttempt, store.NextLiveJob}
	if cold != nil {
		prior, same, err := cold.unchanged(v)
		if err != nil {
			return nil, err
		}
		if same {
			p.jobs = prior
			scans = scans[:1]
			// The job ranges do not cover custody. Refresh the projected
			// yield for jobs whose most recent attempt can supply it.
			for row, entry := range prior {
				if entry.job.PlannedStops > 0 && entry.job.Attempt > 0 {
					keys = append(keys, store.Column(store.Jobs, row, "data"))
				}
			}
		}
	}
	for _, scan := range scans {
		for after := (paged.Key{}); ; {
			next, data, err := scan(v, after)
			if err == io.EOF {
				break
			}
			if err != nil {
				return nil, err
			}
			after = next
			if data != (paged.Key{}) {
				keys = append(keys, data)
			}
		}
	}
	state, err := p.update(v, keys, term, true, nil, cold)
	if err == nil && cold != nil {
		cold.finish(state.jobs)
	}
	return state, err
}

func (p *plannerState) advance(v *paged.View, keys []paged.Key, term uint64, opening bool, request *adminCommand) (*plannerState, error) {
	if p.term != term {
		return nil, paged.ErrBase
	}
	return p.update(v, keys, term, opening, request, nil)
}

func (p *plannerState) update(v *paged.View, keys []paged.Key, term uint64, opening bool, request *adminCommand, cold *livePass) (*plannerState, error) {
	next := *p
	next.index, next.term, next.ordered = v.Root().Index, term, nil
	jobs, attempts, hosts, usage := map[int64]bool{}, map[int64]bool{}, map[int64]bool{}, map[int64]bool{}
	samples := map[paged.Key]bool{}
	var policy, history, learned, obs, approvals bool
	priorStaging := p.staging
	var reloadStaging bool
	var changedObservations []int64
	for _, key := range keys {
		switch {
		case columnOf(key, store.Jobs), key.Space == paged.JobSpec && key.Seq == 1 && key.Ordinal == 0:
			jobs[liveJobRow(key)] = true
		case columnOf(key, store.Attempts):
			attempts[store.RowNumber(key)] = true
		case key.Space == paged.Attempt && key.Seq == 0 && key.Ordinal == 0:
			key.Seq = key.Owner
			attempts[store.RowNumber(key)] = true
		case columnOf(key, store.Machines):
			hosts[store.RowNumber(key)] = true
		case key.Space == paged.Worker && key.Owner == workerSample:
			samples[key] = true
		case key.Space == paged.Worker && key.Owner == workerStaging:
			if _, retained := priorStaging[key]; retained {
				reloadStaging, priorStaging = true, nil
			}
		case columnOf(key, store.Usage):
			usage[store.RowNumber(key)] = true
		case columnOf(key, store.Parity):
			approvals = true
		case columnOf(key, store.Policies):
			policy = true
		case columnOf(key, store.Settings):
			learned = true
		case key == planKey:
			history = true
		case columnOf(key, store.Observations):
			obs = true
			changedObservations = append(changedObservations, store.RowNumber(key))
		}
	}
	if history && request != nil && request.op == command.Plan {
		next.history = request.planning.historyState
	} else if history {
		var err error
		next.history, err = readPlan(v, term)
		if err != nil {
			return nil, err
		}
	}
	if approvals || p.index == 0 {
		var err error
		next.approvals, err = readApprovals(v)
		if err != nil {
			return nil, err
		}
		next.replan = true
	}
	if policy {
		var q Queue
		if err := readPolicy(v, &q); err != nil {
			return nil, err
		}
		next.policy, next.doc, next.replan = q.policy, q.policyDoc, true
	}
	if learned {
		var state learn.State
		if _, err := pagedRow(v, store.Settings, learnedSetting, &state); err != nil {
			return nil, err
		}
		next.learned = &state
	}
	if obs {
		next.obs = maps.Clone(p.obs)
		if next.obs == nil {
			next.obs = map[int64]contract.Observation{}
		}
		for _, row := range changedObservations {
			o, err := readObservationRow(v, v, row, opening)
			if errors.Is(err, paged.ErrMissing) {
				delete(next.obs, row)
				continue
			}
			if err != nil {
				return nil, err
			}
			next.obs[row] = o
		}
	}
	if obs || learned {
		rows := make([]contract.Observation, 0, len(next.obs))
		for _, row := range slices.Sorted(maps.Keys(next.obs)) {
			rows = append(rows, next.obs[row])
		}
		next.estimate, next.runs = learn.BuildCommitted(next.learned, rows), rows
		next.observationCount = int(next.learned.Folded) + len(next.obs)
	}
	if len(attempts) > 0 {
		next.attempts = make(map[int64]store.PagedAttempt, len(p.attempts)+len(attempts))
		maps.Copy(next.attempts, p.attempts)
		for row := range attempts {
			a, err := attemptRow(v, row)
			if err != nil && !errors.Is(err, paged.ErrMissing) {
				return nil, err
			}
			if errors.Is(err, paged.ErrMissing) {
				a = p.attempts[row]
			}
			if entry := p.byID[a.Ref.Job]; entry != nil && entry.job.Attempt == a.Ref.Attempt && entry.job.PlannedStops > 0 {
				jobs[entry.row] = true
			}
			if errors.Is(err, paged.ErrMissing) || !a.Live() {
				if _, held := p.attempts[row]; held {
					next.replan = true
				}
				delete(next.attempts, row)
				continue
			}
			if a.KeptRef != 0 {
				if err := restoreAttempt(v, &a, 3); err != nil {
					return nil, err
				}
			}
			if old, held := p.attempts[row]; held {
				// A start returns a setup permit. An exit can free compute
				// before the result and release arrive.
				if old.StartedAt == nil && a.StartedAt != nil ||
					old.Phase != contract.PhaseExited && a.Phase == contract.PhaseExited {
					next.replan = true
				}
			}
			prior := p.attempts[row]
			if newOrder(&prior.Attempt, &a.Attempt) {
				next.ordered = append(next.ordered, contract.WorkerSession{Machine: a.Machine, Session: a.Session})
			}
			next.attempts[row] = a
		}
	}
	if len(jobs) > 0 {
		next.jobs = make(map[int64]*liveJob, len(p.jobs)+len(jobs))
		maps.Copy(next.jobs, p.jobs)
		manifests := planManifests{}
		var mounted readManifest
		if request != nil {
			mounted = p.mountedManifests(v.Root().Sequence, request)
		}
		for _, row := range slices.Sorted(maps.Keys(jobs)) {
			prior := p.jobs[row]
			if cold != nil {
				prior = cold.get(row)
			}
			entry, err := readPlannerJob(v, row, prior, manifests, mounted)
			if err != nil {
				return nil, err
			}
			if entry == nil {
				delete(next.jobs, row)
			} else {
				entry, err = entry.withYield(v)
				if err != nil {
					return nil, err
				}
				next.jobs[row] = entry
				if entry.job.State == contract.StateQueued && (prior == nil || prior.job.State != contract.StateQueued ||
					dependencyReady(&entry.job.Job) && !dependencyReady(&prior.job.Job)) {
					next.replan = true
				}
			}
		}
	}
	if len(jobs) > 0 || cold != nil {
		next.hasQueued = false
		next.byID = make(map[string]*liveJob, len(next.jobs))
		keys := map[string]bool{}
		next.tiers = map[string]int{}
		for _, entry := range next.jobs {
			next.byID[entry.job.ID] = entry
			j := entry.job
			if j.State == contract.StateQueued && len(j.Children) == 0 {
				next.hasQueued = true
			}
			for _, key := range entry.staging {
				keys[key] = true
				if needsInputs(j.State) {
					recordRecipeTier(next.tiers, key, contract.BuildTier(j.Spec.ReplicaSpare, j.Spec.Class, j.Priority))
				}
			}
		}
		next.keys = slices.Sorted(maps.Keys(keys))
		reloadStaging = reloadStaging || !slices.Equal(next.keys, p.keys)
	}
	if len(samples) > 0 {
		for row, m := range p.hosts {
			if samples[workerKey(workerSample, m.rec.ID)] {
				hosts[row] = true
			}
		}
	}
	var incoming *custodyBase
	if request != nil && request.op == command.Checkin {
		incoming = request.custodyBase
	}
	if len(hosts) > 0 {
		next.hosts = make(map[int64]*machine, len(p.hosts)+len(hosts))
		maps.Copy(next.hosts, p.hosts)
		for row := range hosts {
			m := new(machine)
			err := readWorkerJSON(v, store.Column(store.Machines, row, "data"), &m.rec)
			if errors.Is(err, paged.ErrMissing) {
				reloadStaging = reloadStaging || stagingVersion(p.hosts[row]).Digest != ""
				delete(next.hosts, row)
				continue
			}
			if err != nil {
				return nil, err
			}
			if err := m.restoreSampleFrom(v, term, true, incoming); err != nil {
				return nil, err
			}
			if m.round == 0 {
				if prior := p.hosts[row]; prior != nil && prior.rec.Session == m.rec.Session {
					m.round = prior.round
				} else if opening && cold == nil {
					if err := restoreMachineRound(v, m); err != nil {
						return nil, err
					}
				}
			}
			reloadStaging = reloadStaging || stagingVersion(m) != stagingVersion(p.hosts[row])
			if prior := p.hosts[row]; prior != nil && ((prior.preparing && !m.preparing || len(contract.ActiveBuilds(prior.environments)) > len(contract.ActiveBuilds(m.environments))) || prior.setupPermits < m.setupPermits) {
				next.replan = true
			}
			next.hosts[row] = m
		}
	}
	if len(usage) > 0 {
		next.usage = make(map[int64]projectUse, len(p.usage)+len(usage))
		maps.Copy(next.usage, p.usage)
		for row := range usage {
			var u projectUse
			err := readWorkerJSON(v, store.Column(store.Usage, row, "data"), &u.use)
			if errors.Is(err, paged.ErrMissing) {
				delete(next.usage, row)
				continue
			}
			if err != nil {
				return nil, err
			}
			var project bytes.Buffer
			if err := v.Copy(store.Column(store.Usage, row, "id"), &project); err != nil {
				return nil, err
			}
			u.project = project.String()
			next.usage[row] = u
		}
	}
	if cold == nil && reloadStaging {
		if err := next.loadStaging(v, priorStaging); err != nil {
			return nil, err
		}
	}
	// Clear the hint in the same publication as the plan. A later commit
	// can request another pass even before the tick returns.
	if !next.hasQueued || request != nil && request.op == command.Plan {
		next.replan = false
	}
	return &next, nil
}

// Existing mounts are immutable. New mounts come from the files selected
// by the cascade or from the verified checkpoint command.
func (p *plannerState) mountedManifests(sequence uint64, request *adminCommand) readManifest {
	files := make(map[paged.Key]contract.FileManifest)
	for _, entry := range p.jobs {
		j := entry.job
		if j.CheckpointRef != 0 && j.Checkpoint != nil {
			files[paged.Key{Space: paged.Checkpoint, Owner: j.CheckpointRef}] = j.Checkpoint.Files
		}
		if j.DependencyRef != 0 && j.Dependency != nil {
			files[paged.Key{Space: paged.Dependency, Owner: j.DependencyRef}] = j.Dependency.Files
		}
	}
	if checkpoint, ok := request.value.(contract.CheckpointPublication); ok {
		files[paged.Key{Space: paged.Checkpoint, Owner: sequence}] = checkpoint.Checkpoint.Files
	}
	for ref, manifest := range request.dependencies {
		files[paged.Key{Space: paged.Dependency, Owner: ref}] = manifest
	}
	return func(key paged.Key) (contract.FileManifest, error) {
		manifest, ok := files[key]
		if !ok {
			return nil, fmt.Errorf("mount %v absent from control state and decision: %w", key, paged.ErrCorrupt)
		}
		return manifest, nil
	}
}

func readPlannerJob(v *paged.View, row int64, prior *liveJob, manifests planManifests, mounted readManifest) (*liveJob, error) {
	key, err := store.LiveJobData(v, row)
	if err != nil {
		return nil, err
	}
	digest, err := store.DataDigest(v, key)
	if errors.Is(err, paged.ErrMissing) || err == io.EOF {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if prior != nil && prior.digest == digest {
		return prior, nil
	}
	var control pagedJob
	err = readJSON(v, key, &control)
	if errors.Is(err, paged.ErrMissing) || err == nil && control.State.Terminal() {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if prior != nil && control.SpecRef != 0 && control.ID == prior.job.ID && control.SpecRef == prior.job.SpecRef &&
		control.ManifestOwner() == prior.job.ManifestOwner() && control.PieceNumber == prior.job.PieceNumber {
		if prior.original != nil {
			(*store.PagedJob)(&control).Restore(*prior.original)
		}
		control.Spec, control.MemoryRecipe, control.WorkRecipe = prior.job.Spec, prior.job.MemoryRecipe, prior.job.WorkRecipe
		j, err := restoreJobDetails(v, &control, true, prior.job, mounted)
		if err != nil {
			return nil, err
		}
		entry := *prior
		entry.job, entry.digest = j, digest
		if j.PagedFileBytes != prior.job.PagedFileBytes || j.PagedCheckpointBytes != prior.job.PagedCheckpointBytes ||
			!reflect.DeepEqual(j.Dependency, prior.job.Dependency) || !reflect.DeepEqual(j.Checkpoint, prior.job.Checkpoint) {
			entry.inputs, entry.memory = mountedInputs(&j.Job), memoryWork(&j.Job)
		}
		return &entry, nil
	}
	var original *store.Job
	j, err := expandJobSource(v, &control, true, &original)
	if err != nil {
		return nil, err
	}
	j, err = restoreJobDetails(v, j, true, nil, mounted)
	if err != nil {
		return nil, err
	}
	base, err := manifests.mount(v, j)
	if err != nil {
		return nil, err
	}
	if j.Parent == "" {
		j.WorkRecipe = j.Spec.SiblingRecipe()
	}
	var extension *contract.Extension
	q := queueImage(Config{Variants: environment.Variants})
	if j.Spec.ExtensionDigest != "" {
		extension, err = demandExtension(v, j.Spec.ExtensionDigest)
		if err != nil {
			return nil, err
		}
		q.exts[j.Spec.ExtensionDigest] = *extension
	}
	if !pipelineTask(&j.Job) && len(j.PipelineTasks) == 0 {
		q.compile(j.ID, j.Spec)
	}
	var mappings []string
	if j.Spec.After != nil {
		// Both seed conversion and submission write mapping ordinals
		// in the canonical order of destination names.
		mappings = slices.Sorted(maps.Keys(j.Spec.After.Outputs))
	}
	return &liveJob{
		row: row, digest: digest, job: j, variants: q.variants[j.ID], refusal: q.specRefusals[j.ID],
		staging: stagingKeys(q.variants), mappings: mappings, extension: extension,
		inputs: base.inputsFor(j), memory: memoryWork(&j.Job), original: original,
	}, nil
}

// A released attempt can still fence the scarce host for the job it yielded to, and
// knows where it meant its work to carry on.
func (entry *liveJob) withYield(v *paged.View) (*liveJob, error) {
	j := entry.job
	if j.PlannedStops == 0 && j.Checkpoint == nil || j.Attempt == 0 {
		return entry, nil
	}
	a, ok, err := readCustodyAttempt(v, contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})
	if err != nil {
		return nil, err
	}
	var target, carry string
	if ok {
		target, carry = yieldedTo(&a.Attempt), carriesTo(&a.Attempt)
	}
	if target == j.YieldTo && carry == j.CarryTo {
		return entry, nil
	}
	job, clone := *j, *entry
	job.YieldTo, job.CarryTo, clone.job = target, carry, &job
	return &clone, nil
}

func (p *plannerState) image(q *Queue) *planExecution {
	image := &planExecution{rows: make(map[string]*pagedJob, len(p.jobs)), grants: make(map[string]store.PagedAttempt, len(p.attempts))}
	q.policy, q.policyDoc, q.approvals = p.policy, p.doc, p.approvals
	q.planInputs = p.byID
	for _, project := range p.usage {
		q.usage[project.project] = project.use
	}
	for _, m := range p.hosts {
		host := *m
		host.buildStaging = maps.Clone(m.buildStaging)
		q.machines[host.rec.ID] = &host
	}
	for _, a := range p.attempts {
		id := store.AttemptID(a.Ref)
		image.grants[id] = a
		q.attempts[id] = &a.Attempt
	}
	for _, entry := range p.jobs {
		if entry.extension != nil {
			q.exts[entry.job.Spec.ExtensionDigest] = *entry.extension
		}
		j := *entry.job
		image.rows[j.ID], q.jobs[j.ID] = &j, &j.Job
		q.useCompiled(entry)
	}
	q.estimator = p.estimate
	return image
}

func (q *Queue) useCompiled(entry *liveJob) {
	j := entry.job
	if q.legacyPlacement && entry.extension != nil && (j.Spec.Needs.MinCPUCores != 0 ||
		j.Spec.Needs.MinHostMemoryGB != 0 || j.Spec.Needs.MinDeviceMemoryGB != 0 || j.Spec.Disk != nil) {
		q.compile(j.ID, j.Spec)
		return
	}
	q.variants[j.ID] = entry.variants
	if entry.refusal != nil {
		q.specRefusals[j.ID] = entry.refusal
	}
}
