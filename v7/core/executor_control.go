package core

import (
	"bytes"
	"context"
	"encoding/hex"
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
	index    uint64
	jobs     map[int64]*liveJob
	byID     map[string]*liveJob
	attempts map[int64]store.PagedAttempt
	hosts    map[int64]*machine
	usage    map[int64]projectUse
	policy   contract.Policy
	keys     []string
	tiers    map[string]int
	doc      store.PolicyDoc
	history  planHistory
	learned  *learn.State
	obs      map[int64]contract.Observation
	estimate contract.Estimator
	staging  map[paged.Key]stagingControl
}

// These inputs depend on the job and its mounted files, not the clock or
// any worker report. Sharing them avoids walking a parent manifest for
// every piece on every plan pass.
type plannerInputs struct {
	keys   []string
	disk   contract.DiskNeeds
	setup  *contract.SetupDisk
	memory contract.WorkKey
}

func mountedInputs(j *store.Job) plannerInputs {
	var v contract.JobView
	setDisk(&v, j)
	return plannerInputs{inputKeys(j), v.PrivateDisk, v.SetupDisk, memoryWork(j)}
}

type stagingControl struct {
	version contract.WorkerVersion
	page    contract.StagingPage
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
			columnOf(key, store.Policies) || columnOf(key, store.Settings) ||
			columnOf(key, store.Observations)
	case paged.Worker:
		return key.Owner == workerSample || key.Owner == workerStaging
	default:
		return key == planKey
	}
}

func (e *executor) primePlanner(ctx context.Context, term uint64) error {
	return e.data.ReadDecision(ctx, func(v *paged.View) error {
		p := &plannerState{
			jobs: map[int64]*liveJob{}, attempts: map[int64]store.PagedAttempt{},
			hosts: map[int64]*machine{}, usage: map[int64]projectUse{},
			obs: map[int64]contract.Observation{}, staging: map[paged.Key]stagingControl{},
		}
		keys := map[paged.Key]bool{planKey: true, store.Column(store.Policies, 0, "data"): true, store.Column(store.Settings, 0, "data"): true}
		for _, table := range []string{store.Machines, store.Usage, store.Observations} {
			if err := planRows(v, table, func(_ *paged.View, row int64) error {
				keys[store.Column(table, row, "data")] = true
				return nil
			}); err != nil {
				return err
			}
		}
		for _, scan := range []func(*paged.View, paged.Key) (paged.Key, paged.Key, error){store.NextLiveJob, store.NextLiveAttempt} {
			for after := (paged.Key{}); ; {
				next, data, err := scan(v, after)
				if err == io.EOF {
					break
				}
				if err != nil {
					return err
				}
				after = next
				if data != (paged.Key{}) {
					keys[data] = true
				}
			}
		}
		first := paged.Key{Space: paged.Worker, Owner: workerStaging}
		for record, err := v.Seek(first); ; record, err = v.Next(record.Key) {
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			if record.Space != first.Space || record.Owner != first.Owner {
				break
			}
			keys[record.Key] = true
		}
		next, err := p.advance(v, slices.Collect(maps.Keys(keys)), term, true, nil)
		if err == nil {
			e.control.Store(next)
		}
		return err
	})
}

func (p *plannerState) advance(v *paged.View, keys []paged.Key, term uint64, opening bool, request *adminCommand) (*plannerState, error) {
	next := *p
	next.index = v.Root().Index
	jobs, attempts, hosts, usage := map[int64]bool{}, map[int64]bool{}, map[int64]bool{}, map[int64]bool{}
	samples := map[paged.Key]bool{}
	var policy, history, learned, obs, staging bool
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
		case columnOf(key, store.Usage):
			usage[store.RowNumber(key)] = true
		case columnOf(key, store.Policies):
			policy = true
		case columnOf(key, store.Settings):
			learned = true
		case key == planKey:
			history = true
		case columnOf(key, store.Observations):
			obs = true
			changedObservations = append(changedObservations, store.RowNumber(key))
		case key.Space == paged.Worker && key.Owner == workerStaging:
			if !staging {
				next.staging, staging = maps.Clone(p.staging), true
			}
			rec, err := v.Seek(key)
			if err == io.EOF || err == nil && rec.Key != key {
				delete(next.staging, key)
				continue
			}
			if err != nil {
				return nil, err
			}
			version := contract.WorkerVersion{Digest: hex.EncodeToString(rec.Digest[:]), Bytes: rec.Size}
			page, err := readStagingPage(v, version)
			if err != nil {
				return nil, err
			}
			next.staging[key] = stagingControl{version, page}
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
	if policy {
		var q Queue
		if err := readPolicy(v, &q); err != nil {
			return nil, err
		}
		next.policy, next.doc = q.policy, q.policyDoc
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
		next.estimate = learn.BuildCommitted(next.learned, rows)
	}
	if len(jobs) > 0 {
		next.jobs = maps.Clone(p.jobs)
		manifests := planManifests{}
		var mounted readManifest
		if request != nil {
			mounted = p.mountedManifests(v.Root().Sequence, request)
		}
		for row := range jobs {
			entry, err := readPlannerJob(v, row, p.jobs[row], manifests, mounted)
			if err != nil {
				return nil, err
			}
			if entry == nil {
				delete(next.jobs, row)
			} else {
				next.jobs[row] = entry
			}
		}
		next.byID = make(map[string]*liveJob, len(next.jobs))
		keys := map[string]bool{}
		next.tiers = map[string]int{}
		for _, entry := range next.jobs {
			next.byID[entry.job.ID] = entry
			j := entry.job
			for _, key := range entry.staging {
				keys[key] = true
				if needsInputs(j.State) {
					recordRecipeTier(next.tiers, key, contract.JobTier(j.Spec.Class, j.Priority))
				}
			}
		}
		next.keys = slices.Sorted(maps.Keys(keys))
	}
	if len(attempts) > 0 {
		next.attempts = maps.Clone(p.attempts)
		for row := range attempts {
			var a store.PagedAttempt
			key := store.Column(store.Attempts, row, "data")
			index := paged.Key{Space: paged.Attempt, Owner: key.Seq}
			rec, err := v.Seek(index)
			if err != nil && err != io.EOF {
				return nil, err
			}
			if rec.Key == index {
				key = index
			}
			err = readWorkerJSON(v, key, &a)
			if errors.Is(err, paged.ErrMissing) || err == nil && !a.Live() {
				delete(next.attempts, row)
				continue
			}
			if err != nil {
				return nil, err
			}
			if a.KeptRef != 0 {
				if err := restoreAttempt(v, &a, 3); err != nil {
					return nil, err
				}
			}
			next.attempts[row] = a
		}
	}
	if len(samples) > 0 {
		for row, m := range p.hosts {
			if samples[workerKey(workerSample, m.rec.ID)] {
				hosts[row] = true
			}
		}
	}
	if len(hosts) > 0 {
		next.hosts = maps.Clone(p.hosts)
		for row := range hosts {
			m := new(machine)
			err := readWorkerJSON(v, store.Column(store.Machines, row, "data"), &m.rec)
			if errors.Is(err, paged.ErrMissing) {
				delete(next.hosts, row)
				continue
			}
			if err != nil {
				return nil, err
			}
			if err := m.restoreSample(v, term, true); err != nil {
				return nil, err
			}
			if m.round == 0 {
				if prior := p.hosts[row]; prior != nil && prior.rec.Session == m.rec.Session {
					m.round = prior.round
				} else if opening {
					if err := restoreMachineRound(v, m); err != nil {
						return nil, err
					}
				}
			}
			next.hosts[row] = m
		}
	}
	if len(usage) > 0 {
		next.usage = maps.Clone(p.usage)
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
	var control pagedJob
	err = readWorkerJSON(v, key, &control)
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
		entry.job = j
		if j.PagedFileBytes != prior.job.PagedFileBytes || j.PagedCheckpointBytes != prior.job.PagedCheckpointBytes ||
			!reflect.DeepEqual(j.Dependency, prior.job.Dependency) || !reflect.DeepEqual(j.Checkpoint, prior.job.Checkpoint) {
			entry.inputs = mountedInputs(&j.Job)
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
	if j.SpecRef != 0 {
		j.Spec.Files, err = manifests.files(v, j)
		if err != nil {
			return nil, err
		}
	}
	j.MemoryRecipe = memoryRecipe(j.Spec)
	if j.Parent == "" {
		j.WorkRecipe = siblingRecipe(j.Spec)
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
	q.compile(j.ID, j.Spec)
	var mappings []string
	if j.Spec.After != nil {
		// Both seed conversion and submission write mapping ordinals
		// in the canonical order of destination names.
		mappings = slices.Sorted(maps.Keys(j.Spec.After.Outputs))
	}
	var renewInputs []contract.FileRef
	if j.SpecRef != 0 {
		// Spec.Files already contains the effective overlay, and archive
		// members do not get individual queue-store retention.
		renewInputs = refs(j.Spec.Files)
		for _, name := range slices.Sorted(maps.Keys(j.Spec.SharedInputs)) {
			in := j.Spec.SharedInputs[name]
			if in.NAS == "" && in.SHA256 != "" {
				renewInputs = append(renewInputs, contract.FileRef{SHA256: in.SHA256, SizeBytes: in.SizeBytes})
			}
		}
	}
	return &liveJob{
		job: j, variants: q.variants[j.ID], refusal: q.specRefusals[j.ID],
		staging: stagingKeys(q.variants), mappings: mappings, extension: extension,
		inputs: mountedInputs(&j.Job), renewInputs: renewInputs, original: original,
	}, nil
}

func (p *plannerState) image(q *Queue) *planExecution {
	image := &planExecution{rows: make(map[string]*pagedJob, len(p.jobs)), grants: make(map[string]store.PagedAttempt, len(p.attempts))}
	q.policy, q.policyDoc = p.policy, p.doc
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
		if j.PlannedStops > 0 && j.Attempt > 0 {
			if a := q.attempts[store.AttemptID(contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})]; a != nil {
				j.YieldTo = yieldedTo(a)
			}
		}
		image.rows[j.ID], q.jobs[j.ID] = &j, &j.Job
		q.variants[j.ID] = entry.variants
		if entry.refusal != nil {
			q.specRefusals[j.ID] = entry.refusal
		}
	}
	q.estimator = p.estimate
	return image
}

func (p *plannerState) stagingPage(version contract.WorkerVersion) (contract.StagingPage, error) {
	entry, ok := p.staging[workerKey(workerStaging, version.Digest)]
	if !ok || entry.version != version {
		return contract.StagingPage{}, paged.ErrCorrupt
	}
	return entry.page, nil
}

func (p *plannerState) stagingSize(root contract.WorkerVersion, key string) (uint64, error) {
	return lookupStaging(root, key, p.stagingPage)
}
