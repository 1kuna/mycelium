package core

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"sync/atomic"
	"time"

	"mycelium/v7/contract"
	environment "mycelium/v7/env"
	"mycelium/v7/internal/command"
	"mycelium/v7/internal/paged"
	"mycelium/v7/learn"
	"mycelium/v7/plan"
	"mycelium/v7/store"
)

var planKey = paged.Key{Space: paged.Configuration, Owner: 3}

type planHistory struct {
	Term         uint64
	Observations int
	Plan         contract.Plan
	Spells       []contract.CapacityMiss
	// These planner-only fields are omitted from the public Plan JSON.
	ReplicaReasons []replicaReason
	Replacements   []int
}

type replicaReason struct {
	Location contract.ReplicaLocation
	Reason   string
}

func (h *planHistory) remember(plan contract.Plan) {
	h.Plan = plan
	h.ReplicaReasons = nil
	h.Replacements = nil
	for loc, reason := range plan.ReplicaReasons {
		h.ReplicaReasons = append(h.ReplicaReasons, replicaReason{loc, reason})
	}
	slices.SortFunc(h.ReplicaReasons, func(a, b replicaReason) int {
		x, y := a.Location, b.Location
		return cmp.Or(cmp.Compare(x.Parent, y.Parent), cmp.Compare(x.Machine, y.Machine), cmp.Compare(x.Device, y.Device))
	})
	for i, stop := range plan.Stops {
		if stop.Replacement {
			h.Replacements = append(h.Replacements, i)
		}
	}
}

// The empty trigger and an immediate submission use the same immutable
// input. Only the former replaces the last published scheduling pass.
type planExecution struct {
	live                               *livePass // expanded live jobs shared across images
	finished                           *finishedJobs
	write                              *txn
	jobs, attempts, machines, projects []string
	rows                               map[string]*pagedJob
	grants                             map[string]store.PagedAttempt
	history                            string
	historyState                       planHistory
	workers                            []string
	plan                               contract.Plan
	refusal                            error
}

func readPlan(v *paged.View, term uint64) (planHistory, error) {
	var h planHistory
	err := readJSON(v, planKey, &h)
	if errors.Is(err, paged.ErrMissing) || err == nil && h.Term != term {
		return planHistory{Term: term}, nil
	}
	if err != nil {
		return h, err
	}
	if len(h.ReplicaReasons) > 0 {
		h.Plan.ReplicaReasons = make(map[contract.ReplicaLocation]string)
		for _, r := range h.ReplicaReasons {
			h.Plan.ReplicaReasons[r.Location] = r.Reason
		}
	}
	for _, i := range h.Replacements {
		if i < 0 || i >= len(h.Plan.Stops) {
			return h, paged.ErrCorrupt
		}
		h.Plan.Stops[i].Replacement = true
	}
	return h, nil
}

// Every logical read revisits the same pinned generation.
func (e *executor) preparePlan(v *paged.View, a *adminCommand, f command.Facts) error {
	q, p, h, err := e.planImage(v, f)
	if err != nil {
		return err
	}
	a.planning = p
	if a.op == command.Tick {
		return a.prepareTick(q, f)
	}
	if a.op == command.HealthPass {
		return e.prepareHealth(a, v, q, e.alerts, f)
	}
	if a.control == nil {
		observations, err := e.readObservations(v, q, true)
		if err != nil {
			return err
		}
		h.Observations = int(q.learned.Folded) + len(q.obs)
		q.estimator = observations.estimate(q)
		if err := materializeStaging(v, q, q.variants); err != nil {
			return err
		}
	} else {
		h.Observations = int(a.control.learned.Folded) + len(a.control.obs)
		if a.op == command.Plan {
			q.buildTiers = a.control.tiers
		}
		if err := applyStaging(q, a.control.keys, a.control.stagingSize); err != nil {
			return err
		}
	}
	if a.op == command.Replicas {
		if err := p.admit(v, q, a.value.(*submissionInput), f, a.control); err != nil {
			return err
		}
	} else {
		d := decision{queueView: queueView{Queue: q}, change: func(fn func(*txn) error) error {
			p.write, err = q.stage(func(w *txn) error { w.custody = &custodyEffects{seed: f.Seed}; return fn(w) })
			return err
		}}
		publish, err := d.stagePlan()
		if err != nil {
			return err
		}
		publish()
		h.remember(q.plan)
		h.Spells = nil
		p.workers = slices.Sorted(maps.Keys(q.machines))
		p.plan = q.plan
		for _, slot := range orderedSlots(q.capacitySpells) {
			h.Spells = append(h.Spells, slot.spell(q.capacitySpells[slot], q.plan.At))
		}
	}
	data, err := json.Marshal(h)
	if err != nil {
		return err
	}
	p.history, p.historyState = string(data), h
	if w := p.write; w != nil {
		for _, id := range slices.Sorted(maps.Keys(w.jobs)) {
			if p.rows[id] != nil {
				p.jobs = append(p.jobs, id)
			}
		}
		p.attempts = slices.Sorted(maps.Keys(w.attempts))
		p.machines = slices.Sorted(maps.Keys(w.machines))
		p.projects = slices.Sorted(maps.Keys(w.usage))
	}
	return nil
}

func planRows(v *paged.View, table string, fn func(*paged.View, int64) error) error {
	return planRowsAfter(v, table, paged.Key{}, fn)
}

func planRowsAfter(v *paged.View, table string, after paged.Key, fn func(*paged.View, int64) error) error {
	var fenced bool
	if table == store.Jobs {
		rows, err := store.ReadDetachingRows(v)
		if err != nil {
			return err
		}
		fenced = len(rows.Jobs) != 0
	}

	for {
		var row int64
		var more bool
		next := func(step *paged.View) error {
			var err error
			row, more, err = store.NextRow(step, table, after)
			return err
		}
		var err error
		if fenced {
			// A sparse fence can skip dozens of disjoint ranges. Each
			// seek releases its connection before the next one.
			err = next(v)
		} else {
			err = v.ReadStep(next)
		}
		if err != nil || !more {
			return err
		}
		// Release the single database connection before following any
		// references. The surrounding generation pin spans all those reads.
		after = store.AfterRow(table, row)
		if err := fn(v, row); err != nil {
			return err
		}
	}
}

func readPlanMachines(v *paged.View, machines map[string]*machine, term uint64) error {
	return planRows(v, store.Machines, func(pin *paged.View, n int64) error {
		m := new(machine)
		err := pin.ReadStep(func(step *paged.View) error {
			return readWorkerJSON(step, store.Column(store.Machines, n, "data"), &m.rec)
		})
		if err != nil {
			return err
		}
		if err := m.restoreSample(pin, term, true); err != nil {
			return err
		}
		machines[m.rec.ID] = m
		return nil
	})
}

func (p *planExecution) readGrants(v *paged.View, q *Queue) error {
	var after paged.Key
	for {
		next, data, err := store.NextLiveAttempt(v, after)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		after = next
		if data == (paged.Key{}) {
			continue
		}
		var a store.PagedAttempt
		if err := readWorkerJSON(v, data, &a); err != nil {
			return err
		}
		if a.KeptRef != 0 {
			if err := restoreAttempt(v, &a, 3); err != nil {
				return err
			}
		}
		id := store.AttemptID(a.Ref)
		p.grants[id] = a
		q.attempts[id] = &a.Attempt
	}
	return nil
}

// After custody migration, only appends and retention folds change the
// observation rows. Keep decoded recipes in row order. Publishing a fold
// updates the prefix before the next writer can use it.
type observationPrefix struct {
	index         uint64
	folded        int64
	after         paged.Key
	rows          []contract.Observation
	numbers       []int64
	learned       *learn.State
	learnedDigest [32]byte
	estimator     atomic.Pointer[contract.Estimator]
}

func (p *observationPrefix) estimate(q *Queue) contract.Estimator {
	if p == nil {
		return learn.BuildCommitted(q.learned, q.obs)
	}
	if prior := p.estimator.Load(); prior != nil {
		return *prior
	}
	value := learn.BuildCommitted(q.learned, q.obs)
	p.estimator.CompareAndSwap(nil, &value)
	return value
}

func (e *executor) readObservations(v *paged.View, q *Queue, loadHistorical bool) (*observationPrefix, error) {
	var cacheable bool
	if _, err := pagedRow(v, store.Settings, custodyModelVersion, &cacheable); err != nil {
		return nil, err
	}
	prior := e.observations.Load()
	key, err := store.PagedData(v, store.Settings, learnedSetting)
	if err != nil && !errors.Is(err, paged.ErrMissing) {
		return nil, err
	}
	var digest [32]byte
	if err == nil {
		digest, err = store.DataDigest(v, key)
		if err != nil {
			return nil, err
		}
	}
	if prior != nil && prior.learned != nil && prior.learnedDigest == digest {
		q.learned = prior.learned
	} else {
		q.learned = new(learn.State)
		if key != (paged.Key{}) {
			if err := readJSON(v, key, q.learned); err != nil {
				return nil, err
			}
		}
	}
	var after paged.Key
	var numbers []int64
	valid := cacheable && prior != nil && prior.index <= v.Root().Index && prior.folded == q.learned.Folded
	if valid {
		q.obs, after, numbers = prior.rows, prior.after, prior.numbers
	}
	err = planRowsAfter(v, store.Observations, after, func(pin *paged.View, n int64) error {
		o, err := readObservationRow(v, pin, n, loadHistorical)
		if err != nil {
			return err
		}
		q.obs = append(q.obs, o)
		numbers = append(numbers, n)
		after = store.AfterRow(store.Observations, n)
		return nil
	})
	if err != nil || !cacheable {
		return nil, err
	}
	if valid && after == prior.after && q.learned == prior.learned {
		return prior, nil
	}
	next := &observationPrefix{
		index: v.Root().Index, folded: q.learned.Folded, after: after,
		rows: slices.Clip(q.obs), numbers: slices.Clip(numbers),
		learned: q.learned, learnedDigest: digest,
	}
	if prior == nil || v.Root().Index >= prior.index {
		e.observations.CompareAndSwap(prior, next)
	}
	return next, nil
}

// Advance even when some deleted rows were beyond the cached prefix. The
// next read resumes from the last retained cached row, so a subsequently
// reused tail ordinal is read anew.
func (e *executor) foldObservationPrefix(binding paged.Binding, removed []int64) {
	if len(removed) == 0 {
		return
	}
	for {
		prior := e.observations.Load()
		if prior == nil || prior.index > binding.Base.Index {
			return
		}
		next := &observationPrefix{
			index: binding.Next.Index, folded: prior.folded + int64(len(removed)),
			rows:    make([]contract.Observation, 0, len(prior.rows)),
			numbers: make([]int64, 0, len(prior.numbers)),
		}
		i := 0
		for j, n := range prior.numbers {
			for i < len(removed) && removed[i] < n {
				i++
			}
			if i == len(removed) || n != removed[i] {
				next.rows = append(next.rows, prior.rows[j])
				next.numbers = append(next.numbers, n)
				next.after = store.AfterRow(store.Observations, n)
			}
		}
		next.rows, next.numbers = slices.Clip(next.rows), slices.Clip(next.numbers)
		if e.observations.CompareAndSwap(prior, next) {
			return
		}
	}
}

// readObservation decodes observation row n. Custody intentionally omitted
// immutable file dictionaries; recover their recipe identities from v,
// including jobs completed since the seed.
func readObservation(v, pin *paged.View, n int64) (contract.Observation, error) {
	return readObservationRow(v, pin, n, true)
}

func readObservationRow(v, pin *paged.View, n int64, loadHistorical bool) (contract.Observation, error) {
	var raw bytes.Buffer
	if err := pin.ReadStep(func(step *paged.View) error { return step.Copy(store.Column(store.Observations, n, "data"), &raw) }); err != nil {
		return contract.Observation{}, err
	}
	var o pagedObservation
	if err := json.Unmarshal(raw.Bytes(), &o); err != nil {
		return contract.Observation{}, err
	}
	legacyRecipe := o.Job != "" && (!isWorkRecipe(o.Work) || o.MemoryWork == "" && len(o.Peaks) > 0)
	if legacyRecipe && !loadHistorical {
		return contract.Observation{}, fmt.Errorf("observation %d has no committed recipe: %w", n, paged.ErrCorrupt)
	}
	if o.GrantRef != 0 || legacyRecipe {
		data, err := loadObservation(v, raw.Bytes())
		if err != nil && !errors.Is(err, paged.ErrMissing) {
			return contract.Observation{}, err
		}
		// A recipe missing from a committed view never returns, so the
		// prefix stays cacheable without it.
		if !errors.Is(err, paged.ErrMissing) {
			if err := json.Unmarshal(data, &o.Observation); err != nil {
				return contract.Observation{}, err
			}
		}
	}
	return o.Observation, nil
}

func (p *planExecution) image(v *paged.View, q *Queue, f command.Facts) error {
	if err := readPolicy(v, q); err != nil {
		return err
	}
	if err := readPlanMachines(v, q.machines, f.Term); err != nil {
		return err
	}
	if err := p.readGrants(v, q); err != nil {
		return err
	}
	previous, match, err := p.live.unchanged(v)
	if err != nil {
		return err
	}
	if match {
		for _, cached := range previous {
			j := *cached.job
			if err := p.include(v, q, &j, cached, true); err != nil {
				return err
			}
		}
		return nil
	}
	var after paged.Key
	manifests := planManifests{}
	// A replacement may reuse any expired tail row. Only an exact index
	// can stand in for the pinned generation's live lookup.
	var rows []int64
	indexed := false
	if p.finished != nil {
		indexed, _ = p.finished.at(v.Root().Index, func(st *finishedState) error {
			rows = slices.Sorted(maps.Keys(st.live))
			return nil
		})
	}
	for {
		var data paged.Key
		if indexed {
			if len(rows) == 0 {
				break
			}
			row := rows[0]
			rows = rows[1:]
			var err error
			if data, err = store.LiveJobData(v, row); err != nil {
				return err
			}
		} else {
			next, key, err := store.NextLiveJob(v, after)
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			after, data = next, key
			if data == (paged.Key{}) {
				continue
			}
		}
		digest, err := store.DataDigest(v, data)
		if err != nil {
			return err
		}
		number := liveJobRow(data)
		cached := p.live.get(number)
		hit := cached != nil && cached.digest == digest
		var j *pagedJob
		if hit {
			if indexed && cached.job.State.Terminal() {
				continue
			}
			c := *cached.job
			j = &c
		} else {
			var row pagedJob
			if err := readJSON(v, data, &row); err != nil {
				return err
			}
			if indexed && row.State.Terminal() {
				// A row the index still holds live finished without an event.
				continue
			}
			if j, err = expandJob(v, &row, true); err != nil {
				return err
			}
			// A custody edit can change a family control row without
			// changing the manifest or compiled placement inputs.
			if row.SpecRef != 0 && cached != nil && cached.job.ID == row.ID && cached.job.SpecRef == row.SpecRef &&
				cached.job.ManifestOwner() == row.ManifestOwner() && cached.job.PieceNumber == row.PieceNumber {
				j.Spec = cached.job.Spec
				j.MemoryRecipe, j.WorkRecipe = cached.job.MemoryRecipe, cached.job.WorkRecipe
				hit = true
			} else if err := manifests.mount(v, j); err != nil {
				return err
			}
			if hit {
				c := *j
				cached = &liveJob{digest: digest, job: &c, variants: cached.variants, refusal: cached.refusal}
			} else {
				if j.Parent == "" {
					j.WorkRecipe = siblingRecipe(j.Spec)
				}
				c := *j
				cached = &liveJob{digest: digest, job: &c}
			}
		}
		p.live.keep(number, cached)
		if err := p.include(v, q, j, cached, hit); err != nil {
			return err
		}
	}
	p.live.finish()
	return nil
}

func (p *planExecution) include(v *paged.View, q *Queue, j *pagedJob, cached *liveJob, hit bool) error {
	if j.PlannedStops > 0 && j.Attempt > 0 {
		a, ok, err := readCustodyAttempt(v, contract.AttemptRef{Job: j.ID, Attempt: j.Attempt})
		if err != nil {
			return err
		}
		if ok {
			j.YieldTo = yieldedTo(&a.Attempt)
		}
	}
	if digest := j.Spec.ExtensionDigest; digest != "" && q.exts[digest].Digest == "" {
		ext, err := p.live.extension(v, digest)
		if err != nil {
			return err
		}
		q.exts[digest] = *ext
	}
	if _, ok := q.usage[j.Spec.Project]; !ok {
		var use store.Use
		if _, err := readWorkerRow(v, store.Usage, j.Spec.Project, &use); err != nil {
			return err
		}
		q.usage[j.Spec.Project] = use
	}
	p.rows[j.ID] = j
	q.jobs[j.ID] = &j.Job
	if hit {
		q.variants[j.ID] = cached.variants
		delete(q.specRefusals, j.ID)
		if cached.refusal != nil {
			q.specRefusals[j.ID] = cached.refusal
		}
	} else {
		q.compile(j.ID, j.Spec)
		cached.variants, cached.refusal = q.variants[j.ID], q.specRefusals[j.ID]
	}
	return nil
}

// Read the common manifest once per family. Most pieces share it
// unchanged. Only allocate an overlay for pieces with overrides.
type planManifests map[uint64]*planManifest

type planManifest struct {
	files  contract.FileManifest
	source uint64
	spec   contract.Spec
	recipe contract.WorkKey
}

func (cache planManifests) mount(v *paged.View, j *pagedJob) error {
	var base *planManifest
	if j.SpecRef != 0 {
		files, shared, err := cache.load(v, j)
		if err != nil {
			return err
		}
		j.Spec.Files, base = files, shared
	}
	if base == nil {
		j.MemoryRecipe = memoryRecipe(j.Spec)
		return nil
	}
	// The source and the unchanged base manifest are immutable. Compare
	// the expanded spec without its files, since piece arguments can differ.
	spec := j.Spec
	spec.Files = nil
	if j.SpecRef != base.source || !reflect.DeepEqual(spec, base.spec) {
		base.source, base.spec, base.recipe = j.SpecRef, spec, memoryRecipe(j.Spec)
	}
	j.MemoryRecipe = base.recipe
	return nil
}

func (cache planManifests) files(v *paged.View, j *pagedJob) (contract.FileManifest, error) {
	files, _, err := cache.load(v, j)
	return files, err
}

func (cache planManifests) load(v *paged.View, j *pagedJob) (contract.FileManifest, *planManifest, error) {
	owner := j.ManifestOwner()
	base := cache[owner]
	if base == nil {
		base = &planManifest{files: contract.FileManifest{}}
		if err := planFiles(v, owner, 0, func(f store.ManifestFile) { base.files[f.Name] = f.Ref }); err != nil {
			return nil, nil, err
		}
		cache[owner] = base
	}
	files := base.files
	copied := false
	overlay := func(piece uint64, prefix string) error {
		return planFiles(v, owner, piece, func(f store.ManifestFile) {
			if !copied {
				files = maps.Clone(files)
				copied = true
			}
			files[prefix+f.Name] = f.Ref
		})
	}
	if j.PieceNumber != 0 {
		if err := overlay(j.PieceNumber, ""); err != nil {
			return nil, nil, err
		}
	} else if j.Spec.FanOut != nil {
		for i, piece := range j.Spec.FanOut.Pieces {
			if err := overlay(uint64(i+1), piecePrefix+piece.Key+"/"); err != nil {
				return nil, nil, err
			}
		}
	}
	if copied {
		base = nil
	}
	return files, base, nil
}

func planFiles(v *paged.View, owner, piece uint64, visit func(store.ManifestFile)) error {
	it := fileCursor{key: paged.Key{Space: paged.Manifest, Owner: owner, Seq: piece}}
	for {
		if err := v.ReadStep(it.advance); err != nil {
			return err
		}
		if !it.valid {
			return nil
		}
		visit(it.file)
	}
}

func (p *planExecution) admit(v *paged.View, q *Queue, input *submissionInput, f command.Facts, control *plannerState) error {
	spec := input.spec
	if err := validateReplicas(spec, input.preflight); err != nil {
		p.refusal = err
		return nil
	}
	if input.count != 0 {
		spec.Files = contract.FileManifest{}
		for i := uint64(1); i <= input.count; i++ {
			err := v.ReadStep(func(step *paged.View) error {
				name, ref, err := input.file(step, i)
				if err == nil {
					spec.Files[name] = ref
				}
				return err
			})
			if err != nil {
				return err
			}
		}
	}
	spec.SharedInputs = maps.Clone(spec.SharedInputs)
	for name, shared := range spec.SharedInputs {
		if len(shared.Manifest) == 0 {
			continue
		}
		var group uint64
		for marker := range shared.Manifest {
			if _, err := fmt.Sscanf(marker, "\x00%d", &group); err != nil {
				return paged.ErrCorrupt
			}
		}
		var raw bytes.Buffer
		if err := input.writeDictionary(v.Context(), &raw, group); err != nil {
			return err
		}
		shared.Manifest = nil
		if err := json.Unmarshal(raw.Bytes(), &shared.Manifest); err != nil {
			return err
		}
		spec.SharedInputs[name] = shared
	}
	variants, err := q.cfg.Variants(spec, input.extension)
	if err != nil {
		p.refusal = err
		return nil
	}
	replicaVariants := map[string][]contract.Variant{"": variants}
	if control == nil {
		if err := materializeStaging(v, q, replicaVariants); err != nil {
			return err
		}
	} else if err := applyStaging(q, stagingKeys(replicaVariants), control.stagingSize); err != nil {
		return err
	}
	id := func(n int) string { return derivedID(f.Seed, "job", uint64(n)) }
	jobs := prepareJobsWithIDs(spec, input.fp, "", id)
	p.write, p.refusal = q.stage(func(w *txn) error {
		w.custody = &custodyEffects{seed: f.Seed}
		q.createJobs(w, jobs)
		return q.grantReplicas(w, jobs, variants)
	})
	return nil
}

// Resume one typed edit at a time. New replica children are inserted by
// the submission executor so each has exactly one revision and ledger row.
func (p *planExecution) apply(t *store.PagedTx, c *paged.Cursor, f command.Facts) (bool, error) {
	if p.refusal != nil {
		return false, p.refusal
	}
	n := int(c.After.Ordinal)
	w := p.write
	if n == 0 {
		done, err := t.Batch().Compose(c, planKey, paged.Part{Text: p.history})
		if done {
			c.After.Ordinal++
		}
		return false, err
	}
	n--
	c.After.Ordinal++
	if n < len(p.workers) {
		id := p.workers[n]
		plan := contract.Plan{Prewarm: map[string]*contract.EnvironmentRecipe{id: p.plan.Prewarm[id]}, Tools: p.plan.Tools}
		demand, ok := p.plan.PrewarmDemand[id]
		if ok {
			plan.PrewarmDemand = map[string]contract.PrewarmDemand{id: demand}
		}
		// The lead marks where openings stop constraining this worker's build.
		for _, head := range p.plan.Ranked {
			if p.plan.Openings[head] != nil || len(p.plan.Openings) > 0 && ok && head == demand.Lead {
				plan.Ranked = append(plan.Ranked, head)
			}
		}
		if need, ok := p.plan.DiskNeed[id]; ok {
			plan.DiskNeed = map[string]uint64{id: need}
		}
		return false, putJSON(t.Batch(), workerKey(workerPlan, id), planHistory{Term: f.Term, Plan: plan})
	}
	n -= len(p.workers)
	if w == nil {
		c.After = paged.Key{}
		return true, nil
	}
	if n < len(p.jobs) {
		id := p.jobs[n]
		row := *p.rows[id]
		row.Job = *w.jobs[id]
		row.WorkerUpdated = true
		if row.SpecRef != 0 {
			row.Spec = store.ControlSpec(row.Spec)
		}
		if row.ProjectRef != 0 {
			row.Spec.Project = ""
		}
		if row.TargetRef != 0 {
			row.Notify = ""
		}
		if row.DependencyRef != 0 && row.Dependency != nil {
			d := *row.Dependency
			d.Files = nil
			row.Dependency = &d
		}
		if row.CheckpointRef != 0 && row.Checkpoint != nil {
			cp := *row.Checkpoint
			cp.Files = nil
			row.Checkpoint = &cp
		}
		a := w.attemptOr(store.AttemptID(contract.AttemptRef{Job: id, Attempt: row.Attempt}))
		if row.SpecRef >= 1<<63 {
			if _, err := t.StageJob((*store.PagedJob)(&row)); err != nil {
				return false, err
			}
		}
		step := jobStep{jobProgress: &jobProgress{Events: uint64(n)}, tx: t, v: t.Batch().View(), now: w.now, f: f, c: c}
		return false, step.persist(row, w.before[id], w.notes[id], a, 0)
	}
	n -= len(p.jobs)
	if n < len(p.attempts) {
		id := p.attempts[n]
		a, existing := p.grants[id]
		a.Attempt = *w.attempts[id]
		if !existing {
			j := w.jobOr(a.Ref.Job)
			a.WorkRecipe = workRecipe(j, w.jobOr(j.Parent))
			a.MemoryWork = memoryWork(j)
		}
		return false, putRestoredAttempt(t, &a)
	}
	n -= len(p.attempts)
	if n < len(p.machines) {
		id := p.machines[n]
		return false, writeRow(t, store.Machines, id, w.machines[id])
	}
	n -= len(p.machines)
	if n < len(p.projects) {
		id := p.projects[n]
		return false, writeRow(t, store.Usage, id, w.usage[id])
	}
	n -= len(p.projects)
	if n < len(w.obs) {
		o := w.obs[n]
		return false, appendPaged(t, store.Observations, o, o.At.UnixNano())
	}
	n -= len(w.obs)
	if n < len(w.custody.Misses) {
		m := w.custody.Misses[n]
		return false, appendPaged(t, store.CapacityMisses, m, m.At.UnixNano())
	}
	n -= len(w.custody.Misses)
	if n < len(w.custody.Logs) {
		log := w.custody.Logs[n]
		return false, appendPaged(t, store.Logs, log, log.Job, log.At.UnixNano())
	}
	n -= len(w.custody.Logs)
	if n < len(w.see) {
		step := jobStep{tx: t, v: t.Batch().View(), now: w.now, f: f}
		return false, step.see(w.see[n])
	}
	c.After = paged.Key{}
	return true, nil
}

func newPlanQueue(f command.Facts) *Queue {
	q := queueImage(Config{Clock: contract.NewFakeClock(time.Unix(0, f.Clock).UTC()), Variants: environment.Variants, Planner: plan.New(), Learn: learn.Build, FileRetention: DefaultFileRetention})
	q.openedAt = time.Unix(0, f.OpenedAt).UTC()
	return q
}

func loadPlanHistory(q *Queue, h planHistory) {
	q.plan = h.Plan
	q.capacitySpells = map[projectSlot]time.Time{}
	for _, spell := range h.Spells {
		q.capacitySpells[projectSlot{capacitySlot{spell.Machine, spell.Slot}, spell.Project}] = spell.Since
	}
}

func controlPlanImage(state *plannerState, f command.Facts) (*Queue, *planExecution, planHistory) {
	q := newPlanQueue(f)
	p, h := state.image(q), state.history
	loadPlanHistory(q, h)
	return q, p, h
}

func (e *executor) planImage(v *paged.View, f command.Facts) (*Queue, *planExecution, planHistory, error) {
	if control, _ := v.Projection().(*plannerState); control != nil {
		q, p, h := controlPlanImage(control, f)
		return q, p, h, nil
	}
	q := newPlanQueue(f)
	p := &planExecution{live: e.live.pass(v.Root().Index), finished: &e.finished, rows: map[string]*pagedJob{}, grants: map[string]store.PagedAttempt{}}
	h, err := readPlan(v, f.Term)
	if err != nil {
		return nil, nil, h, err
	}
	if err := p.image(v, q, f); err != nil {
		return nil, nil, h, err
	}
	loadPlanHistory(q, h)
	return q, p, h, nil
}
