package myce

import (
	"container/heap"
	"reflect"
	"slices"
	"time"
)

// Set only by test builds; the product path has no full-diff checker.
var auditQueueRecords func(*Queue) func() error

// s.Jobs holds resident jobs (residentJob). A settled job's committed row
// joins a transaction through retainedJob and leaves memory after the commit
// (evictSettled). Mutations enter through touchJob/touchSubmission; insertions
// use putJob/putSubmission.
// Touch before the first nested mutation so both rollback and the durable dirty
// set own the original decision. Derived diagnostics use their view journals.
// This is an in-memory index, rebuilt from the same SQLite records on startup.
type queueRecords struct {
	healthCount               int
	healthChanged             map[int]bool
	catalogUndo               map[string]catalogPrevious
	machines                  map[string]*Machine
	staleness                 map[string]string
	catalogCounts             [4]int
	machineCount              int
	removed                   map[string]*Job
	loadErr                   error           // A settled row this transaction could not read.
	stopEvents                map[string]*Job // Includes legacy terminal stop receipts.
	live                      map[string]*Job
	bindings                  map[string]string // retained job ID -> submission digest
	jobs                      map[string]*Job   // transaction undo; nil means absent before insertion
	submissions               map[string]*submissionRecord
	history                   recordDeadlines
	logs                      recordDeadlines
	logsDone                  map[string]bool
	files                     recordDeadlines
	jobCount, submissionCount int
	updating                  bool
	editingInputClaims        bool
	inputClaims               map[string]struct{}
	after                     map[string][]string        // Job ID -> the parents its after: bindings name.
	dependents                map[string]map[string]bool // Parent ID -> retained jobs naming it in after:.
	fanOutParent              map[string]string          // Fan-out child ID -> a parent whose record lists it.
	timers                    recordDeadlines            // Each live job's next clock fence (queue_timers.go).
}

type recordDeadline struct {
	id string
	at time.Time
}
type deadlineHeap []recordDeadline

func (h deadlineHeap) Len() int           { return len(h) }
func (h deadlineHeap) Less(i, j int) bool { return h[i].at.Before(h[j].at) }
func (h deadlineHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *deadlineHeap) Push(v any)        { *h = append(*h, v.(recordDeadline)) }
func (h *deadlineHeap) Pop() any          { a := *h; v := a[len(a)-1]; *h = a[:len(a)-1]; return v }

type recordDeadlines struct {
	heap      deadlineHeap
	scheduled map[string]time.Time
}

func (d *recordDeadlines) set(id string, at time.Time) {
	if d.scheduled == nil {
		d.scheduled = map[string]time.Time{}
	}
	if d.scheduled[id] == at {
		return
	}
	if at.IsZero() {
		delete(d.scheduled, id)
		return
	}
	d.scheduled[id] = at
	heap.Push(&d.heap, recordDeadline{id, at})
}
func (d *recordDeadlines) due(now time.Time) []string {
	// Reuse the existing reclamation budget so equal-expiry producer waves do
	// not monopolize the queue lock. Exact key lookups expire their own record.
	return d.dueN(now, fileReclaimBatch)
}
func (d *recordDeadlines) dueN(now time.Time, limit int) []string {
	var ids []string
	for len(d.heap) > 0 && !d.heap[0].at.After(now) && (limit < 0 || len(ids) < limit) {
		v := heap.Pop(&d.heap).(recordDeadline)
		if d.scheduled[v.id] == v.at {
			delete(d.scheduled, v.id)
			ids = append(ids, v.id)
		}
	}
	return ids
}

func mutableJob(j *Job) bool {
	return checkpointMirrorsPending(j) || !terminal(j.State) || attemptReleasePending(j)
}

// residentJob stays in memory: live work, and a settled job that still owes
// work or feeds placement. That is a job a host release, preparation plan or
// reservation names, a stop a worker has not confirmed, an undelivered
// completion webhook, or a qualification check that check-ins read.
func residentJob(j *Job, held map[string]bool) bool {
	return mutableJob(j) || held[j.ID] || workerStopEventJob(j) || webhookUndelivered(j) || j.Spec.ExtensionCheck != nil
}

func (q *Queue) heldJobs() map[string]bool {
	held := map[string]bool{}
	for _, r := range q.s.HostReleases {
		held[r.Job] = true
	}
	for _, p := range q.s.PreparationPlans {
		held[p.Demand] = true
	}
	for _, r := range q.s.Reservations {
		held[r.Job] = true
	}
	return held
}

// liveJobIDs is the root's startup list, written in the commit that changes it.
func (q *Queue) liveJobIDs() []string {
	held := q.heldJobs()
	ids := []string{}
	for id, j := range q.s.Jobs {
		if residentJob(j, held) {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// evictSettled drops committed jobs that no longer need memory. Their rows
// answer later reads and transactions. Runs between transactions only.
func (q *Queue) evictSettled() {
	q.loadedSettled = nil
	held := q.heldJobs()
	for id, j := range q.s.Jobs {
		if _, committed := q.persisted["jobs/"+id]; !committed || residentJob(j, held) {
			continue // An uncommitted import stays until a commit writes it.
		}
		delete(q.s.Jobs, id)
		delete(q.persisted, "jobs/"+id)
		if q.records != nil {
			q.records.jobCount--
			delete(q.records.live, id)
			if r := q.s.Submissions[q.records.bindings[id]]; r != nil && r.Job == j {
				r.Job = nil
			}
		}
	}
}

// deletedJob reports a job this transaction removed. A settled job it touched
// without loading was never in memory, and its row stays.
func (q *Queue) deletedJob(id string) bool {
	old, touched := q.records.jobs[id]
	return touched && q.s.Jobs[id] == nil && (old != nil || q.loadedSettled[id])
}

// loadSettledJob brings a settled job's committed row into this transaction
// with one primary-key read of the local database. evictSettled drops it
// after the commit unless it became resident again.
func (q *Queue) loadSettledJob(id string) *Job {
	if q.db == nil || id == "" || q.records.loadErr != nil {
		return nil
	}
	data, j, err := readCommittedJob(q.db, id) // The writer connection is idle during a turn.
	if err != nil {
		q.records.loadErr = err
		return nil
	}
	if j == nil {
		return nil
	}
	q.s.Jobs[id] = j
	if q.persisted != nil {
		q.persisted["jobs/"+id] = data
	}
	if q.loadedSettled == nil {
		q.loadedSettled = map[string]bool{}
	}
	q.loadedSettled[id] = true
	q.records.jobCount++
	if r := q.s.Submissions[q.records.bindings[id]]; r != nil && r.JobID == id && r.Job == nil {
		r.Job = j
	}
	return j
}

func (q *Queue) indexJob(id string, j *Job) {
	q.indexDependency(id, j)
	q.indexFanOut(id, j)
	q.records.timers.set(id, q.jobDue(j))
	if j != nil && workerStopEventJob(j) {
		if q.records.stopEvents == nil {
			q.records.stopEvents = make(map[string]*Job)
		}
		q.records.stopEvents[id] = j
	} else {
		delete(q.records.stopEvents, id)
	}
	if j == nil {
		delete(q.records.live, id)
		q.records.files.set(id, time.Time{})
		q.records.history.set(id, time.Time{})
		q.records.logs.set(id, time.Time{})
		delete(q.records.logsDone, id)
		return
	}
	if mutableJob(j) {
		q.records.live[id] = j
	} else {
		delete(q.records.live, id)
	}
	q.records.files.set(id, q.fileExpiryDeadline(j))
	var history time.Time
	if terminal(j.State) && !mutableJob(j) {
		ended := q.clock.Now()
		if j.FinishedAt != nil {
			ended = *j.FinishedAt
		}
		// pruneJobHistory rechecks every blocker when the record comes due.
		history = ended.Add(jobRecordRetention)
	}
	q.records.history.set(id, history)
	q.indexJobLogExpiry(id, j)
}

func (q *Queue) indexJobLogExpiry(id string, j *Job) {
	var logs time.Time
	if q.logRetention > 0 && !q.records.logsDone[id] && !mutableJob(j) {
		ended := q.clock.Now()
		if j.FinishedAt != nil {
			ended = *j.FinishedAt
		}
		logs = ended.Add(q.logRetention)
	}
	q.records.logs.set(id, logs)
}

// indexDependency counts after: references so expiry keeps every parent a
// retained job names, without scanning history.
func (q *Queue) indexDependency(id string, j *Job) {
	if q.records.after == nil {
		q.records.after, q.records.dependents = map[string][]string{}, map[string]map[string]bool{}
	}
	var parents []string
	if j != nil {
		parents = dependencyParents(j.Spec)
	}
	old, had := q.records.after[id]
	if had && slices.Equal(old, parents) {
		return
	}
	for _, parent := range old {
		if delete(q.records.dependents[parent], id); len(q.records.dependents[parent]) == 0 {
			delete(q.records.dependents, parent)
		}
	}
	delete(q.records.after, id)
	if len(parents) > 0 {
		q.records.after[id] = parents
		for _, parent := range parents {
			if q.records.dependents[parent] == nil {
				q.records.dependents[parent] = map[string]bool{}
			}
			q.records.dependents[parent][id] = true
		}
	}
}

// indexFanOut finds a child's parent without scanning history. Children are
// only appended, and readers confirm the parent still lists the child.
func (q *Queue) indexFanOut(id string, j *Job) {
	if j == nil || j.FanOut == nil {
		return
	}
	if q.records.fanOutParent == nil {
		q.records.fanOutParent = map[string]string{}
	}
	for _, child := range j.FanOut.Children {
		q.records.fanOutParent[child] = id
	}
}
func (q *Queue) indexSubmission(id string, r *submissionRecord) {
	if r != nil && r.JobID != "" {
		q.records.bindings[r.JobID] = id
	}
}
func (q *Queue) rebuildRecords() {
	settled := q.records
	q.records = &queueRecords{logsDone: map[string]bool{}, removed: map[string]*Job{}, live: map[string]*Job{}, bindings: map[string]string{}, jobCount: len(q.s.Jobs), submissionCount: len(q.s.Submissions)}
	if settled != nil {
		// Settled jobs left memory but keep their deadlines and relations.
		q.records.history, q.records.logs, q.records.logsDone, q.records.files = settled.history, settled.logs, settled.logsDone, settled.files
		q.records.after, q.records.dependents, q.records.fanOutParent = settled.after, settled.dependents, settled.fanOutParent
	}
	for id, j := range q.s.Jobs {
		q.indexJob(id, j)
	}
	q.records.catalogCounts = q.catalogCounts()
	q.records.machineCount = len(q.s.Machines)
	for id, r := range q.s.Submissions {
		if j := q.s.Jobs[r.JobID]; j != nil {
			r.Job = j
		}
		q.indexSubmission(id, r)
		if q.s.Jobs[r.JobID] == nil && r.Job != nil {
			q.indexFanOut(r.JobID, r.Job)
			if mutableJob(r.Job) {
				q.records.removed[r.JobID] = r.Job
			}
		}
	}
}
func (q *Queue) liveJobs() map[string]*Job {
	if q.observationLive != nil {
		return q.observationLive
	}
	if q.records == nil || !q.records.updating {
		return q.s.Jobs
	}
	return q.records.live
}

// touchJob journals a job before its first change in this transaction. A
// settled job's committed row is loaded first (loadSettledJob).
func (q *Queue) touchJob(id string) *Job {
	q.enqueueMaintenance(id, false)
	j := q.s.Jobs[id]
	if j == nil && q.records != nil && q.records.updating {
		j = q.loadSettledJob(id)
	}
	if q.records != nil && q.records.updating {
		if _, ok := q.records.jobs[id]; !ok {
			var old *Job
			if j != nil {
				v := cloneJob(j)
				v.planningMemoryIdentity = j.planningMemoryIdentity
				v.planningMemoryConfiguration = j.planningMemoryConfiguration
				old = &v
			}
			q.records.jobs[id] = old
			// Jobs and their retained answers alias the same mutable object.
			// Journal both before exposing either pointer.
			if key := q.records.bindings[id]; key != "" {
				q.touchSubmission(key)
			}
		}
	}
	return j
}
func (q *Queue) putJob(id string, j *Job) {
	if q.s.Jobs[id] == nil && j.Attempt == 0 {
		j.Ledger = &JobLedgerInfo{Complete: true}
		j.LedgerEntries = nil
	}
	q.touchJob(id)
	if q.s.Jobs[id] == nil && q.records != nil {
		q.records.jobCount++
	}
	q.s.Jobs[id] = j
	q.maintenanceJob(j)
	if q.records != nil {
		q.records.live[id] = j // Finish transitions retire at commit.
		if record := q.s.Submissions[q.records.bindings[id]]; record != nil && record.Kind == submissionBinding {
			record.Job, record.RemovedAt = j, nil
		}
	}
}
func (q *Queue) deleteJob(id string) {
	j := q.s.Jobs[id]
	q.maintenanceRemoved(j)
	q.touchJob(id)
	if j != nil && q.records != nil {
		q.records.jobCount--
		if record := q.s.Submissions[q.records.bindings[id]]; record != nil && record.Kind == submissionBinding {
			if !record.FileCustodyPruned {
				record.Job = j
			}
			if record.RemovedAt == nil {
				removed := q.clock.Now()
				record.RemovedAt = &removed
			}
		}
	}
	delete(q.s.Jobs, id)
	if q.records != nil {
		delete(q.records.live, id)
	}
}
func (q *Queue) touchSubmission(id string) *submissionRecord {
	r := q.s.Submissions[id]
	if q.records != nil && q.records.updating {
		if _, ok := q.records.submissions[id]; !ok {
			var old *submissionRecord
			if r != nil {
				copy := *r // Metadata timestamps are replaced, never mutated in place.
				copy.Job = nil
				old = &copy
			}
			// Install the entry before touchJob: the two undo paths journal each
			// other. A live job and its keyed answer share one owned snapshot,
			// avoiding a second deep copy on every control transaction.
			q.records.submissions[id] = old
			if r != nil {
				live := q.s.Jobs[r.JobID]
				if live != nil {
					q.touchJob(r.JobID)
				}
				if live != nil && r.Job == live {
					old.Job = q.records.jobs[r.JobID]
				} else if r.Job != nil {
					copy := cloneJob(r.Job)
					old.Job = &copy
				}
			}
		}
	}
	return r
}
func (q *Queue) putSubmission(id string, r *submissionRecord) {
	q.touchSubmission(id)
	if q.s.Submissions == nil {
		q.s.Submissions = map[string]*submissionRecord{}
	}
	if q.s.Submissions[id] == nil && q.records != nil {
		q.records.submissionCount++
	}
	q.s.Submissions[id] = r
	if q.records != nil && r.JobID != "" {
		q.records.bindings[r.JobID] = id
	}
}

func (q *Queue) catalogCounts() [4]int {
	return [4]int{len(q.s.Extensions), len(q.s.WorkObservations), len(q.s.StorageObservations), len(q.s.ExternalMemory)}
}
func (q *Queue) beginRecords() (recordUndo, error) {
	imported := q.records != nil && (q.records.jobCount != len(q.s.Jobs) || q.records.submissionCount != len(q.s.Submissions))
	catalogImport := q.records != nil && q.records.catalogCounts != q.catalogCounts()
	machineImport := q.records != nil && q.records.machineCount != len(q.s.Machines)
	if q.records == nil || imported {
		q.rebuildRecords()
	}
	base := queueBase(q.s, false)
	// Input claims are replaced on edit, so rollback can borrow the map.
	inputClaims := base.FileInputClaims
	base.FileInputClaims = nil
	old := copyObservationValue(reflect.ValueOf(base)).Interface().(state)
	old.FileInputClaims = inputClaims
	q.records.healthChanged = map[int]bool{}
	q.records.updating = true
	q.records.jobs = map[string]*Job{}
	q.records.submissions = map[string]*submissionRecord{}
	q.records.catalogUndo = map[string]catalogPrevious{}
	q.records.machines = map[string]*Machine{}
	q.records.staleness = map[string]string{}
	if imported {
		for id := range q.s.Jobs {
			q.touchJob(id)
		}
		for id := range q.s.Submissions {
			q.touchSubmission(id)
		}
	}
	if catalogImport {
		for id := range q.s.Extensions {
			q.touchCatalog("extensions/" + id)
		}
		for id := range q.s.WorkObservations {
			q.touchCatalog("work_observations/" + id)
		}
		for id := range q.s.StorageObservations {
			q.touchCatalog("storage_observations/" + id)
		}
		for id := range q.s.ExternalMemory {
			q.touchCatalog("external_memory/" + id)
		}
	}
	if machineImport {
		for id := range q.s.Machines {
			q.touchMachine(id)
		}
	}
	for id := range q.records.removed {
		q.touchSubmission(q.records.bindings[id])
	}
	catalogs := state{Extensions: q.s.Extensions, WorkObservations: q.s.WorkObservations, StorageObservations: q.s.StorageObservations, ExternalMemory: q.s.ExternalMemory}
	return recordUndo{base: old, catalogs: catalogs, machines: q.s.Machines, health: q.s.Health.Events,
		inputClaimsJSON: q.fileInputClaimsJSON}, nil
}
func (q *Queue) rollbackRecords(old recordUndo) {
	jobs, submissions := q.s.Jobs, q.s.Submissions
	base := old.base
	base.Extensions, base.WorkObservations, base.StorageObservations = old.catalogs.Extensions, old.catalogs.WorkObservations, old.catalogs.StorageObservations
	base.ExternalMemory = old.catalogs.ExternalMemory
	base.Health.Events = old.health
	base.Jobs, base.Submissions = jobs, submissions
	q.s = base
	q.fileInputClaimsJSON = old.inputClaimsJSON
	q.s.Machines = old.machines
	for id, m := range q.records.machines {
		if m == nil {
			delete(q.s.Machines, id)
		} else {
			q.s.Machines[id] = m
		}
	}
	q.restoreCatalogs()

	for id, j := range q.records.jobs {
		if j == nil {
			delete(jobs, id)
		} else {
			jobs[id] = j
		}
	}
	for id, r := range q.records.submissions {
		current := submissions[id]
		if current != nil && current.JobID != "" {
			delete(q.records.bindings, current.JobID)
			delete(q.records.removed, current.JobID)
		}
		if r == nil {
			delete(submissions, id)
		} else {
			submissions[id] = r
		}
	}
	for id, reason := range q.records.staleness {
		if _, durable := q.records.catalogUndo["work_observations/"+id]; durable {
			continue
		}
		if p, ok := q.s.WorkObservations[id]; ok {
			p.StaleReason = reason
			q.s.WorkObservations[id] = p
		}
	}

	q.records.jobCount, q.records.submissionCount = len(q.s.Jobs), len(q.s.Submissions)
	q.commitRecords()
	q.refreshHostMemory()
}
func (q *Queue) commitRecords() {
	q.records.healthCount = len(q.s.Health.Events)
	q.records.healthChanged = nil
	q.indexTouchedRecords()
	q.records.catalogUndo = nil
	q.records.machines, q.records.staleness = nil, nil
	q.records.updating = false
	q.records.editingInputClaims = false
	q.records.inputClaims = nil
	q.records.jobs = nil
	q.records.submissions = nil
}

// Re-derive the indexes of the rows the open journal touched, keeping the
// journal open. A grouped writer member calls it after it applies, so later
// members read bindings, dependents and live jobs as committed.
func (q *Queue) indexTouchedRecords() {
	q.records.catalogCounts = q.catalogCounts()
	q.records.machineCount = len(q.s.Machines)
	for id := range q.records.jobs {
		if j := q.s.Jobs[id]; j != nil || q.deletedJob(id) {
			q.indexJob(id, j)
		}
	}
	for id, old := range q.records.submissions {
		r := q.s.Submissions[id]
		if r != nil {
			if j := q.s.Jobs[r.JobID]; j != nil {
				r.Job = j
			}
		}
		if old != nil && old.JobID != "" && (r == nil || r.JobID != old.JobID) {
			delete(q.records.bindings, old.JobID)
			delete(q.records.removed, old.JobID)
		}
		q.indexSubmission(id, r)
		if r != nil && r.JobID != "" {
			delete(q.records.removed, r.JobID)
			if q.s.Jobs[r.JobID] == nil && r.Job != nil && mutableJob(r.Job) {
				q.records.removed[r.JobID] = r.Job
			}
		}
	}
}
