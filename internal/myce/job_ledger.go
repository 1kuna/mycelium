package myce

import (
	"context"
	"fmt"
	"net/url"
	"reflect"
	"slices"
	"time"
)

// Ledger entries are immutable. The existing job record and its keyed replay
// answer own their lifetime; no independent store or cleanup authority exists.
type JobLedgerInfo struct {
	Complete  bool `json:"complete"`
	HighWater int  `json:"high_water"`
}

type JobLedgerEntry struct {
	Resize                     *JobResizeAudit     `json:"resize,omitempty"`
	Placement                  *PlacementDecision  `json:"placement,omitempty"`
	WorkLearning               *WorkLearningChange `json:"work_learning,omitempty"`
	Sequence                   int                 `json:"sequence"`
	At                         time.Time           `json:"at"`
	Attempt                    int                 `json:"attempt"`
	ExecutionID                string              `json:"execution_id"`
	ProcessID                  string              `json:"process_id,omitempty"`
	SupervisorPID              int                 `json:"supervisor_pid,omitempty"`
	SupervisorBirth            string              `json:"supervisor_birth,omitempty"`
	Machine                    string              `json:"machine"`
	Session                    string              `json:"session"`
	Kind                       string              `json:"kind"`
	Reason                     string              `json:"reason"`
	State                      string              `json:"state,omitempty"`
	Release                    string              `json:"release"`
	CustodyID                  string              `json:"custody_id,omitempty"`
	CustodyStart               *time.Time          `json:"custody_start,omitempty"`
	CustodyEnd                 *time.Time          `json:"custody_end,omitempty"`
	FileReleaseSelectionSHA256 string              `json:"file_release_selection_sha256,omitempty"`
}

type JobLedgerPage struct {
	JobID     string           `json:"job_id"`
	Complete  bool             `json:"complete"`
	HighWater int              `json:"high_water"`
	Next      int              `json:"next"`
	HasMore   bool             `json:"has_more"`
	Entries   []JobLedgerEntry `json:"entries"`
}

func (q *Queue) appendJobLedger(j *Job, e JobLedgerEntry) {
	if j != nil && q.s.Jobs[j.ID] == j {
		q.touchJob(j.ID)
	}
	if j.Ledger == nil {
		j.Ledger = &JobLedgerInfo{}
	} // Older history cannot be reconstructed.
	e.Sequence = len(j.LedgerEntries) + 1
	e.ExecutionID = fmt.Sprintf("%s/%d", j.ID, e.Attempt)
	e.At = q.clock.Now()
	if e.Release == "" {
		e.Release = "pending"
	}
	for _, c := range j.Copies {
		if c.Attempt == e.Attempt && c.Machine == e.Machine && c.Session == e.Session {
			if e.ProcessID == "" {
				e.ProcessID = c.ProcessID
			}
			if e.CustodyID == "" && c.ReleaseConfirmed {
				e.Release = "confirmed"
			}
		}
	}
	j.LedgerEntries = append(j.LedgerEntries, e)
	// Replace, never mutate: snapshots/undo may borrow this immutable metadata.
	complete := j.Ledger.Complete
	if e.Kind == "custody_released" && e.CustodyStart == nil {
		// A released reservation without a birth receipt may have forked a
		// supervisor that never reached a combined member gate.
		complete = false
	}
	j.Ledger = &JobLedgerInfo{Complete: complete, HighWater: e.Sequence}
}

// ledgerShowsLaunch reports any start, process or custody evidence for one
// exact execution.
func ledgerShowsLaunch(j *Job, r Result) bool {
	for _, e := range j.LedgerEntries {
		if e.Attempt == r.Attempt && e.Machine == r.Machine && e.Session == r.Session && (e.Kind == "started" || e.CustodyID != "" || e.ProcessID != "") {
			return true
		}
	}
	return false
}

// A keyed worker acknowledges an own-session key it does not hold with a bare
// release-only result (no outcome). With no launch evidence that attempt had no
// process generation to cover, so its late release must not make a closed
// ledger incomplete (#1021). Any outcome payload keeps the ordinary coverage rule.
func unheldNeverLaunched(j *Job, r Result) bool {
	return r.ReleaseOnly && !r.ReleasePending && !r.Success && !r.Interrupted && r.Error == "" && r.ExecutionCause == nil && !ledgerShowsLaunch(j, r)
}

func ledgerAttempt(j *Job, kind, reason string) JobLedgerEntry {
	return JobLedgerEntry{Attempt: j.Attempt, Machine: j.Machine, Session: j.Session, Kind: kind, Reason: reason, State: j.State}
}

// JobLedger copies only a bounded page under the lock. Encoding/network I/O is
// outside it. highWater == -1 begins a snapshot (including an empty snapshot).
func (q *Queue) JobLedger(id string, after, highWater, limit int, requestContexts ...context.Context) (JobLedgerPage, error) {
	requestCtx := requestContext(requestContexts)
	requestCtx, finishBudget, budgetErr := q.requestBudgets.projectionContext(requestCtx)
	if budgetErr != nil {
		return JobLedgerPage{}, budgetErr
	}
	defer finishBudget()
	if limit < 0 {
		return JobLedgerPage{}, &HTTPError{Status: 400, Code: "job_ledger_cursor_invalid", Message: "limit must be nonnegative"}
	}
	capacity, err := q.requestBudgets.pageLimit(requestCtx, reflect.TypeFor[JobLedgerEntry]())
	if err != nil {
		return JobLedgerPage{}, err
	}
	if limit == 0 {
		limit = capacity
	} else {
		limit = min(limit, capacity)
	}

	var source []JobLedgerEntry
	complete := false
	window := func(entries []JobLedgerEntry, info *JobLedgerInfo) error {
		n := len(entries)
		if highWater == -1 {
			highWater = n
		}
		if after < 0 || highWater < 0 || highWater > n || after > highWater || limit < 1 {
			return &HTTPError{Status: 400, Code: "job_ledger_cursor_invalid", Message: "require 0 <= after <= high_water and positive limit fitting queue capacity"}
		}
		source = entries[after : after+min(limit, highWater-after)]
		complete = info != nil && info.Complete
		return nil
	}
	// A settled job's ledger is read from its committed row, without q.mu.
	_, data, err := q.settledRow(requestCtx, id, false)
	if err != nil {
		return JobLedgerPage{}, err
	}
	if data != nil {
		info, entries, err := settledLedger(requestCtx, data)
		if err == nil {
			err = window(entries, info)
		}
		if err != nil {
			return JobLedgerPage{}, err
		}
	} else {
		unlock := requestReadLock(requestCtx, &q.mu)
		j := q.s.Jobs[id]
		if j == nil && q.records != nil {
			if r := q.s.Submissions[q.records.bindings[id]]; r != nil {
				j = r.Job
			}
		}
		if j == nil {
			unlock()
			return JobLedgerPage{}, &HTTPError{Status: 410, Code: "job_ledger_unavailable", Message: "job ledger is unknown or has expired under history retention"}
		}
		err := window(j.LedgerEntries, j.Ledger)
		unlock()
		if err != nil {
			return JobLedgerPage{}, err
		}
	}
	// Entries are immutable. Size pointed-to placement data and strings outside
	// the queue lock before allocating the page, preserving the next cursor.
	count := 0
	for i := range source {
		if err := chargeProjectionValue(requestCtx, source[i]); err != nil {
			if count == 0 {
				return JobLedgerPage{}, err
			}
			break
		}
		count++
	}
	end := after + count
	entries := make([]JobLedgerEntry, count)
	copy(entries, source[:count])
	// Timestamp pointers belong to immutable entries and are copied for callers.
	for i := range entries {
		if entries[i].Resize != nil {
			resize := *entries[i].Resize
			entries[i].Resize = &resize
		}
		if entries[i].WorkLearning != nil {
			change := *entries[i].WorkLearning
			entries[i].WorkLearning = &change
		}
		if entries[i].Placement != nil {
			p := *entries[i].Placement
			p.Devices = slices.Clone(p.Devices)
			p.LimitedBy = slices.Clone(p.LimitedBy)
			entries[i].Placement = &p
		}
		if entries[i].CustodyStart != nil {
			at := *entries[i].CustodyStart
			entries[i].CustodyStart = &at
		}
		if entries[i].CustodyEnd != nil {
			at := *entries[i].CustodyEnd
			entries[i].CustodyEnd = &at
		}
	}
	return JobLedgerPage{JobID: id, Complete: complete, HighWater: highWater, Next: end, HasMore: end < highWater, Entries: entries}, nil
}

func (c Client) JobLedger(ctx context.Context, id string, after, highWater, limit int) (JobLedgerPage, error) {
	var out JobLedgerPage
	query := url.Values{"after": {fmt.Sprint(after)}, "limit": {fmt.Sprint(limit)}}
	if highWater >= 0 {
		query.Set("high_water", fmt.Sprint(highWater))
	}
	err := c.Call(ctx, "GET", "/api/jobs/"+url.PathEscape(id)+"/ledger?"+query.Encode(), nil, &out)
	return out, err
}

// Native custody reports reuse the worker's durable execution identity and exact
// attempt fencing. Only cleanup can release historical custody; new generations
// require the current active attempt and host launch authorization.
type NativeCustodyReport struct {
	Execution
	Machine         string `json:"machine"`
	Session         string `json:"session"`
	ProcessID       string `json:"process_id"`
	SupervisorPID   int    `json:"supervisor_pid,omitempty"`
	SupervisorBirth string `json:"supervisor_birth,omitempty"`
	CustodyID       string `json:"custody_id"`
	Phase           string `json:"phase"` // reserved, started, released
}

const nativeLaunchProtocol = "native-launch-custody-v1"

// These fields ride on an exact attempt gate. The envelope owns the job,
// machine and session so reservation and authorization cannot disagree.
type nativeLaunchCustody struct {
	ProcessID       string `json:"process_id"`
	CustodyID       string `json:"custody_id"`
	Phase           string `json:"phase"`
	SupervisorPID   int    `json:"supervisor_pid,omitempty"`
	SupervisorBirth string `json:"supervisor_birth,omitempty"`
}

func (c nativeLaunchCustody) report(r Result) NativeCustodyReport {
	return NativeCustodyReport{Execution: r.Execution, Machine: r.Machine, Session: r.Session,
		ProcessID: c.ProcessID, CustodyID: c.CustodyID, Phase: c.Phase,
		SupervisorPID: c.SupervisorPID, SupervisorBirth: c.SupervisorBirth}
}

func (c nativeLaunchCustody) valid() bool {
	return c.report(Result{}).valid() &&
		(c.Phase == "reserved" && c.SupervisorPID == 0 && c.SupervisorBirth == "" ||
			c.Phase == "started" && c.SupervisorPID > 0 && c.SupervisorBirth != "")
}

func (r NativeCustodyReport) valid() bool {
	return r.CustodyID != "" && len(r.CustodyID) <= 128 && r.ProcessID != "" && len(r.ProcessID) <= 128 &&
		slices.Contains([]string{"reserved", "started", "released"}, r.Phase)
}

func invalidNativeCustody() error {
	return &HTTPError{Status: 400, Code: "native_custody_invalid", Message: "invalid native custody identity or phase"}
}

func (q *Queue) NativeCustody(r NativeCustodyReport, requestContexts ...context.Context) error {
	if !r.valid() {
		return invalidNativeCustody()
	}
	var refused error
	err := q.updateRequest(requestContext(requestContexts), func() error {
		j, err := q.current(Result{Execution: r.Execution, Machine: r.Machine, Session: r.Session})
		if err != nil {
			return err
		}
		old, err := nativeCustodyPrevious(j, r)
		if err != nil {
			return err
		}
		if r.Phase != "released" {
			q.maintainStartDeadlines()
			if j.State != "running" || cancelled(j) || j.ReleaseConfirmed {
				return ErrStale
			}
			if q.workerAwaitingLaunchCheckin(q.s.Machines[r.Machine], r.Session, true) {
				return sharedQueueControlRetry()
			}
			predicate := "host_launch"
			if q.assignedLaunchAllowed(q.s.Machines[r.Machine], r.Session, j) {
				predicate = q.startPlacementRejection(j)
			}
			if predicate != "" {
				q.recordStartRefusal(j, predicate)
				refused = ErrStale
				return nil
			}
			q.clearStartRefusal(j)
		}
		return q.recordNativeCustody(j, r, old)
	})

	if err != nil {
		return err
	}
	return refused
}

// Only the exact live generation can advance. Each combined gate calls
// this under the same queue transaction as its existing authorization.
func nativeCustodyPrevious(j *Job, r NativeCustodyReport) (*JobLedgerEntry, error) {
	var old *JobLedgerEntry
	for i := len(j.LedgerEntries) - 1; i >= 0; i-- {
		e := &j.LedgerEntries[i]
		if e.CustodyID == r.CustodyID {
			old = e
			break
		}
	}
	if old == nil {
		if r.Phase != "reserved" {
			return nil, ErrStale
		}
		return nil, nil
	}
	if old.Attempt != r.Attempt || old.Machine != r.Machine || old.Session != r.Session || old.ProcessID != r.ProcessID {
		return nil, ErrStale
	}
	if old.Kind != "custody_"+r.Phase && (r.Phase == "reserved" || old.Release == "confirmed") {
		return nil, ErrStale
	}
	return old, nil
}

func (q *Queue) recordNativeLaunchCustody(j *Job, c nativeLaunchCustody) error {
	// Maintenance may preserve an expired assignment while it awaits a
	// previously recorded refusal report. That hold grants no new exec.
	if q.startupPending(j) && expired(j.Spec.StartBy, q.clock.Now()) {
		return ErrStale
	}
	r := c.report(Result{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: j.Machine, Session: j.Session})
	old, err := nativeCustodyPrevious(j, r)
	if err != nil {
		return err
	}
	if r.Phase == "started" && old.Kind == "custody_started" &&
		(old.SupervisorPID != r.SupervisorPID || old.SupervisorBirth != r.SupervisorBirth) {
		return ErrStale
	}
	return q.recordNativeCustody(j, r, old)
}

func (q *Queue) recordNativeCustody(j *Job, r NativeCustodyReport, old *JobLedgerEntry) error {
	kind := "custody_" + r.Phase
	if old != nil && old.Kind == kind {
		return nil
	} // Replay still passes the caller's live launch fence.
	for i := range j.Copies {
		c := &j.Copies[i]
		if c.Attempt == r.Attempt && c.Machine == r.Machine && c.Session == r.Session {
			if c.ReleaseConfirmed || c.ProcessID != "" && c.ProcessID != r.ProcessID {
				return ErrStale
			}
			c.ProcessID = r.ProcessID
		}
	}
	e := ledgerAttempt(j, kind, "native_"+r.Phase)
	e.ProcessID, e.CustodyID = r.ProcessID, r.CustodyID
	e.SupervisorPID, e.SupervisorBirth = r.SupervisorPID, r.SupervisorBirth
	if old != nil {
		e.CustodyStart = old.CustodyStart
		if r.Phase == "released" {
			e.SupervisorPID, e.SupervisorBirth = old.SupervisorPID, old.SupervisorBirth
		}
	}
	at := q.clock.Now()
	if r.Phase == "started" {
		e.CustodyStart = &at
	}
	if r.Phase == "released" {
		e.Release = "confirmed"
		e.CustodyEnd = &at
		e.Reason = "native_group_verified_empty"
	}
	q.appendJobLedger(j, e)
	return nil
}

func (w Worker) reportNativeCustody(j Job, session, execution, custody, phase string, supervisors ...int) error {
	switch phase {
	case "reserved":
		defer w.launchTiming.within(launchReserve)()
	case "started":
		defer w.launchTiming.within(launchReport)()
	}
	report := NativeCustodyReport{Execution: Execution{ID: j.ID, Attempt: j.Attempt}, Machine: w.Machine.ID, Session: session, ProcessID: execution, CustodyID: custody, Phase: phase}
	if len(supervisors) > 0 {
		report.SupervisorPID = supervisors[0]
		birth, err := processBirth(supervisors[0])
		if err != nil {
			return err
		}
		report.SupervisorBirth = birth
	}
	var reply struct {
		OK        bool   `json:"ok"`
		StartGate string `json:"start_gate"`
	}
	_, err := w.controlHandshake("/api/workers/native-custody", report, &reply)
	if err != nil {
		return fmt.Errorf("%w: %w", errWorkerStartAuthorization, err)
	}
	if !reply.OK || reply.StartGate != startGateProtocol {
		return errWorkerStartAuthorization
	}
	return nil
}

// Older workers cannot provide native generation coverage. A queue execution ID
// is still known for every assignment; kernel/process identity requires custody.
func (q *Queue) checkLedgerNativeCoverage(j *Job) {
	for _, c := range j.Copies {
		if c.Attempt == j.Attempt && c.Machine == j.Machine && c.Session == j.Session && c.ProcessID != "" {
			return
		}
	}
	if j.Ledger != nil {
		q.touchJob(j.ID)
		j.Ledger = &JobLedgerInfo{Complete: false, HighWater: len(j.LedgerEntries)}
	}
}

// WorkLearningChange binds the exact accepted mutation, without duplicating the
// learning algorithm or publishing its worker payload. Stored in the job ledger
// in the same transaction as the observation and the accepted completion.
type WorkLearningChange struct {
	Key    ObservationKey `json:"key"`
	Before string         `json:"before"`
	After  string         `json:"after"`
}

func workMeasurementDigest(p WorkObservation) string {
	p.StaleReason = "" // Availability/identity labels are not persisted measurements.
	return identityHash(p)
}

func (q *Queue) recordWorkLearning(j *Job, old WorkObservation, exists bool, point WorkObservation) {
	before := ""
	if exists {
		before = workMeasurementDigest(old)
	}
	e := ledgerAttempt(j, "work_learning", "accepted_sample")
	e.WorkLearning = &WorkLearningChange{Key: point.Key, Before: before, After: workMeasurementDigest(point)}
	q.appendJobLedger(j, e)
}
