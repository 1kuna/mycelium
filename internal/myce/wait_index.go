package myce

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"time"
)

// WaitState is a scalar public observation, never an execution/diagnostic payload.
type WaitState struct {
	ID        string        `json:"id"`
	State     string        `json:"state"`
	Reason    string        `json:"reason,omitempty"`
	Revision  uint64        `json:"revision"`
	Spec      *WaitSpec     `json:"spec,omitempty"`
	StartedAt *time.Time    `json:"started_at,omitempty"`
	Finding   *JobFinding   `json:"finding,omitempty"`
	Stall     *AttemptStall `json:"stall,omitempty"`
}

// WaitSpec contains only scalar observation metadata, never execution inputs.
// It lets new clients honor deadlines without a diagnostic GET bootstrap.
type WaitSpec struct {
	Deadline        *time.Time `json:"deadline,omitempty"`
	StartBy         *time.Time `json:"start_by,omitempty"`
	ExpectedMinutes float64    `json:"expected_minutes,omitempty"`
}

func waitTimestamp(value *time.Time) *time.Time {
	if value == nil {
		return nil
	}
	copy := *value
	return &copy
}

// Terminal reports whether the queue has settled this job.
func (state WaitState) Terminal() bool { return terminal(state.State) }

// StatusLine renders the wait projection with any attempt stall evidence.
func (state WaitState) StatusLine() string {
	line := JobStatusLine(state.Job())
	if state.Stall != nil {
		line += " " + state.Stall.String()
	}
	return line
}

// Job projects bounded batch metadata for consumer observation.
func (state WaitState) Job() *Job {
	job := &Job{ID: state.ID, State: state.State, Reason: state.Reason, StartedAt: waitTimestamp(state.StartedAt), Finding: state.Finding, Stall: state.Stall}
	if state.Spec != nil {
		job.Spec.Deadline = waitTimestamp(state.Spec.Deadline)
		job.Spec.StartBy = waitTimestamp(state.Spec.StartBy)
		job.Spec.ExpectedMinutes = state.Spec.ExpectedMinutes
	}
	return job
}

type WaitRequest struct {
	IDs     []string          `json:"ids"`
	After   map[string]uint64 `json:"after,omitempty"`
	Seconds int               `json:"seconds,omitempty"`
}
type WaitReply struct {
	Jobs []WaitState `json:"jobs"`
}

// The writer holds q.mu before mu; readers take only mu. No waiter takes q.mu.
// Publication happens only after persistence succeeds. No timers, I/O, heavy
// projections, or subscriber goroutines live in the commit path.
type observationIntent struct{ project, class, priority string }

func (i observationIntent) spec() Spec {
	return Spec{Project: i.project, Class: i.class, Priority: i.priority}
}

type waitStateIndex struct {
	mu        sync.Mutex
	jobs      map[string]WaitState // live jobs
	committed func(context.Context, string) (*Job, error)
	// Only scalar intent and immutable policy tiers, never Job payloads. This
	// lets observation protect production without waiting for the control lock.
	intents    map[string]observationIntent
	policy     PriorityPolicy
	priorities *observationPrefix
	revision   uint64
	changed    chan struct{}
	index      *publishedReadIndex // The publication the rows were committed with.
}

func (q *Queue) waitIndex() *waitStateIndex {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.waitStates == nil {
		q.waitStates = &waitStateIndex{jobs: map[string]WaitState{}, committed: q.committedJob, changed: make(chan struct{}), index: q.publishedReads.Load()}
		q.waitStates.policy = q.effectivePriorityPolicy()
		for _, r := range q.s.Submissions {
			if r.Kind == submissionBinding && r.Job != nil {
				q.waitStates.setIntent(r.JobID, r.Job)
			}
		}
		for id, j := range q.s.Jobs {
			q.waitStates.set(id, j)
		}
	}
	return q.waitStates
}

// set keeps live jobs only; a settled job's wait state is read from its
// committed row (readContext).
func (s *waitStateIndex) set(id string, j *Job) {
	if j != nil {
		s.setIntent(id, j)
	}
	old, exists := s.jobs[id]
	if j == nil || terminal(j.State) {
		if !exists {
			return
		}
		delete(s.jobs, id)
	} else {
		next := waitState(id, j)
		if exists && old.State == next.State && old.Reason == next.Reason && reflect.DeepEqual(old.Spec, next.Spec) && reflect.DeepEqual(old.StartedAt, next.StartedAt) && reflect.DeepEqual(old.Stall, next.Stall) {
			return
		}
		s.revision++
		next.Revision = s.revision
		s.jobs[id] = next
	}
	close(s.changed)
	s.changed = make(chan struct{})
}

func waitState(id string, j *Job) WaitState {
	next := WaitState{ID: id, State: j.State, Reason: j.Reason, StartedAt: waitTimestamp(j.StartedAt), Stall: j.currentStall()}
	if h := pauseHold(j); j.State == "paused" && h != nil {
		// A paused job's lifecycle hold is committed fact; queued reasons
		// come from the plan when a wait is answered (waitReasons).
		next.Reason = holdReason(h) + "; next: " + h.Next
	}
	if c := j.WorkerDataCleanup; c != nil {
		if next.Reason != "" {
			next.Reason += "; "
		}
		next.Reason += "worker data cleanup: " + c.State
	}
	if j.State == "failed" {
		next.Finding = terminalJobFinding(j)
	}
	next.Spec = &WaitSpec{Deadline: waitTimestamp(j.Spec.Deadline), StartBy: waitTimestamp(j.Spec.StartBy), ExpectedMinutes: j.Spec.ExpectedMinutes}
	return next
}

// Called under q.mu, before transaction records are discarded. Cold retained
// history is never rescanned for each waiter or each commit.
func (q *Queue) publishWaitStates() {
	if q.completionPending != nil {
		for id := range q.records.jobs {
			q.indexCompletionWebhook(id)
		}
		for digest, old := range q.records.submissions {
			if old != nil && old.JobID != "" {
				q.indexCompletionWebhook(old.JobID)
			}
			if current := q.s.Submissions[digest]; current != nil && current.JobID != "" {
				q.indexCompletionWebhook(current.JobID)
			}
		}
	}
}

// publishWaitRows publishes the commit's wait rows with the read publication
// they belong to, so a wait reply's reasons come from that generation's plan.
// Called after publishReadRuntime, before the journal is discarded.
func (q *Queue) publishWaitRows() {
	s := q.waitStates
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.index = q.publishedReads.Load()
	policy := q.effectivePriorityPolicy() // committed tiers are immutable
	if !reflect.DeepEqual(s.policy.Tiers, policy.Tiers) {
		s.policy = policy
		s.priorities = nil
		for id, intent := range s.intents {
			s.indexIntent(id, intent)
		}
	}
	for id := range q.records.jobs {
		s.set(id, q.s.Jobs[id])
		s.setIntent(id, q.observationJob(id))
	}
	for digest, old := range q.records.submissions {
		if old != nil && old.JobID != "" {
			s.setIntent(old.JobID, q.observationJob(old.JobID))
		}
		if r := q.s.Submissions[digest]; r != nil && r.JobID != "" {
			s.setIntent(r.JobID, q.observationJob(r.JobID))
		}
	}
}

func (s *waitStateIndex) observationPriority(id string) (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	node := s.priorities
	for i := 0; node != nil && i < len(id); i++ {
		node = node.children[id[i]]
	}
	if node != nil {
		if node.exact != nil {
			return node.exact.tier, node.exact.production
		}
		if len(id) >= jobPrefixLength && node.best != nil {
			return node.best.tier, node.best.production
		}
	}
	return len(s.policy.Tiers), false
}
func (s *waitStateIndex) readContext(ctx context.Context, request WaitRequest) ([]WaitState, <-chan struct{}, bool, *publishedReadIndex, error) {
	if allocation := projectionAllocation(ctx); allocation != nil {
		// Three fixed slices can coexist through public reply and encoding.
		width := 3 * int64(reflect.TypeFor[WaitState]().Size())
		if int64(len(request.IDs)) > (allocation.limit-allocation.held)/width || !allocation.charge(width*int64(len(request.IDs))) {
			return nil, nil, false, nil, projectionRefusal(allocation.limit - allocation.held)
		}
	}
	jobs := make([]WaitState, len(request.IDs))
	var missing []int
	s.mu.Lock()
	wake, index := s.changed, s.index
	for i, id := range request.IDs {
		if j, ok := s.jobs[id]; ok {
			jobs[i] = j
		} else {
			missing = append(missing, i)
		}
	}
	s.mu.Unlock()
	// Settled jobs and prefixes are answered from committed rows, outside mu.
	// A prefix of live work then takes the live row.
	var live []int
	for _, i := range missing {
		j, err := s.committed(ctx, request.IDs[i])
		var refusal *HTTPError
		if errors.As(err, &refusal) && refusal.Code == "job_id_ambiguous" {
			return nil, nil, false, nil, &HTTPError{Status: 409, Code: "job_ambiguous", Message: "job prefix is ambiguous"}
		}
		if err != nil {
			return nil, nil, false, nil, err
		}
		if j == nil {
			return nil, nil, false, nil, &HTTPError{Status: 404, Code: "job_unknown", Message: "unknown job"}
		}
		// The wait contract needs a positive revision; a settled job always
		// answers as changed, whatever revision the caller holds.
		jobs[i] = waitState(j.ID, j)
		jobs[i].Revision = 1
		if !terminal(j.State) {
			live = append(live, i)
		}
	}
	if len(live) > 0 {
		s.mu.Lock()
		for _, i := range live {
			if j, ok := s.jobs[jobs[i].ID]; ok {
				jobs[i] = j
			}
		}
		s.mu.Unlock()
	}
	changed := false
	for _, j := range jobs {
		changed = changed || request.After[j.ID] != j.Revision || terminal(j.State)
		if err := chargeProjectionValue(ctx, j); err != nil {
			return nil, nil, false, nil, err
		}
	}
	return jobs, wake, changed, index, nil
}
func (s *waitStateIndex) waitFor(ctx context.Context, request WaitRequest, duration time.Duration) (WaitReply, *publishedReadIndex, error) {
	// This is an HTTP transport wait, not queue/scheduler time. One bounded timer
	// per request; cancellation releases it. State/limits use the injected Clock.
	timer := time.NewTimer(duration)
	defer timer.Stop()
	var mark int64
	allocation := projectionAllocation(ctx)
	if allocation != nil {
		mark = allocation.held
	}
	for {
		if allocation != nil {
			allocation.rewind(mark)
		}
		jobs, wake, changed, index, err := s.readContext(ctx, request)
		if err != nil {
			return WaitReply{}, nil, err
		}
		if changed || duration == 0 {
			return publicWaitReply(jobs), index, nil
		}
		select {
		case <-ctx.Done():
			return WaitReply{}, nil, ctx.Err()
		case <-timer.C:
			return publicWaitReply(jobs), index, nil
		case <-wake:
		}
	}
}

// waitReasons gives queued jobs the reason and next action of the plan of
// the publication ctx pins: the one the rows were committed with.
func (q *Queue) waitReasons(ctx context.Context, jobs []WaitState) {
	if !slices.ContainsFunc(jobs, func(j WaitState) bool { return j.State == "queued" }) {
		return
	}
	read := q.readPlan(ctx)
	for i := range jobs {
		if jobs[i].State == "queued" {
			h := read.hold(&Job{ID: jobs[i].ID, State: "queued"})
			jobs[i].Reason = holdReason(h) + "; next: " + h.Next
		}
	}
}

func publicWaitReply(jobs []WaitState) WaitReply {
	for i := range jobs {
		jobs[i].Reason = statusJobValue(&Job{State: jobs[i].State, Reason: jobs[i].Reason}).Reason
	}
	return WaitReply{Jobs: jobs}
}
func (a API) registerWait(mux *requestMux) {
	// Initialize once, before any request. All subsequent reads avoid q.mu.
	index := a.Queue.waitIndex()
	mux.HandleFunc("POST /api/wait", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Myce-Wait", "batch-v1")
		var request WaitRequest
		if !decode(w, r, &request) {
			return
		}
		duration, err := a.Queue.requestBudgets.waitDuration(r, request.Seconds, a.Queue.clock.Now())
		if err != nil {
			respond(w, nil, err)
			return
		}
		limit, err := a.Queue.requestBudgets.pageLimit(r.Context(), reflect.TypeFor[WaitState]())
		if err != nil {
			respond(w, nil, err)
			return
		}
		w.Header().Set("X-Myce-Max-Wait-IDs", strconv.Itoa(limit))
		if len(request.IDs) == 0 || len(request.IDs) > limit {
			respond(w, nil, &HTTPError{Status: 413, Code: "wait_capacity_exceeded", Message: fmt.Sprintf("wait requires 1..%d IDs at current queue capacity", limit)})
			return
		}
		result, publication, err := index.waitFor(r.Context(), request, duration)
		if err == nil {
			a.Queue.waitReasons(pinRead(r.Context(), publication), result.Jobs)
		}
		respondOperation(w, result, err, "status_unavailable")
	})
}
