package myce

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"time"
)

func fleetQueueAuthorized(r *http.Request, token string) bool {
	// Keep the existing owner bearer and browser Basic authentication.
	credential := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if r.Method == http.MethodGet && (r.URL.Path == "/" || r.URL.Path == "/api/status") {
		if user, password, ok := r.BasicAuth(); ok && user == "myce" {
			credential = password
		}
	}
	return token != "" && subtle.ConstantTimeCompare([]byte(credential), []byte(token)) == 1
}

func scopedBearer(r *http.Request) (string, bool) {
	token, bearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	return token, bearer && IsScopedQueueCredential(token)
}

func queueAuthenticationRequired() *HTTPError {
	return &HTTPError{Status: http.StatusUnauthorized, Code: "authentication_required", Message: rejectionMessages["authentication_required"]}
}

func queueScopeForbidden() *HTTPError {
	return &HTTPError{Status: http.StatusForbidden, Code: "credential_scope_forbidden", Message: "this queue credential does not grant access to the requested operation or resource"}
}

func (a API) authenticateQueueRequest(r *http.Request, grant queueCapability) (*http.Request, error) {
	if fleetQueueAuthorized(r, a.Token) {
		return r, nil
	}
	token, ok := scopedBearer(r)
	if !ok {
		return r, queueAuthenticationRequired()
	}
	scope := a.Queue.scopedCredentials.authenticate(token)
	if scope == nil {
		return r, queueAuthenticationRequired()
	}
	r = r.WithContext(context.WithValue(r.Context(), scopedCredentialKey{}, scope))
	if err := credentialStillActive(r.Context()); err != nil {
		return r, err
	}
	if grant == 0 || scope.grants&grant != grant {
		return r, queueScopeForbidden()
	}
	return r, nil
}

func (m *requestMux) HandleScopedFunc(pattern string, grant queueCapability, handler http.HandlerFunc) {
	m.HandleFunc(pattern, handler)
	m.scoped[pattern] = grant
}

// IDs are immutable, globally unique receipts. Resolve exact IDs here so a
// scoped caller never observes other projects through prefix resolution.
func (a API) handleScopedJob(mux *requestMux, pattern string, grant queueCapability, handler http.HandlerFunc) {
	mux.HandleScopedFunc(pattern, grant, func(w http.ResponseWriter, r *http.Request) {
		if err := a.Queue.authorizeScopedJobs(r.Context(), []string{r.PathValue("id")}); err != nil {
			respond(w, nil, err)
			return
		}
		handler(w, r)
	})
}

func (q *Queue) authorizeScopedJobs(ctx context.Context, ids []string) error {
	if scope := requestScope(ctx); scope != nil {
		unlock, err := requestObservationLock(ctx, &q.mu)
		if err != nil {
			return err
		}
		defer unlock()
		if err := credentialStillActive(ctx); err != nil {
			return err
		}
		for _, id := range ids {
			j := q.retainedJob(id)
			if j == nil || j.Spec.Project != scope.project {
				return queueScopeForbidden()
			}
		}
	}
	return nil
}

func authorizeScopedProject(ctx context.Context, project string) error {
	if scope := requestScope(ctx); scope != nil && scope.project != project {
		return queueScopeForbidden()
	}
	return nil
}

// Authored specs can reach host paths during resolution and staging before
// payload isolation. Keep both entry points fleet-only until that boundary
// can enforce project custody throughout execution.
func authorizeScopedSpec(ctx context.Context, _ Spec) error {
	if requestScope(ctx) != nil {
		return queueScopeForbidden()
	}
	return nil
}

type JobControlReceipt struct {
	ID            string      `json:"id"`
	State         string      `json:"state"`
	PauseRevision uint64      `json:"pause_revision"`
	Control       *JobControl `json:"control,omitempty"`
}

func respondJobControl(w http.ResponseWriter, r *http.Request, job *Job, err error, code string) {
	if job != nil && err == nil && requestScope(r.Context()) != nil {
		respond(w, JobControlReceipt{job.ID, job.State, job.PauseRevision, job.Control}, nil)
		return
	}
	respondOperation(w, job, err, code)
}

// Scoped status has no fleet sections or fleet-derived counts. The retained
// jobs and page cursor are selected directly from the credential's project.
func (q *Queue) scopedStatus(w http.ResponseWriter, r *http.Request, options statusOptions) {
	ctx := r.Context()
	scope := requestScope(ctx)
	if options.project != "" && options.project != scope.project ||
		len(options.sections) != 0 && (len(options.sections) != 1 || options.sections[0] != "jobs") {
		respond(w, nil, queueScopeForbidden())
		return
	}
	if err := admitObservationProjection(ctx); err != nil {
		respond(w, nil, err)
		return
	}
	options.project = scope.project
	// Full history still uses the bounded history page, with normal cursors.
	options.full = false
	if options.jobs != "active" {
		limit, err := q.requestBudgets.pageLimit(ctx, reflect.TypeFor[Job](), options.limit)
		if err != nil {
			respond(w, nil, err)
			return
		}
		if options.limit == 0 || options.limit > limit {
			options.limit = limit
		}
	}
	unlock, err := requestObservationLock(ctx, &q.mu)
	if err != nil {
		respond(w, nil, err)
		return
	}
	// Borrow the queue's committed jobs with no model-call or fleet state.
	view := Queue{s: state{Jobs: q.s.Jobs}}
	selection, err := view.selectStatusJobs(options)
	var jobs []*Job
	now := q.clock.Now()
	if err == nil {
		jobs = make([]*Job, 0, len(selection.ids))
		for id := range selection.ids {
			j := q.s.Jobs[id]
			jobs = append(jobs, &Job{ID: id, State: j.State, Queued: j.Queued,
				Spec: Spec{Project: j.Spec.Project, Name: j.Spec.Name}, Notify: notifyStatus(j), Finding: notifyFinding(j)})
		}
	}
	var notify []StatusNotify
	for _, n := range q.notifyFailures() {
		if n.Project == scope.project {
			notify = append(notify, n)
		}
	}
	unlock()
	if err != nil {
		respond(w, nil, err)
		return
	}
	sort.Slice(jobs, func(i, j int) bool { return historyBefore(jobs[i], jobs[j]) })
	type projectJobsPage struct {
		NextBefore string `json:"next_before,omitempty"`
	}
	reply := struct {
		Now      time.Time       `json:"now"`
		Jobs     []*Job          `json:"jobs"`
		JobsPage projectJobsPage `json:"jobs_page"`
		Notify   []StatusNotify  `json:"notify_failures,omitempty"`
	}{now, jobs, projectJobsPage{NextBefore: selection.page.NextBefore}, notify}
	if err := chargeProjectionValue(ctx, reply); err != nil {
		respond(w, nil, err)
		return
	}
	data, err := json.Marshal(reply)
	if err == nil {
		err = credentialStillActive(ctx)
	}
	if peer, ok := ctx.Value(peerResponseBudgetKey{}).(int64); ok && err == nil && int64(len(data)) > peer {
		err = &HTTPError{Status: 503, Code: "projection_capacity_exceeded", Message: fmt.Sprintf("status response requires %d bytes; fitting bytes=%d", len(data), peer)}
	}
	if err != nil {
		respond(w, nil, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(data)
}

func (q *Queue) authorizeScopedBlob(ctx context.Context, hash string) error {
	scope := requestScope(ctx)
	if scope == nil {
		return nil
	}
	unlock, err := requestObservationLock(ctx, &q.mu)
	if err != nil {
		return err
	}
	defer unlock()
	now := q.clock.Now()
	ownsResult := func(j *Job) bool {
		if j == nil || j.Spec.Project != scope.project || !q.scopedResultRetained(j, now) {
			return false
		}
		for _, ref := range j.OutputRefs {
			if ref.SHA256 == hash {
				return true
			}
		}
		return false
	}
	for _, j := range q.s.Jobs {
		if ownsResult(j) {
			return q.scopedBlobReady(ctx)
		}
	}
	for _, record := range q.s.Submissions {
		if record.Kind == submissionBinding && !record.FileCustodyPruned && q.s.Jobs[record.JobID] == nil && ownsResult(record.Job) {
			return q.scopedBlobReady(ctx)
		}
	}
	return queueScopeForbidden()
}

// q.mu held after finding an accepted ref in the credential's project.
func (q *Queue) scopedBlobReady(ctx context.Context) error {
	if !q.sharedFilesReady() {
		return sharedFileStoreUnready()
	}
	return credentialStillActive(ctx)
}

// q.mu held. Accepted shared outputs also include completed warm fan-out pieces.
func (q *Queue) scopedResultRetained(j *Job, now time.Time) bool {
	if j.FilesExpired || len(j.OutputRefs) == 0 || j.State != "succeeded" {
		return false
	}
	deadline := q.fileExpiryDeadline(j)
	return deadline.IsZero() || now.Before(deadline)
}
