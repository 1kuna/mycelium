package myce

import (
	"context"
	"crypto/sha256"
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
	value, found := a.Queue.scopedCredentials.byDigest.Load(sha256.Sum256([]byte(token)))
	if !found {
		return r, queueAuthenticationRequired()
	}
	scope := value.(*scopedCredential)
	r = r.WithContext(context.WithValue(r.Context(), scopedCredentialKey{}, scope))
	if err := credentialStillActive(r.Context()); err != nil {
		return r, err
	}
	if grant == 0 || grant != queueAnyCapability && scope.grants&grant != grant {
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

// The content-addressed store shares hashes across projects. Authorize by
// durable custody before resolving or verifying supplied refs, so a guessed
// digest alone cannot transfer bytes from another project to a new job.
// q.mu is held; file and NAS I/O stay outside this check.
func (q *Queue) authorizeScopedFiles(ctx context.Context, files FileManifest) error {
	scope := requestScope(ctx)
	if scope == nil || len(files) == 0 {
		return nil
	}
	needed := make(map[FileRef]bool, len(files))
	for _, ref := range files {
		needed[ref] = true
	}
	q.visitFileReferences(true, nil, func(ref FileRef, flags fileReferenceFlags, owner FileKeepingReference) {
		if flags&fileKept != 0 && owner.Project == scope.project && owner.Kind != "worker_local_custody" {
			delete(needed, ref)
		}
	})
	if len(needed) > 0 {
		return queueScopeForbidden()
	}
	return nil
}

func authorizeScopedSpec(ctx context.Context, spec Spec) error {
	if err := authorizeScopedProject(ctx, spec.Project); err != nil {
		return err
	}
	if requestScope(ctx) == nil {
		return nil
	}
	if spec.ExtensionCheck != nil || spec.Name == fleetStartProbeName {
		return queueScopeForbidden()
	}
	for _, input := range spec.SharedInputs {
		if input.NAS != "" {
			return queueScopeForbidden()
		}
	}
	return nil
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
		options.limit = limit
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
			value := statusJobValue(j)
			jobs = append(jobs, &Job{ID: id, State: j.State, Reason: value.Reason, Queued: j.Queued,
				Spec: Spec{Project: j.Spec.Project, Name: j.Spec.Name}})
		}
	}
	unlock()
	if err != nil {
		respond(w, nil, err)
		return
	}
	sort.Slice(jobs, func(i, j int) bool { return historyBefore(jobs[i], jobs[j]) })
	reply := struct {
		Now      time.Time       `json:"now"`
		Jobs     []*Job          `json:"jobs"`
		JobsPage *StatusJobsPage `json:"jobs_page"`
	}{now, jobs, &selection.page}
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

func (q *Queue) authorizeScopedResolve(ctx context.Context, request ResolveRequest) error {
	if requestScope(ctx) == nil {
		return nil
	}
	if err := authorizeScopedSpec(ctx, request.Spec); err != nil {
		return err
	}
	if request.InspectNAS || request.Recipe != nil {
		return queueScopeForbidden()
	}
	files := submissionFiles(request.Spec)
	if len(files) == 0 {
		return nil
	}
	unlock, err := requestObservationLock(ctx, &q.mu)
	if err != nil {
		return err
	}
	defer unlock()
	return q.authorizeScopedFiles(ctx, files)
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
	if !q.sharedFilesReady() {
		return sharedFileStoreUnready()
	}
	owned := false
	q.visitFileReferences(true, nil, func(ref FileRef, flags fileReferenceFlags, owner FileKeepingReference) {
		owned = owned || ref.SHA256 == hash && flags&fileKept != 0 && owner.Project == scope.project && owner.Kind != "worker_local_custody"
	})
	if !owned {
		return queueScopeForbidden()
	}
	return credentialStillActive(ctx)
}
