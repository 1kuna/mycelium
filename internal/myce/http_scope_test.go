package myce

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func issueTestCredential(t *testing.T, owner Client, project string, capabilities ...string) (Client, string) {
	t.Helper()
	var issue QueueCredentialIssue
	if err := owner.Call(t.Context(), http.MethodPost, "/api/credentials", QueueCredentialRequest{project, capabilities}, &issue); err != nil {
		t.Fatal(err)
	}
	if !IsScopedQueueCredential(issue.Token) || !ValidQueueCredentialID(issue.ID) || strings.Contains(issue.Token, issue.ID) {
		t.Fatal("invalid scoped credential receipt")
	}
	return Client{URL: owner.URL, Token: issue.Token}, issue.ID
}

func requireScopeStatus(t *testing.T, err error, status int) {
	t.Helper()
	var refusal *HTTPError
	if !errors.As(err, &refusal) || refusal.Status != status {
		t.Fatalf("wanted HTTP %d, got %v", status, err)
	}
	code := "credential_scope_forbidden"
	if status == http.StatusUnauthorized {
		code = "authentication_required"
	}
	if refusal.Code != code {
		t.Fatalf("wanted refusal %s, got %s", code, refusal.Code)
	}
}

func TestScopedQueueCredentialsRouteInventory(t *testing.T) {
	// Register optional dev and file routes in the same inventory.
	q, err := Open(filepath.Join(t.TempDir(), "queue.db"), t.TempDir(), &devClock{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	mux := newRequestMux()
	api := API{Queue: q, Token: "test"}
	handler := api.serveMux(mux, "")
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	owner := Client{URL: server.URL, Token: api.Token}
	all, _ := issueTestCredential(t, owner, "alpha", "read", "control", "file-custody")

	// New routes are owner-only by default. Every intentional exception must
	// appear here so a route addition cannot silently expand delegated access.
	allowed := map[string]queueCapability{
		"GET /api/status": queueRead, "GET /api/jobs/{id}": queueRead,
		"POST /api/jobs/{id}/cancel": queueControl, "POST /api/jobs/cancel": queueControl,
		"POST /api/jobs/control/cancel-by-key": queueControl,
		"POST /api/jobs/{id}/pause":            queueControl, "POST /api/jobs/{id}/resume": queueControl,
		"POST /api/jobs/{id}/control/pause": queueControl, "POST /api/jobs/{id}/control/resume": queueControl,
		"GET /api/files/blobs/{hash}": queueRead,
		"POST /api/files/pins":        queueFileCustody, "GET /api/files/pins/{pin}": queueRead,
		"DELETE /api/files/pins/{pin}": queueFileCustody,
	}
	methodless := map[string][]string{
		"/api/invites/redeem":                  {"POST", "GET"},
		"/api/files/uploads/":                  {"POST", "PATCH", "HEAD", "DELETE"},
		"/models/{name}/{path...}":             {"POST", "GET"},
		"/api/workers/resident/{id}/{path...}": {"POST", "GET"},
	}
	for pattern := range mux.patterns {
		t.Run(pattern, func(t *testing.T) {
			if got, want := mux.scoped[pattern], allowed[pattern]; got != want {
				t.Fatalf("scope policy = %d, want %d", got, want)
			}
			delete(allowed, pattern)
			method, path, ok := strings.Cut(pattern, " ")
			methods := []string{method}
			if !ok {
				path = pattern
				methods = methodless[pattern]
				if len(methods) == 0 {
					t.Fatal("methodless route needs explicit test methods")
				}
			}
			for _, key := range []string{"{$}", "{id}", "{hash}", "{pin}", "{key}", "{name}", "{digest}", "{path...}", "{project}", "{result}"} {
				replacement := "fixture"
				if key == "{$}" {
					replacement = ""
				}
				path = strings.ReplaceAll(path, key, replacement)
			}
			for _, method := range methods {
				p := path
				if p == "/api/files/uploads/" && method != "POST" {
					p += "fixture"
				}
				request := httptest.NewRequest(method, p, nil)
				if _, match := mux.Handler(request); match != pattern {
					t.Fatalf("request matched %q, want %q", match, pattern)
				}
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, request)
				want := http.StatusUnauthorized
				if path == "/api/invites/redeem" {
					want = http.StatusForbidden // Independent, pinned enrollment ticket.
				}
				if w.Code != want {
					t.Fatalf("unauthenticated %s %s got %d, want %d", method, p, w.Code, want)
				}
				if mux.scoped[pattern] != 0 {
					continue // Positive and negative capability cases exercise these routes below.
				}
				request = httptest.NewRequest(method, p, nil)
				request.Header.Set("Authorization", "Bearer "+all.Token)
				w = httptest.NewRecorder()
				handler.ServeHTTP(w, request)
				if w.Code != http.StatusForbidden {
					t.Fatalf("scoped %s %s got %d, want 403", method, p, w.Code)
				}
				if p == "/api/invites/redeem" && w.Header().Get("Cache-Control") != "no-store" {
					t.Fatal("scoped invite refusal allowed caching")
				}
			}
		})
	}
	if len(allowed) != 0 {
		t.Fatalf("missing routes: %v", allowed)
	}
}

func TestScopedQueueCredentialsProjectAndCapabilities(t *testing.T) {
	q, _, owner := retentionFixture(t)
	ctx := t.Context()
	read, _ := issueTestCredential(t, owner, "alpha", "read")
	control, controlID := issueTestCredential(t, owner, "alpha", "control")
	a := spec("experiment")
	a.Project = "alpha"
	b := spec("experiment")
	b.Project, b.Name = "bravo", "foreign-metadata"
	first, second := submit(t, q, a), submit(t, q, b)
	jobPath := "/api/jobs/" + first.ID
	foreignPath := "/api/jobs/" + second.ID
	if err := q.update(func() error {
		j := q.touchJob(first.ID)
		j.Reason = "waiting for " + second.ID
		q.appendJobLedger(j, JobLedgerEntry{Kind: "fixture", Reason: j.Reason})
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, route := range []struct {
		method string
		path   string
		body   any
	}{
		{http.MethodGet, "/api/status", nil},
		{http.MethodGet, jobPath, nil},
	} {
		var result json.RawMessage
		if err := read.Call(ctx, route.method, route.path, route.body, &result); err != nil {
			t.Fatal(err)
		}
		if strings.Contains(string(result), second.ID) {
			t.Fatalf("scoped route %s returned another project's job ID", route.path)
		}
	}
	for _, path := range []string{
		"/api/ping", jobPath + "?view=wait", jobPath + "/logs", jobPath + "/logs?after=1", jobPath + "/ledger",
		foreignPath, foreignPath + "?view=wait", foreignPath + "/logs", foreignPath + "/ledger",
		jobPath[:len(jobPath)-1], "/api/status?project=bravo", "/api/status?sections=storage",
	} {
		requireScopeStatus(t, read.Call(ctx, http.MethodGet, path, nil, nil), http.StatusForbidden)
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, read.URL+jobPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Authorization", "Bearer "+read.Token)
	reply, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	reply.Body.Close()
	if reply.StatusCode != http.StatusOK || reply.Header.Get("X-Myce-Wait") != "" ||
		reply.Header.Get("X-Myce-Max-Body-Bytes") != "" {
		t.Fatal("scoped job detail did not serve the non-wait projection")
	}
	for _, query := range []string{"", "?view=snapshot", "?sections=jobs", "?detail=full", "?jobs=all&limit=1"} {
		var status map[string]json.RawMessage
		if err := read.Call(ctx, http.MethodGet, "/api/status"+query, nil, &status); err != nil {
			t.Fatal(err)
		}
		var jobs []*Job
		if err := json.Unmarshal(status["jobs"], &jobs); err != nil || len(jobs) != 1 || jobs[0].ID != first.ID || len(status) != 3 {
			t.Fatalf("status leaked data or dropped own job for %q", query)
		}
		var page map[string]json.RawMessage
		if err := json.Unmarshal(status["jobs_page"], &page); err != nil || len(page) != 0 {
			t.Fatalf("scoped one-job page included counts or unexpected fields for %q", query)
		}
	}
	requireScopeStatus(t, read.Call(ctx, http.MethodPost, "/api/wait", WaitRequest{IDs: []string{first.ID}}, nil), http.StatusForbidden)
	another := a
	another.Name, another.SubmissionKey = "second-own-job", "second-own-job"
	newest := submit(t, q, another)
	if newest.ID == first.ID {
		t.Fatal("pagination fixture did not create a second own-project job")
	}
	var page struct {
		Jobs []*Job
		Page map[string]string `json:"jobs_page"`
	}
	if err := read.Call(ctx, http.MethodGet, "/api/status?jobs=all&limit=1", nil, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Jobs) != 1 || len(page.Page) != 1 || page.Page["next_before"] != page.Jobs[0].ID {
		t.Fatal("scoped status omitted the own-project cursor or included an aggregate")
	}
	cursor := page.Page["next_before"]
	page.Page = nil
	if err := read.Call(ctx, http.MethodGet, "/api/status?jobs=all&limit=1&before="+cursor, nil, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Jobs) != 1 || len(page.Page) != 0 || page.Jobs[0].ID == cursor ||
		page.Jobs[0].ID != first.ID && page.Jobs[0].ID != newest.ID {
		t.Fatal("scoped status cursor skipped or crossed the project boundary")
	}
	_, err = read.WaitBatchCollected(ctx, []string{first.ID}, nil, 0)
	requireScopeStatus(t, err, http.StatusForbidden)
	requireScopeStatus(t, read.Call(ctx, http.MethodPost, "/api/wait", WaitRequest{IDs: []string{first.ID}, Collect: true}, nil), http.StatusForbidden)
	requireScopeStatus(t, read.Call(ctx, http.MethodPost, "/api/wait", WaitRequest{IDs: []string{first.ID, second.ID}}, nil), http.StatusForbidden)
	requireScopeStatus(t, read.Call(ctx, http.MethodPost, jobPath+"/cancel", nil, nil), http.StatusForbidden)
	requireScopeStatus(t, control.Call(ctx, http.MethodGet, jobPath, nil, nil), http.StatusForbidden)
	requireScopeStatus(t, control.Call(ctx, http.MethodPost, "/api/jobs", a, nil), http.StatusForbidden)
	requireScopeStatus(t, control.Call(ctx, http.MethodPost, "/api/resolve", ResolveRequest{Spec: a}, nil), http.StatusForbidden)
	requireScopeStatus(t, control.Call(ctx, http.MethodGet, "/api/files/config", nil, nil), http.StatusForbidden)
	for _, route := range []string{"/pause", "/resume", "/control/pause", "/control/resume", "/cancel"} {
		requireScopeStatus(t, control.Call(ctx, http.MethodPost, foreignPath+route, struct{}{}, nil), http.StatusForbidden)
	}
	var paused JobControlReceipt
	if err := control.Call(ctx, http.MethodPost, jobPath+"/pause", PauseJobRequest{Reason: "test hold"}, &paused); err != nil || paused.State != "paused" || paused.PauseRevision == 0 {
		t.Fatalf("own pause did not succeed: %v", err)
	}
	if err := control.Call(ctx, http.MethodPost, jobPath+"/resume", ResumeJobRequest{IfRevision: paused.PauseRevision}, nil); err != nil {
		t.Fatal(err)
	}
	var fenced JobControlReceipt
	attempt := 0
	if err := control.Call(ctx, http.MethodPost, jobPath+"/control/pause", FencedPauseRequest{Project: a.Project, Reason: "test hold", IfAttempt: &attempt, ControlGeneration: 1}, &fenced); err != nil || fenced.State != "paused" || fenced.Control == nil {
		t.Fatalf("own fenced pause did not succeed: %v", err)
	}
	revision := fenced.PauseRevision
	if err := control.Call(ctx, http.MethodPost, jobPath+"/control/resume", FencedResumeRequest{IfRevision: &revision, ControlGeneration: 2}, nil); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"/api/jobs/cancel", "/api/jobs/control/cancel-by-key"} {
		requireScopeStatus(t, control.Call(ctx, http.MethodPost, path, CancelSubmissionRequest{"bravo", "same-key"}, nil), http.StatusForbidden)
		if err := control.Call(ctx, http.MethodPost, path, CancelSubmissionRequest{"alpha", "same-key"}, nil); err != nil {
			t.Fatal(err)
		}
	}
	var ack Cancellation
	err = control.Call(ctx, http.MethodPost, jobPath+"/cancel", nil, &ack)
	if err != nil || ack.Project != "alpha" || !ack.WillNotRun {
		t.Fatalf("own cancellation did not exclude execution: %v", err)
	}
	if other, err := owner.GetJob(ctx, second.ID); err != nil || other.State == "cancelled" {
		t.Fatalf("owner could not read untouched foreign job: %v", err)
	}
	for _, capability := range [][]string{{"submit"}, {"read", "submit"}} {
		releaseCode(t, owner.Call(ctx, http.MethodPost, "/api/credentials", QueueCredentialRequest{"alpha", capability}, nil), "credential_scope_invalid")
	}
	for _, caller := range []Client{read, control} {
		requireScopeStatus(t, caller.Call(ctx, http.MethodPost, "/api/jobs", a, nil), http.StatusForbidden)
		requireScopeStatus(t, caller.Call(ctx, http.MethodPost, "/api/resolve", ResolveRequest{Spec: a}, nil), http.StatusForbidden)
	}
	if err := owner.Call(ctx, http.MethodPost, "/api/resolve", ResolveRequest{Spec: a}, nil); err != nil {
		t.Fatal(err)
	}
	if err := owner.Call(ctx, http.MethodPost, "/api/jobs", a, nil); err != nil {
		t.Fatal(err)
	}
	if err := owner.Call(ctx, http.MethodDelete, "/api/credentials/"+controlID, nil, nil); err != nil {
		t.Fatal(err)
	}
	requireScopeStatus(t, control.Call(ctx, http.MethodPost, jobPath+"/cancel", nil, nil), http.StatusUnauthorized)
}

func TestScopedQueueCredentialsRetryPinAndFileCustody(t *testing.T) {
	q, clock, owner, source, input, output := retryPinFixture(t)
	ctx := t.Context()
	c, _ := issueTestCredential(t, owner, "owner", "read", "file-custody")
	read, _ := issueTestCredential(t, owner, "owner", "read")
	custodian, _ := issueTestCredential(t, owner, "owner", "file-custody")
	foreign, _ := issueTestCredential(t, owner, "foreign", "read", "file-custody")
	request := FileRetryPinRequest{Project: "owner", Key: "scoped-retry", ExpiresAt: clock.Now().Add(time.Hour), Sources: map[string][]FileRef{source.ID: {input, output}}}
	requireScopeStatus(t, read.Call(ctx, http.MethodPost, "/api/files/pins", request, nil), http.StatusForbidden)
	requireScopeStatus(t, foreign.Call(ctx, http.MethodPost, "/api/files/pins", request, nil), http.StatusForbidden)
	var pin FileRetryPinStatus
	if err := c.Call(ctx, http.MethodPost, "/api/files/pins", request, &pin); err != nil {
		t.Fatal(err)
	}
	path := "/api/files/pins/" + pin.ID
	requireScopeStatus(t, custodian.Call(ctx, http.MethodGet, path+"?project=owner", nil, nil), http.StatusForbidden)
	requireScopeStatus(t, foreign.Call(ctx, http.MethodGet, path+"?project=owner", nil, nil), http.StatusForbidden)
	requireScopeStatus(t, foreign.Call(ctx, http.MethodDelete, path+"?project=owner", nil, nil), http.StatusForbidden)
	requireScopeStatus(t, read.Call(ctx, http.MethodDelete, path+"?project=owner", nil, nil), http.StatusForbidden)
	if err := read.Call(ctx, http.MethodGet, path+"?project=owner", nil, nil); err != nil {
		t.Fatal(err)
	}

	inputBlob := "/api/files/blobs/" + input.SHA256
	for _, path := range []string{inputBlob, inputBlob + "/metadata"} {
		requireScopeStatus(t, c.Call(ctx, http.MethodGet, path, nil, nil), http.StatusForbidden)
	}
	var refusal *HTTPError
	if err := c.Call(ctx, http.MethodHead, inputBlob, nil, nil); !errors.As(err, &refusal) || refusal.Status != http.StatusForbidden {
		t.Fatal("scoped HEAD did not refuse a job input")
	}
	blob := "/api/files/blobs/" + output.SHA256
	requireScopeStatus(t, foreign.Call(ctx, http.MethodGet, blob, nil, nil), http.StatusForbidden)
	requireScopeStatus(t, c.Call(ctx, http.MethodGet, blob+"/metadata", nil, nil), http.StatusForbidden)
	if err := c.Call(ctx, http.MethodGet, blob, nil, nil); err != nil {
		t.Fatal(err)
	}
	blobPath := q.files.blob(output)
	before, err := os.Stat(blobPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Call(ctx, http.MethodHead, blob, nil, nil); err != nil {
		t.Fatal("read credential could not verify its own blob:", err)
	}
	after, err := os.Stat(blobPath)
	if err != nil || !after.ModTime().Equal(before.ModTime()) {
		t.Fatal("a scoped HEAD refreshed upload custody")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, c.URL+blob, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	req.Header.Set("X-Myce-Upload-Purpose", fileImportUploadPurpose)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("upload purpose through scoped HEAD returned %d", resp.StatusCode)
	}
	retry := spec("experiment")
	retry.Project, retry.SubmissionKey, retry.RetryPin = "foreign", "scoped-retry", pin.ID
	retry.Files = FileManifest{"request.json": input}
	requireScopeStatus(t, foreign.Call(ctx, http.MethodPost, "/api/jobs", retry, nil), http.StatusForbidden)
	requireScopeStatus(t, foreign.Call(ctx, http.MethodPost, "/api/resolve", ResolveRequest{Spec: retry}, nil), http.StatusForbidden)
	retry.Files = nil
	for _, endpoint := range []string{"/api/jobs", "/api/resolve"} {
		var body any = retry
		if endpoint == "/api/resolve" {
			body = ResolveRequest{Spec: retry}
		}
		requireScopeStatus(t, c.Call(ctx, http.MethodPost, endpoint, body, nil), http.StatusForbidden)
		releaseCode(t, owner.Call(ctx, http.MethodPost, endpoint, body, nil), "retry_pin_unavailable")
	}
	retry.Project, retry.Files = "owner", FileManifest{"request.json": input}
	if err := owner.Call(ctx, http.MethodPost, "/api/resolve", ResolveRequest{Spec: retry}, nil); err != nil {
		t.Fatal(err)
	}
	if err := owner.Call(ctx, http.MethodPost, "/api/jobs", retry, nil); err != nil {
		t.Fatal(err)
	}
	request.Key = "release-scoped-pin"
	if err := c.Call(ctx, http.MethodPost, "/api/files/pins", request, &pin); err != nil {
		t.Fatal(err)
	}
	if err := c.Call(ctx, http.MethodDelete, "/api/files/pins/"+pin.ID+"?project=owner", nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := owner.GetJob(ctx, source.ID); err != nil || q.files == nil {
		t.Fatalf("fleet owner lost access: %v", err)
	}
	clock.Advance(DefaultFileRetention)
	requireScopeStatus(t, c.Call(ctx, http.MethodGet, blob, nil, nil), http.StatusForbidden)
	if err := owner.Call(ctx, http.MethodGet, blob, nil, nil); err != nil {
		t.Fatal("fixture must still hold the expired output bytes:", err)
	}
}
