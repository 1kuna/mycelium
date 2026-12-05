package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestClientHistoryStreaming(t *testing.T) {
	for _, body := range []string{`{"jobs":[{"id":"one"}]}`, `{"jobs":[`, `{"jobs":[]} {}`} {
		var got bytes.Buffer
		err := copyJSONDocument(&got, strings.NewReader(body))
		if (err == nil) != json.Valid([]byte(body)) {
			t.Fatalf("stream validation %q: %v", body, err)
		}
		if got.String() != body {
			t.Fatal("stream changed bytes")
		}
	}
	reader, writer := io.Pipe()
	first := make(chan struct{})
	done := make(chan error, 1)
	go func() { done <- copyJSONDocument(&historySignalWriter{first: first}, reader) }()
	if _, err := io.WriteString(writer, `{"jobs":[`); err != nil {
		t.Fatal(err)
	}
	select {
	case <-first:
	case <-time.After(time.Second):
		t.Fatal("client buffered the document")
	}
	_, _ = io.WriteString(writer, `{"id":"one"}]}`)
	_ = writer.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestClientStatusAdviceStreamsWithoutChangingSpec(t *testing.T) {
	const head = `{"jobs":[`
	const evidence = `,"spec":{"env":{"next":"run myce exclude remove host=example"}},"revision":9007199254740993}],`
	const rest = `{"hold":{"next":"run myce exclude remove host=example"}` + evidence + `"summary":{"operator_findings":["run myce resolve to check compatibility"]}}`
	const want = head + `{"hold":{"next":"use the owner API to remove exclusion host=example"}` + evidence + `"summary":{"operator_findings":["run myce spec check --resolve FILE to check compatibility"]}}`
	reader, writer := io.Pipe()
	defer reader.Close()
	out := &historySignalWriter{first: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- copyJSONDocument(StatusJSONWriter{Writer: out}, reader) }()
	if _, err := io.WriteString(writer, head); err != nil {
		t.Fatal(err)
	}
	select {
	case <-out.first:
	case <-time.After(time.Second):
		t.Fatal("status output buffered the document")
	}
	_, _ = io.WriteString(writer, rest)
	_ = writer.Close()
	if err := <-done; err != nil || out.String() != want {
		t.Fatalf("status = %s, error = %v", out.String(), err)
	}
}

type historySignalWriter struct {
	bytes.Buffer
	first chan struct{}
}

func (w *historySignalWriter) Write(b []byte) (int, error) {
	select {
	case <-w.first:
	default:
		close(w.first)
	}
	return w.Buffer.Write(b)
}

func TestClientRetryReadPolicy(t *testing.T) {
	for _, tc := range []struct {
		name, method, path string
		status, calls      int
	}{
		{"get", http.MethodGet, "/api/status", 500, 2},
		{"connection lost", http.MethodGet, "/api/status", 0, 2},
		{"head", http.MethodHead, "/api/ping", 502, 2},
		{"query post", http.MethodPost, "/api/resolve", 504, 2},
		{"write", http.MethodPost, "/api/jobs", 500, 1},
		{"keyed write", http.MethodPost, "/api/extensions", 500, 1},
		{"refused read", http.MethodGet, "/api/status", 403, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) == 1 {
					if tc.status == 0 {
						conn, _, err := http.NewResponseController(w).Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						_ = conn.Close()
						return
					}
					w.WriteHeader(tc.status)
					fmt.Fprint(w, `{"code":"internal","error":"fixture"}`)
					return
				}
				w.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(server.Close)
			c := Client{URL: server.URL, Pause: func(context.Context, time.Duration) error { return nil }}
			err := c.Call(t.Context(), tc.method, tc.path, nil, nil)
			var api *HTTPError
			if tc.calls == 2 && err != nil || tc.calls == 1 && (!errors.As(err, &api) || api.Status != tc.status) {
				t.Fatalf("unexpected result: %v", err)
			}
			if got := int(calls.Load()); got != tc.calls {
				t.Fatalf("requests = %d, want %d", got, tc.calls)
			}
		})
	}
}

func TestAPIAuthenticationAndFlow(t *testing.T) {
	q, _ := fixture(t)
	server := httptest.NewServer(API{Queue: q, Token: "secret"}.Handler())
	defer server.Close()
	ctx := context.Background()
	c := Client{URL: server.URL, Token: "wrong"}
	if err := c.Call(ctx, "POST", "/api/workers/checkin", Checkin{AttemptProtocol: keyedAttemptProtocol, Machine: machine("one", "fake"), period: time.Second}, nil); err == nil {
		t.Fatal("unauthorized worker accepted")
	}
	c.Token = "secret"
	var j Job
	s := spec("experiment")
	s.Name = "<script>alert(1)</script>"
	if err := c.Call(ctx, "POST", "/api/jobs", s, &j); err != nil {
		t.Fatal(err)
	}
	var r Reply
	if err := c.Call(ctx, "POST", "/api/workers/checkin", Checkin{AttemptProtocol: keyedAttemptProtocol, Machine: machine("one", "fake"), period: time.Second}, &r); err != nil {
		t.Fatal(err)
	}
	if len(r.Attempts) > 0 {
		r.Job = r.Attempts[0].Job
	}
	if r.Job == nil || r.Job.ID != j.ID {
		t.Fatal("pull failed")
	}
	if err := c.Call(ctx, "POST", "/api/workers/log", LogChunk{Result: result(r.Job, true), Text: "line\n"}, nil); err != nil {
		t.Fatal(err)
	}
	var logs []Log
	if err := c.Call(ctx, "GET", "/api/jobs/"+j.ID+"/logs", nil, &logs); err != nil || len(logs) != 1 {
		t.Fatalf("logs %v %v", logs, err)
	}
	if err := c.Call(ctx, "POST", "/api/jobs/"+j.ID+"/cancel", nil, nil); err != nil {
		t.Fatal(err)
	}
	if err := c.Call(ctx, "POST", "/api/workers/complete", result(r.Job, false), nil); err != nil {
		t.Fatal(err)
	}
	var snap Snapshot
	if err := c.Call(ctx, "GET", "/api/status?detail=full", nil, &snap); err != nil || snap.Jobs[0].State != "cancelled" {
		t.Fatalf("snapshot %v %v", snap, err)
	}
	rr := httptest.NewRecorder()
	req := httptest.NewRequest("GET", "/?jobs=recent&sections=jobs", nil)
	req.Header.Set("Authorization", "Bearer secret")
	API{Queue: q, Token: "secret"}.Handler().ServeHTTP(rr, req)
	if strings.Contains(rr.Body.String(), "<script>") || !strings.Contains(rr.Body.String(), "&lt;script&gt;") {
		t.Fatal("status HTML must escape job content")
	}

	// Status authentication shares this queue with the full control flow.
	h := API{Queue: q, Token: "test"}.Handler()
	for _, path := range []string{"/", "/api/status"} {
		for _, token := range []string{"", "wrong", "test"} {
			r := httptest.NewRequest("GET", path, nil)
			if token != "" {
				r.Header.Set("Authorization", "Bearer "+token)
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			want := 401
			if token == "test" {
				want = 200
			}
			if w.Code != want {
				t.Fatalf("%s auth: got %d want %d", path, w.Code, want)
			}
		}
	}
}
func TestAPIRejectsMalformedRequests(t *testing.T) {
	q, _ := fixture(t)
	h := API{Queue: q, Token: "secret"}.Handler()
	for _, body := range []string{`{"unknown":1}`, `{} {}`, strings.Repeat("x", (1<<20)+1)} {
		r := httptest.NewRequest("POST", "/api/jobs", strings.NewReader(body))
		r.Header.Set("Authorization", "Bearer secret")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		if w.Code != http.StatusBadRequest {
			t.Fatalf("status %d", w.Code)
		}
	}
	w := httptest.NewRecorder()
	API{Queue: q}.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/api/status", nil))
	if w.Code != http.StatusUnauthorized {
		t.Fatal("empty token must fail closed")
	}
}

func TestAPIJobReplyRedactsExecutionPayload(t *testing.T) {
	q, _ := fixture(t)
	s := spec("experiment")
	s.SubmissionKey = "projection-test"
	s.Logs = "keep"
	s.Run.Command = []string{"echo", "private-command"}
	s.Run.Env = map[string]string{"PRIVATE": "private-env", "MYCE_TOKEN": "private-token"}
	_, ref := retentionUpload(t, retentionClient(t, q), "submitted input")
	s.Files = FileManifest{"private-input.txt": ref}
	j := submit(t, q, s)
	if err := q.update(func() error {
		stored := q.touchJob(j.ID)
		stored.Spec.Args = []string{"private-args"}
		stored.Spec.Environment = Environment{LockFile: "/private/recipe.lock"}
		stored.EnvironmentRecipes = map[string]EnvironmentRecipe{"fake": {LockFile: "/private/recipe.lock"}}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer server.Close()
	// Metadata does not bypass the existing fleet-token read authorization.
	for _, token := range []string{"", "wrong"} {
		r := httptest.NewRequest("GET", "/api/jobs/"+j.ID, nil)
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		API{Queue: q, Token: "test"}.Handler().ServeHTTP(w, r)
		if w.Code != http.StatusUnauthorized || strings.Contains(w.Body.String(), "spec_projection") {
			t.Errorf("unauthorized GET: status=%d body=%s", w.Code, w.Body.String())
		}
	}
	var reply map[string]json.RawMessage
	c := Client{URL: server.URL, Token: "test"}
	if err := c.Call(context.Background(), "GET", "/api/jobs/"+j.ID, nil, &reply); err != nil {
		t.Fatal(err)
	}
	validateWireValue(t, compileWireSchema(t, "job-v1.schema.json"), reply)
	var projection SpecProjection
	if err := json.Unmarshal(reply["spec_projection"], &projection); err != nil {
		t.Fatal(err)
	}
	if !projection.Projected {
		t.Error("GET must explicitly mark spec as projected")
	}
	for _, field := range []string{"files", "run", "args", "environment"} {
		if !slices.Contains(projection.Omitted, field) {
			t.Errorf("GET did not declare omitted %s", field)
		}
	}
	var specView map[string]json.RawMessage
	if err := json.Unmarshal(reply["spec"], &specView); err != nil {
		t.Fatal(err)
	}
	if string(specView["submission_key"]) != `"projection-test"` || slices.Contains(projection.Omitted, "submission_key") {
		t.Error("GET must retain submission_key without declaring it omitted")
	}
	if string(specView["logs"]) != `"keep"` || slices.Contains(projection.Omitted, "logs") {
		t.Error("GET must retain logs policy without declaring it omitted")
	}
	var run map[string]json.RawMessage
	if raw, present := specView["run"]; present {
		if err := json.Unmarshal(raw, &run); err != nil {
			t.Fatal(err)
		}
	}
	for _, field := range []string{"command", "env"} {
		if _, exposed := run[field]; exposed {
			t.Errorf("GET exposed run.%s", field)
		}
	}
	if _, exposed := specView["files"]; exposed {
		t.Error("GET exposed submitted file references")
	}
	var compact json.RawMessage
	if err := c.Call(context.Background(), "GET", "/api/status", nil, &compact); err != nil {
		t.Fatal(err)
	}
	var compactStatus CompactStatus
	if err := json.Unmarshal(compact, &compactStatus); err != nil {
		t.Fatal(err)
	}
	if len(compactStatus.Jobs) != 1 || compactStatus.Jobs[0].Project != s.Project || compactStatus.Jobs[0].SubmissionKey != s.SubmissionKey {
		t.Fatal("default compact status lost job ownership")
	}
	if strings.Contains(string(compact), "private-token") || strings.Contains(string(compact), "private-input") {
		t.Fatal("default compact status disclosed execution payload")
	}
	// Only the CLI on a machine knows its own installed host; the queue
	// must never answer for it.
	if compactStatus.Local != (*CompactLocal)(nil) {
		t.Fatalf("queue filled the CLI's local field: %+v", compactStatus.Local)
	}
	var status Snapshot
	if err := c.Call(context.Background(), "GET", "/api/status?view=snapshot", nil, &status); err != nil {
		t.Fatal(err)
	}
	if len(status.Jobs) != 1 || status.Jobs[0].SpecProjection == nil {
		t.Fatal("status must declare its spec projection")
	}
	if slices.Contains(status.Jobs[0].SpecProjection.Omitted, "submission_key") || status.Jobs[0].Spec.SubmissionKey != s.SubmissionKey {
		t.Error("status must retain submission_key without declaring it omitted")
	}
	if status.Jobs[0].Spec.Logs != "keep" || slices.Contains(status.Jobs[0].SpecProjection.Omitted, "logs") {
		t.Error("status must retain logs policy without declaring it omitted")
	}
	q.mu.Lock()
	stored := q.s.Jobs[j.ID]
	unchanged := stored.Spec.Files["private-input.txt"] == ref && stored.Spec.Run.Env["MYCE_TOKEN"] == "private-token"
	q.mu.Unlock()
	if !unchanged {
		t.Fatal("projection changed submitted payload")
	}
	if _, exposed := specView["args"]; exposed {
		t.Error("GET exposed args")
	}
	if _, exposed := reply["environment_recipes"]; exposed {
		t.Error("GET exposed environment recipe")
	}
	body, _ := json.Marshal(reply)
	statusBody, _ := json.Marshal(status)
	for _, private := range []string{"private-command", "private-env", "private-token", "private-args", "/private/recipe.lock", "private-input.txt", ref.SHA256} {
		if strings.Contains(string(body), private) {
			t.Errorf("GET exposed %q", private)
		}
		if strings.Contains(string(statusBody), private) {
			t.Errorf("status exposed %q", private)
		}
	}
}
