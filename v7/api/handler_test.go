package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/contract/pinned"
)

func example(t *testing.T, name string) any {
	t.Helper()
	data, err := os.ReadFile("../../docs/schemas/examples/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func fixtureQueue() *fakeQueue {
	f := newFake()
	f.put(contract.Job{ID: "example-job-id", State: contract.StateQueued, Revision: 3, Spec: contract.Spec{
		Name: "example-job", Project: "example", SubmissionKey: "example-key",
		Run: contract.RunSpec{Command: []string{"echo", "secret-arg"}, Env: map[string]string{"K": "V"}}}})
	f.put(contract.Job{ID: "abc111", State: contract.StateSucceeded, Revision: 9})
	f.put(contract.Job{ID: "abc222", State: contract.StateRunning, Revision: 2})
	f.policy.Revision = 7
	return f
}

// Every consumer route answers with r6.77's status and error code for its
// documented cases; bodies with a documented example match it exactly.
func TestRouteTable(t *testing.T) {
	f := fixtureQueue()
	h := Handler(f, fakeBlobs{}, Options{Token: token, Fingerprint: "pin-1"})
	spec := `{"name":"n","project":"p","priority":"experiment","run":{"command":["true"]},"needs":{"platform":{"any":true},"memory_gb":1},"resumable":false}`
	sha := strings.Repeat("a", 64)
	for _, c := range []struct {
		call
		status  int
		code    string // error code, or "" for success
		example string // documented body to match exactly
	}{
		{call: call{method: "GET", path: "/api/ping"}, status: 200},
		{call: call{method: "POST", path: "/api/jobs", body: spec}, status: 200},
		{call: call{method: "POST", path: "/api/jobs", body: `{"project":"p","run":{"command":["true"]},"needs":{"platform":"cpu"}}`}, status: 200},
		{call: call{method: "POST", path: "/api/jobs", body: `{"project":"p","run":{"command":["true"]},"needs":{"platform":["fake","cpu"]}}`}, status: 200},
		{call: call{method: "POST", path: "/api/jobs", body: `{"project":"p","run":{"command":["true"]},"needs":{"platform":{"unknown":true}}}`}, status: 400, code: "request_invalid"},
		{call: call{method: "POST", path: "/api/jobs", body: `{"name":"n","bogus":1}`}, status: 400, code: "request_invalid"},
		{call: call{method: "POST", path: "/api/jobs", body: `{"name":"n","run":{"command":["true"],"bogus":1}}`}, status: 400, code: "request_invalid"},
		{call: call{method: "POST", path: "/api/jobs", body: strings.TrimSuffix(spec, "}") + `,"diagnostics":{"reports":[{"path":"junit.xml","format":"pytest-junit"}]}}`}, status: 200}, // r6.77's field
		{call: call{method: "POST", path: "/api/jobs", body: `{"name":"n","submission_key":"bad key!"}`}, status: 400, code: "submission_key_invalid", example: "error-submission-invalid.json"},
		{call: call{method: "POST", path: "/api/jobs", body: `{"name":"n","submission_key":7}`}, status: 400, code: "submission_key_invalid"},
		{call: call{method: "POST", path: "/api/jobs/notify", body: spec}, status: 400, code: "completion_target_invalid"},
		{call: call{method: "POST", path: "/api/jobs/notify", body: spec, header: map[string]string{contract.HeaderCompletionTarget: "agent-1"}}, status: 200},
		{call: call{method: "GET", path: "/api/jobs"}, status: 405, code: "request_method_invalid"},
		{call: call{method: "GET", path: "/api/jobs/example-unknown-id"}, status: 404, code: "job_unknown", example: "error-job-unknown.json"},
		{call: call{method: "GET", path: "/api/jobs/abc"}, status: 400, code: "job_id_ambiguous", example: "error-job-ambiguous.json"},
		{call: call{method: "GET", path: "/api/jobs/example-job-id"}, status: 200},
		{call: call{method: "GET", path: "/api/jobs/example-job-id/ledger?after=-1"}, status: 400, code: "job_ledger_cursor_invalid"},
		{call: call{method: "GET", path: "/api/jobs/example-job-id/ledger?after=2&limit=5"}, status: 200},
		{call: call{method: "GET", path: "/api/jobs/example-job-id/logs?after=x"}, status: 400, code: "job_logs_invalid_cursor"},
		{call: call{method: "GET", path: "/api/jobs/example-job-id/logs?after=4"}, status: 200},
		{call: call{method: "POST", path: "/api/jobs/example-job-id/notify", body: `{"project":"p","target":"agent-1"}`}, status: 200},
		{call: call{method: "POST", path: "/api/jobs/example-job-id/notify", body: `{"project":"p","target":"x/y"}`}, status: 400, code: "completion_target_invalid"},
		{call: call{method: "POST", path: "/api/jobs/example-job-id/pause", body: `{"reason":"later"}`}, status: 200},
		{call: call{method: "POST", path: "/api/jobs/example-job-id/resume", body: `{"if_revision":3}`}, status: 200},
		{call: call{method: "POST", path: "/api/jobs/example-job-id/cancel"}, status: 200, example: "cancel-queued.json"},
		{call: call{method: "POST", path: "/api/jobs/example-job-id/withdraw-replica"}, status: 200, example: "cancel-queued.json"},
		{call: call{method: "POST", path: "/api/jobs/cancel", body: `{"project":"example","submission_key":"example-key"}`}, status: 200, example: "cancel-absent.json"},
		{call: call{method: "POST", path: "/api/jobs/cancel", body: `{"project":"example","submission_key":""}`}, status: 400, code: "submission_key_invalid"},
		{call: call{method: "POST", path: "/api/wait", body: `{"ids":["example-job-id"]}`}, status: 200},
		{call: call{method: "POST", path: "/api/wait", body: `{"ids":[]}`}, status: 413, code: "wait_capacity_exceeded"},
		{call: call{method: "POST", path: "/api/wait", body: `{"ids":["example-job-id"],"seconds":9223372037}`}, status: 400, code: "request_invalid"},
		{call: call{method: "GET", path: "/api/status"}, status: 200},
		{call: call{method: "GET", path: "/api/status?sections=nonsense"}, status: 400, code: "status_query_invalid"},
		{call: call{method: "GET", path: "/"}, status: 200},
		{call: call{method: "POST", path: "/api/resolve", body: `{}`}, status: 404, code: "route_unknown"},
		{call: call{method: "POST", path: "/api/extensions", body: `{"name":"e","version":"1","purpose":"p","platforms":["cpu"],"memory_gb":1,"run":["true"],"digest":""}`}, status: 200},
		{call: call{method: "GET", path: "/api/extensions/" + sha}, status: 200},
		{call: call{method: "PUT", path: "/api/notify/receivers/example/agent", body: `{"url":"http://example.invalid/x"}`}, status: 400, code: "notify_receiver_invalid"},
		{call: call{method: "POST", path: "/api/files/uploads/", body: "x"}, status: 200},
		{call: call{method: "HEAD", path: "/api/files/blobs/" + sha}, status: 200},
		{call: call{method: "POST", path: "/api/files/preflight", body: `{}`}, status: 200},
		{call: call{method: "POST", path: "/api/files/input-claims", body: `{"project":"p","file":{"sha256":"` + sha + `","size_bytes":3}}`}, status: 200},
		{call: call{method: "GET", path: "/api/files/blobs/" + sha}, status: 200},
		{call: call{method: "PUT", path: "/api/policy", body: `{"expected_revision":3,"yaml":"tiers: []"}`}, status: 409, code: "policy_revision_conflict", example: "error-policy-revision.json"},
		{call: call{method: "PUT", path: "/api/policy", body: `{"yaml":"tiers: []"}`}, status: 400, code: "policy_invalid"},
		{call: call{method: "GET", path: "/api/policy"}, status: 200},
		{call: call{method: "POST", path: "/api/workers/checkin", body: `{"machine":"m","session":"s","version":"v7","sample":{"at":"2026-12-08T12:00:00Z","pools":null,"free_cpus":1,"disk":null,"owner":{"personal":false,"lending_on":false,"owner_here":false,"on_external":false,"cool":false,"pressure":false}},"attempts":[]}`}, status: 200},
		{call: call{method: "POST", path: "/api/workers/checkin", body: `{}`, header: map[string]string{contract.WorkerProtocolHeader: ""}}, status: 426, code: "worker_protocol_mismatch"},
		{call: call{method: "POST", path: "/api/workers/m1/leave", body: `{"now":true}`}, status: 200},
		{call: call{method: "POST", path: "/api/workers/m1/leave", body: `{"nwo":true}`}, status: 400, code: "request_invalid"},
		{call: call{method: "POST", path: "/api/hosts/m1/maintenance", body: `{"machine":"m2","off":true}`}, status: 400, code: "host_control_invalid"},
		{call: call{method: "POST", path: "/api/hosts/m1/maintenance", body: `{"off":true,"reason":"swap"}`}, status: 200},
		{call: call{method: "POST", path: "/api/hosts/m1/maintenance", body: `{"action":"profile","interactive_reserve_gb":8}`}, status: 200},
		{call: call{method: "POST", path: "/api/hosts/m1/maintenance", body: `{"off":true,"otp":true}`}, status: 400, code: "request_invalid"},
		{call: call{method: "GET", path: "/api/nowhere"}, status: 404, code: "route_unknown"},
	} {
		w := serve(h, c.call)
		if w.Code != c.status {
			t.Errorf("%s %s: status %d, want %d: %s", c.method, c.path, w.Code, c.status, w.Body)
			continue
		}
		if c.code != "" {
			if got := decodeBody(t, w)["code"]; got != c.code {
				t.Errorf("%s %s: code %v, want %s", c.method, c.path, got, c.code)
			}
		}
		if c.example != "" {
			var got any
			_ = json.Unmarshal(w.Body.Bytes(), &got)
			if want := example(t, c.example); !reflect.DeepEqual(got, want) {
				t.Errorf("%s %s:\n got %s\nwant %v", c.method, c.path, w.Body, want)
			}
		}
	}
	if got := f.submitted[len(f.submitted)-1].NotifyTarget; got != "agent-1" {
		t.Errorf("notify target %q", got)
	}
}

func TestWorkerReportDecoding(t *testing.T) {
	h := Handler(fixtureQueue(), fakeBlobs{}, Options{Token: token})
	for _, tc := range []struct {
		path, body string
		status     int
	}{
		{"/api/workers/checkin", `{"inventory":{"future_capability":true},"attempts":[{"deletion":{"future_proof":true}}]}`, 200},
		{"/api/workers/complete", `{"future_receipt":{}}`, 200},
		{"/api/workers/checkpoint", `{"future_receipt":{}}`, 200},
		{"/api/workers/log-batch", `{"future_cursor":1}`, 200},
		{"/api/workers/sleep", `{"future_reason":"test"}`, 200},
		{"/api/workers/checkin", `{"session":1,"future_capability":true}`, 400},
		{"/api/workers/checkin", `{"future_capability":}`, 400},
		{"/api/workers/checkin", `{} {}`, 400},
		{"/api/workers/checkin", `{} ]`, 400},
	} {
		w := serve(h, call{method: "POST", path: tc.path, body: tc.body})
		if w.Code != tc.status {
			t.Errorf("%s with %s: status %d, want %d: %s", tc.path, tc.body, w.Code, tc.status, w.Body)
		}
	}
}

type checkinRecorder struct {
	*fakeQueue
	received contract.Checkin
}

func (q *checkinRecorder) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	q.received = c
	return q.fakeQueue.Checkin(ctx, c)
}

func TestCheckinDeliveryHeader(t *testing.T) {
	q := &checkinRecorder{fakeQueue: fixtureQueue()}
	h := Handler(q, fakeBlobs{}, Options{Token: token})
	w := serve(h, call{
		method: "POST", path: "/api/workers/checkin",
		body:   `{"session":"original","round":1,"retry":true}`,
		header: map[string]string{contract.CheckinDeliveryHeader: "successor/2"},
	})
	if w.Code != 200 || q.received.Session != "original" || q.received.DeliverySession != "successor" || q.received.DeliveryNumber != 2 {
		t.Fatalf("check-in delivery lost at HTTP boundary: status %d, report %+v", w.Code, q.received)
	}
}

func TestPreflightToolsStayWithinWorkerReply(t *testing.T) {
	s := &server{}
	first, second := make(chan struct{}, 1), make(chan struct{}, 1)
	s.probes.Store(first, map[string][]string{"one": {"cc", "sh"}})
	s.probes.Store(second, map[string][]string{"one": {"cc"}, "two": {"icpx"}})
	reply := contract.CheckinReply{Tools: []string{"sh"}, Binding: &contract.CheckinBinding{Replayed: true}}
	s.checkTools("one", &reply)
	if !slices.Equal(reply.Tools, []string{"sh"}) || len(first) != 0 {
		t.Fatal("preflight modified a replayed check-in")
	}
	reply.Binding.Replayed = false
	s.checkTools("one", &reply)
	if !slices.Equal(reply.Tools, []string{"cc", "sh"}) || len(first) != 1 || len(second) != 1 {
		t.Fatalf("overlapping preflights: %+v", reply)
	}
	s.probes.Delete(first)
	s.probes.Store(second, map[string][]string{"one": {strings.Repeat("x", contract.ControlBytes)}})
	s.checkTools("one", &reply)
	if !reply.FitsControl() || !slices.Equal(reply.Tools, []string{"cc", "sh"}) {
		t.Fatal("preflight displaced the committed tool list")
	}
	s.probes.Store(first, map[string][]string{"three": nil})
	<-first
	s.checkTools("three", &reply)
	if len(first) != 1 || !slices.Equal(reply.Tools, []string{"cc", "sh"}) {
		t.Fatal("worker inventory alone must wake preflight without requesting an executable")
	}
}

func TestParityBindsEvidenceToGrantedKind(t *testing.T) {
	f := newFake()
	h := Handler(f, fakeBlobs{}, Options{Token: token})
	j := contract.Job{ID: "proof123", State: contract.StateSucceeded, Spec: contract.Spec{Project: "p"},
		ExecutionTarget: &contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"},
		Extension:       &contract.ExtensionSelection{Name: "demo"}}
	f.put(j)
	add := func(kind string, status int) {
		t.Helper()
		body, _ := json.Marshal(contract.ParityApproval{Project: "p", Work: "extension:demo", Evidence: "proof", Kind: kind})
		w := serve(h, call{method: "POST", path: "/api/parity", body: string(body)})
		if w.Code != status {
			t.Fatalf("kind %q: %d %s", kind, w.Code, w.Body)
		}
	}
	add("", 200)
	if len(f.parity) != 1 || f.parity[0].Kind != "linux/amd64/cuda" || f.parity[0].Evidence != j.ID {
		t.Fatalf("approval lost the actual kind or full ID: %+v", f.parity)
	}
	add("linux,x86", 200)
	add("*/amd64/cuda", 200)
	add("metal", 400)
	j.State = contract.StateFailed
	f.put(j)
	add("cuda", 400)
	j.State, j.Spec.Project = contract.StateSucceeded, "other"
	f.put(j)
	add("", 400)
	j.Spec.Project = contract.ExtensionCheckProject
	j.Spec.ExtensionCheck = json.RawMessage(`{"work":"extension:demo"}`)
	f.put(j)
	add("cuda", 200)
	j.Extension.Name = "other"
	f.put(j)
	add("", 400)
	if len(f.parity) != 4 {
		t.Fatal("refused evidence changed the registry")
	}
}

func TestJobReplyEmptiesRunAndWaitView(t *testing.T) {
	h := Handler(fixtureQueue(), fakeBlobs{}, Options{Token: token})
	body := decodeBody(t, serve(h, call{method: "GET", path: "/api/jobs/example-job-id"}))
	if run := body["spec"].(map[string]any)["run"]; !reflect.DeepEqual(run, map[string]any{}) {
		t.Errorf("spec.run = %v", run)
	}
	wait := decodeBody(t, serve(h, call{method: "GET", path: "/api/jobs/abc2?view=wait"}))
	if len(wait) != 2 || wait["id"] != "abc222" || wait["state"] != "running" {
		t.Errorf("wait view of a running job = %v", wait)
	}
	done := decodeBody(t, serve(h, call{method: "GET", path: "/api/jobs/abc1?view=wait"}))
	if done["revision"] != float64(9) {
		t.Errorf("wait view of a finished job is not the full job: %v", done)
	}
}

// Private causes stay private: an untyped error is request_failed, stale is
// 409, and a typed refusal keeps its Retry-After.
func TestErrorEnvelope(t *testing.T) {
	f := fixtureQueue()
	h := Handler(f, fakeBlobs{}, Options{Token: token})
	for _, c := range []struct {
		err    error
		status int
		code   string
		retry  string
	}{
		{errors.New("disk /private/path failed with " + token), 500, "request_failed", ""},
		{fmt.Errorf("wrapped: %w", contract.ErrStale), 409, "request_stale", ""},
		{&contract.APIError{Status: 507, Code: "file_store_capacity", Message: "need 5 GiB", RetryAfter: 1500 * time.Millisecond}, 507, "file_store_capacity", "2"},
		{&contract.APIError{Code: "job_platform_invalid", Message: "bad platform", Field: "needs.platform"}, 400, "job_platform_invalid", ""},
		{&contract.APIError{Status: 500, Code: "Not Snake", Message: "private " + token}, 500, "request_failed", ""},
	} {
		f.errs["Checkin"] = c.err
		w := serve(h, call{method: "POST", path: "/api/workers/checkin", body: `{"machine":"m"}`})
		body := decodeBody(t, w)
		if w.Code != c.status || body["code"] != c.code || w.Header().Get("Retry-After") != c.retry {
			t.Errorf("%v: %d %v retry %q", c.err, w.Code, body, w.Header().Get("Retry-After"))
		}
		if strings.Contains(w.Body.String(), "private") || strings.Contains(w.Body.String(), token) {
			t.Errorf("private cause leaked: %s", w.Body)
		}
	}
}

// Unauthenticated requests get 401 everywhere except the invite redemption;
// the page offers Basic and the status routes accept it.
func TestAuthentication(t *testing.T) {
	join := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusTeapot) })
	h := Handler(fixtureQueue(), fakeBlobs{}, Options{Token: token, Join: join, Fleet: join, Dev: join})
	for _, route := range allRoutes() {
		method, path, _ := strings.Cut(route, " ")
		for _, auth := range []string{"", "Bearer wrong", "Basic " + basic("myce", "wrong")} {
			w := serve(h, call{method: method, path: path, body: "{}", header: map[string]string{"Authorization": auth}})
			if route == contract.RouteRedeem || route == contract.RouteClaim {
				if w.Code != http.StatusTeapot {
					t.Errorf("%s did not reach the join handler: %d", route, w.Code)
				}
				continue
			}
			if w.Code != 401 || decodeBody(t, w)["code"] != "authentication_required" {
				t.Errorf("%s with %q: %d %s", route, auth, w.Code, w.Body)
			}
		}
	}
	page := serve(h, call{method: "GET", path: "/", header: map[string]string{"Authorization": ""}})
	if !strings.HasPrefix(page.Header().Get("WWW-Authenticate"), "Basic") {
		t.Error("page does not offer Basic")
	}
	for _, path := range []string{"/", "/api/status"} {
		if w := serve(h, call{method: "GET", path: path, header: map[string]string{"Authorization": "Basic " + basic("myce", token)}}); w.Code != 200 {
			t.Errorf("Basic on %s: %d", path, w.Code)
		}
	}
	if w := serve(h, call{method: "GET", path: "/api/policy", header: map[string]string{"Authorization": "Basic " + basic("myce", token)}}); w.Code != 401 {
		t.Errorf("Basic accepted outside status: %d", w.Code)
	}
	if w := serve(Handler(fixtureQueue(), fakeBlobs{}, Options{}), call{method: "GET", path: "/api/ping", header: map[string]string{"Authorization": "Bearer "}}); w.Code != 401 {
		t.Errorf("empty token accepted: %d", w.Code)
	}
}

func basic(user, password string) string {
	r, _ := http.NewRequest("GET", "/", nil)
	r.SetBasicAuth(user, password)
	return strings.TrimPrefix(r.Header.Get("Authorization"), "Basic ")
}

// allRoutes lists every contract route with sample path values.
func allRoutes() []string {
	sha := strings.Repeat("b", 64)
	out := []string{}
	for _, r := range []string{
		contract.RoutePing, contract.RouteSubmit, contract.RouteSubmission, contract.RouteSubmitNotify, contract.RouteReplicas, contract.RouteJob, contract.RouteJobLedger,
		contract.RouteJobLogs, contract.RouteAttachNotify, contract.RoutePriority, contract.RoutePause, contract.RouteResume, contract.RouteCancel, contract.RouteWithdrawReplica, contract.RouteCancelKey,
		contract.RouteWait, contract.RouteStatus, contract.RouteStatusPage, contract.RouteWatch, contract.RouteHealth, contract.RouteIdleRelease, contract.RouteResolve, contract.RoutePortability,
		contract.RouteExtensionAdd, contract.RouteExtensionGet, contract.RouteReceiver, contract.RouteBlob, contract.RouteReuseFiles,
		contract.RouteInputClaim, contract.RoutePreflight, contract.RouteCheckin, contract.RouteCheckinHint, contract.RouteComplete,
		contract.RoutePipelinePull, contract.RoutePipelineSettle,
		contract.RoutePrefetch,
		contract.RouteCheckpoint, contract.RouteLogBatch, contract.RouteSleep, contract.RouteLeave, contract.RouteHostOff,
		contract.RouteHostState, contract.RoutePolicyGet, contract.RoutePolicySet, contract.RouteParityList, contract.RouteParityAdd,
		contract.RouteParityDel, contract.RouteInvite, contract.RouteRedeem, contract.RouteClaim, contract.RouteRelease, contract.RouteReleaseSet, contract.RouteArtifact,
	} {
		r = strings.NewReplacer("{id}", "example-job-id", "{hash}", sha, "{digest}", sha, "{project}", "p", "{name}", "n").Replace(r)
		out = append(out, r)
	}
	return append(out, "GET /", "POST "+contract.RouteUploads, "POST /api/dev/clock/advance")
}

func TestSubmissionRefusalsLogged(t *testing.T) {
	var logs bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(previous) })
	f := fixtureQueue()
	h := Handler(f, fakeBlobs{}, Options{Token: token})

	send := func(path, body string, status int) {
		t.Helper()
		w := serve(h, call{method: "POST", path: path, body: body})
		if w.Code != status {
			t.Fatalf("%s: %d, want %d: %s", path, w.Code, status, w.Body)
		}
	}
	rejected := `{"run":{"command":["private-command"]},"advanced":{"keep_on_failure":123},"project":"example\nproject","submission_key":"first-key"}`
	send("/api/jobs", rejected, 400)
	send("/api/jobs/notify", strings.Replace(rejected, "first-key", "second-key", 1), 400)
	send("/api/jobs/notify", `{"project":"example","submission_key":"notify-key"}`, 400)
	f.errs["Submit"] = errors.New("private failure: private-file.txt")
	send("/api/jobs", `{"project":"example","submission_key":"error-key"}`, 500)
	send("/api/jobs", `{"project":"partial","submission_key":"partial-key",`, 400)

	got := logs.String()
	for _, want := range []string{
		`status=400 code=request_invalid field="Spec.advanced.keep_on_failure" project="example\nproject" submission_key="first-key" count=1`,
		`status=400 code=completion_target_invalid field="" project="example" submission_key="notify-key" count=1`,
		`status=500 code=request_failed field="" project="example" submission_key="error-key" count=1`,
		`status=400 code=request_invalid field="" project="" submission_key="" count=1`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("log missing %q:\n%s", want, got)
		}
	}
	if strings.Count(got, "\n") != 4 {
		t.Errorf("want four refusal lines, got:\n%s", got)
	}
	for _, private := range []string{"private-command", "private-file.txt", "partial", "second-key"} {
		if strings.Contains(got, private) {
			t.Errorf("log contains %q", private)
		}
	}
}

func TestSubmissionRefusalCounts(t *testing.T) {
	var refusals submissionRefusals
	group := refusalGroup{project: "example", code: "request_invalid", field: "field"}
	now := time.Unix(100, 0)
	for _, step := range []struct {
		elapsed time.Duration
		want    uint64
	}{
		{0, 1},
		{time.Second, 0},
		{59 * time.Second, 0},
		{time.Minute, 3},
		{time.Minute + time.Second, 0},
		{2 * time.Minute, 2},
	} {
		if got := refusals.count(group, now.Add(step.elapsed)); got != step.want {
			t.Errorf("at %v: count = %d, want %d", step.elapsed, got, step.want)
		}
	}
}

func TestSubmissionShorthandsKeepStrictObjects(t *testing.T) {
	h := Handler(fixtureQueue(), fakeBlobs{}, Options{Token: token})
	for _, body := range []string{
		`{"keep_on_failure":[{"path":"failure.json","unknown":true}]}`,
		`{"advanced":{"keep_on_failure":[{"path":"failure.json","unknown":true}]}}`,
		`{"diagnostics":{"reports":["failure.json"]}}`,
		`{"environment":{"name":"tools","unknown":true}}`,
	} {
		w := serve(h, call{method: "POST", path: "/api/jobs", body: body})
		if w.Code != 400 || w.Header().Get("X-Myce-Error-Code") != contract.CodeRequestInvalid {
			t.Errorf("body %s: %d %s", body, w.Code, w.Body)
		}
	}
}

// No response body, header or log line ever contains the token, whatever
// the route and whatever the queue's error text says.
func TestTokenNeverLeaves(t *testing.T) {
	var logs bytes.Buffer
	log.SetOutput(&logs)
	defer log.SetOutput(os.Stderr)
	f := fixtureQueue()
	f.view = statusFixture()
	h := Handler(f, fakeBlobs{}, Options{Token: token})
	scan := func(label string, w interface {
		Header() http.Header
	}, body string) {
		if strings.Contains(body, token) || strings.Contains(fmt.Sprint(w.Header()), token) {
			t.Errorf("%s leaked the token", label)
		}
	}
	for _, leak := range []error{nil, errors.New("open " + token), &contract.APIError{Status: 503, Code: "bad Code", Message: token}} {
		for name := range methodNames(f) {
			f.errs[name] = leak
		}
		for _, route := range allRoutes() {
			method, path, _ := strings.Cut(route, " ")
			for _, auth := range []string{"Bearer " + token, "Bearer " + token + "x", ""} {
				w := serve(h, call{method: method, path: path, body: "{}", header: map[string]string{"Authorization": auth}})
				scan(route, w, w.Body.String())
			}
		}
	}
	if strings.Contains(logs.String(), token) {
		t.Error("a log line holds the token")
	}
}

// Round-9 blocking 4: no reply carries a submitted job's execution payload,
// as r6.77's status projection never did. A secret-looking argument and
// environment value in every private place stays out of every route's
// reply, the submit reply included.
func TestSubmittedSecretsNeverInAReply(t *testing.T) {
	const arg, env = "--token=arg-secret-7f3a", "env-secret-9c1d"
	port := 8080
	secret := contract.Spec{Name: "example-job", Project: "example", SubmissionKey: "example-key",
		Run: contract.RunSpec{Command: []string{"train", arg}, Env: map[string]string{"API_KEY": env},
			Sidecars: []contract.Sidecar{{Name: "s", Command: []string{"serve", arg}, Env: map[string]string{"K": env}, Port: &port}}},
		Execution: &contract.ExecutionSpec{Main: contract.ExecutionMember{Command: []string{"main", arg}, Env: map[string]string{"K": env}},
			Sidecars: []contract.Sidecar{{Name: "x", Command: []string{"side", arg}, Env: map[string]string{"K": env}}}},
		Args:           []string{arg},
		FanOut:         &contract.FanOut{Pieces: []contract.FanOutPiece{{Key: "a", Args: []string{arg}}}},
		Inputs:         map[string]string{"in": arg},
		Environment:    contract.Environment{Files: map[string][]byte{"pixi.toml": []byte(env)}},
		ExtensionCheck: json.RawMessage(`{"work": "w", "directory": "` + env + `"}`),
	}
	f := fixtureQueue()
	j, _ := f.find("example-job-id")
	j.Spec = secret
	f.put(j)
	f.view = statusFixture()
	f.view.Jobs = append(f.view.Jobs, j)
	h := Handler(f, fakeBlobs{}, Options{Token: token})
	check := func(label, body string) {
		if strings.Contains(body, arg) || strings.Contains(body, env) {
			t.Errorf("%s reply carries a submitted secret: %s", label, body)
		}
	}
	for _, route := range append(allRoutes(), "GET /api/jobs/example-job-id?view=wait", "GET /api/status?jobs=all&full=1", "GET /?jobs=all") {
		method, path, _ := strings.Cut(route, " ")
		body := "{}"
		if route == contract.RouteWait {
			body = `{"ids":["example-job-id"]}`
		}
		w := serve(h, call{method: method, path: path, body: body})
		if (strings.HasSuffix(path, "/pause") || strings.HasSuffix(path, "/resume") || route == contract.RouteWait) && w.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", route, w.Code, w.Body)
		}
		check(route, w.Body.String())
	}
	sub, _ := json.Marshal(secret)
	w := serve(h, call{method: "POST", path: "/api/jobs", body: string(sub)})
	if w.Code != http.StatusOK {
		t.Fatalf("submit: %d %s", w.Code, w.Body)
	}
	check("submit", w.Body.String())
	body := decodeBody(t, serve(h, call{method: "GET", path: "/api/jobs/example-job-id"}))
	spec := body["spec"].(map[string]any)
	if spec["submission_key"] != "example-key" || spec["extension_check"].(map[string]any)["work"] != "w" || body["spec_projection"] == nil {
		t.Errorf("projection lost a kept field or its marker: %v", body)
	}
}

// Every spec field a reply drops is listed in SpecOmitted, so a new spec
// field is classified before it can reach a reply.
func TestSpecOmittedNamesEveryDroppedField(t *testing.T) {
	var full contract.Spec
	v := reflect.ValueOf(&full).Elem()
	for i := range v.NumField() {
		fill(v.Field(i))
	}
	full.ExtensionCheck = json.RawMessage(`{"work": "w", "directory": "d"}`)
	pub := reflect.ValueOf(contract.Job{Spec: full}.Public().Spec)
	var want []string
	for i := range v.NumField() {
		name, _, _ := strings.Cut(v.Type().Field(i).Tag.Get("json"), ",")
		switch {
		case name == "extension_check":
			want = append(want, "extension_check.*")
		case pub.Field(i).IsZero():
			want = append(want, name)
		}
	}
	slices.Sort(want)
	if !slices.Equal(want, contract.SpecOmitted) {
		t.Fatalf("SpecOmitted = %q, want %q", contract.SpecOmitted, want)
	}
}

// fill makes v non-zero.
func fill(v reflect.Value) {
	switch v.Kind() {
	case reflect.String:
		v.SetString("x")
	case reflect.Bool:
		v.SetBool(true)
	case reflect.Int, reflect.Int64:
		v.SetInt(1)
	case reflect.Float64:
		v.SetFloat(1)
	case reflect.Slice:
		v.Set(reflect.MakeSlice(v.Type(), 1, 1))
	case reflect.Map:
		m := reflect.MakeMap(v.Type())
		m.SetMapIndex(reflect.ValueOf("x").Convert(v.Type().Key()), reflect.Zero(v.Type().Elem()))
		v.Set(m)
	case reflect.Pointer:
		v.Set(reflect.New(v.Type().Elem()))
	case reflect.Struct:
		fill(v.Field(0))
	}
}

func methodNames(q contract.Queue) map[string]bool {
	out := map[string]bool{}
	ty := reflect.TypeOf(q)
	for i := range ty.NumMethod() {
		out[ty.Method(i).Name] = true
	}
	return out
}

// GET /api/ping answers while every queue call is blocked, and reports the
// blocked calls as waiting with no new releases.
func TestPingAnswersWhileQueueBlocks(t *testing.T) {
	f := fixtureQueue()
	h := Handler(f, fakeBlobs{}, Options{Token: token, Fingerprint: "pin-1"})
	serve(h, call{method: "GET", path: "/api/jobs/example-job-id"})
	f.block = make(chan struct{})
	defer close(f.block)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, path := range []string{"/api/status", "/api/jobs/example-job-id"} {
		go func() {
			r, _ := http.NewRequestWithContext(ctx, "GET", path, nil)
			r.Header.Set("Authorization", "Bearer "+token)
			h.ServeHTTP(discard{}, r)
		}()
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		w := serve(h, call{method: "GET", path: "/api/ping"})
		body := decodeBody(t, w)
		p := body["queue_progress"].(map[string]any)
		if body["version"] != float64(1) || body["fingerprint"] != "pin-1" || p["releases"] != float64(1) {
			t.Fatalf("ping = %v", body)
		}
		if p["waiting"] == float64(2) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("blocked calls never showed as waiting: %v", body)
		}
		time.Sleep(time.Millisecond)
	}
}

type discard struct{}

func (discard) Header() http.Header         { return http.Header{} }
func (discard) Write(b []byte) (int, error) { return len(b), nil }
func (discard) WriteHeader(int)             {}

func TestBodyLimitsAndStrictDecoding(t *testing.T) {
	h := Handler(fixtureQueue(), fakeBlobs{}, Options{Token: token})
	big := `{"name":"` + strings.Repeat("x", maxBody) + `"}`
	if w := serve(h, call{method: "POST", path: "/api/jobs", body: big}); w.Code != 413 || decodeBody(t, w)["code"] != "request_too_large" {
		t.Errorf("oversized body: %d %.200s", w.Code, w.Body)
	}
	w := serve(h, call{method: "POST", path: "/api/jobs/x/pause", body: `{"reason":"r","extra":true}`})
	if body := decodeBody(t, w); w.Code != 400 || body["field"] != "extra" {
		t.Errorf("unknown field: %d %v", w.Code, body)
	}
	if w := serve(h, call{method: "POST", path: "/api/jobs/x/pause", body: `{"reason":"r"} {}`}); w.Code != 400 {
		t.Errorf("two JSON values accepted: %d", w.Code)
	}
	if w := serve(h, call{method: "POST", path: "/api/jobs/x/pause", body: `{"reason":"r"}]`}); w.Code != 400 {
		t.Errorf("trailing delimiter accepted: %d", w.Code)
	}
}

func TestAdviceAndReceiverRegistration(t *testing.T) {
	f := fixtureQueue()
	var saw []byte
	resolve := func(ctx context.Context, body []byte, v contract.View) (any, error) {
		saw = body
		return map[string]any{"targets": []string{"linux/amd64/cuda"}}, nil
	}
	receiver := newReceiver(t)
	h := Handler(f, fakeBlobs{}, Options{Token: token, Resolve: resolve, NotifyAllow: []string{"127.0.0.0/8"}})
	if w := serve(h, call{method: "POST", path: "/api/resolve", body: `{"spec":{}}`}); w.Code != 200 || string(saw) != `{"spec":{}}` {
		t.Errorf("resolve: %d %s, body passed %q", w.Code, w.Body, saw)
	}
	w := serve(h, call{method: "PUT", path: "/api/notify/receivers/example/agent", body: `{"url":"` + receiver.url + `"}`})
	if w.Code != 200 || strings.Contains(w.Body.String(), receiver.url) || f.receivers["example/agent"].URL != receiver.url {
		t.Fatalf("register: %d %s", w.Code, w.Body)
	}
	if w := serve(h, call{method: "PUT", path: "/api/notify/receivers/example/agent", body: `{"url":"` + receiver.url + `"}`}); w.Code != 200 {
		t.Fatalf("re-register: %d %s", w.Code, w.Body)
	}
	if got := receiver.events(); len(got) != 0 {
		t.Fatalf("registration sent non-job webhooks: %+v", got)
	}
}

// A job reply with every field set, nested ones included, satisfies the
// published job reply schema. A field
// added to contract.Job must be set here, so its shape is checked too.
func TestEveryJobFieldSatisfiesJobReplySchema(t *testing.T) {
	at := t0
	buildSeconds, commandSeconds := 2.5, 1.5
	code, gen := 3, int64(2)
	ref := contract.FileRef{SHA256: strings.Repeat("a", 64), SizeBytes: 1}
	release, key, id := "pending", "k", "full-job-id"
	whole := true
	hold := contract.Reason{Code: contract.ReasonUpstream, Owner: contract.OwnerMycelium, Clears: "the producer finishes", By: &at, Next: "wait", Detail: "d", Machine: "m1"}.Hold()
	j := contract.Job{
		PipelineTasks: map[string]map[string]string{"task": {"stage": "job-id"}},
		Pipeline: &contract.PipelineJob{Pipeline: "pipeline-id", Stage: "stage", Task: "task", TaskID: "task-id", ReadyAt: &at,
			Attempts: []contract.PipelineTaskAttempt{{Replica: contract.AttemptRef{Job: "resident", Attempt: 1},
				Machine: "m1", LeasedAt: at, DeletedAt: &at, Timing: contract.PipelineTiming{InputReadyAt: &at, StartedAt: &at, FinishedAt: &at}}}},
		ID: id, State: contract.StateFailed, Revision: 4, Reason: "exit 3", DiagnosticCode: "command_exit",
		EnvironmentPreparation: &contract.EnvironmentPreparation{Machine: "m1", State: contract.EnvironmentFailed, Detail: "build failed", RetryAt: &at},
		VariantAdvice:          []string{"test another variant"},
		Portability: &contract.JobPortability{FleetMachines: 2, EligibleMachines: 1, Blocked: []contract.PortabilityBlock{
			{Machine: "m2", Cause: contract.CapacityPin, Idle: true, Targets: []contract.ExecutionTarget{{OS: "linux", Arch: "amd64", Platform: "cpu"}},
				Placement: []contract.PortabilityPlacement{{Field: "allowed_machines", Unreasoned: true}}},
		}},
		PieceHolds: []contract.PieceHold{{Count: 2, Hold: *hold}}, Hold: hold, Next: "resolve the blockers before retrying",
		Queued: at, WaitingSince: at, Front: 1, Attempt: 2, Starts: 2, Losses: 1, InfrastructureRetries: 1, PreemptionCount: 1,
		Timing:  &contract.JobTiming{ElapsedSeconds: 20, CommandStarts: 2, LastRunSeconds: &buildSeconds, InterruptedSeconds: &buildSeconds, Preemptions: 1},
		Machine: "m1", Session: "s1", AllocatedDevices: []string{"cuda:0"}, AssignedAt: &at, StartedAt: &at, WorkerStartedAt: &at, FinishedAt: &at, CancelledAt: &at,
		ExecutionTarget:     &contract.ExecutionTarget{OS: "linux", Arch: "amd64", Platform: "cuda"},
		LastWaitReason:      contract.ReasonWaitingForRoom,
		StartLatencySeconds: 1.5, Progress: gen, ReleaseConfirmed: true, ExitCode: &code, DeviceExclusive: &whole,
		Extension: &contract.ExtensionSelection{Name: "x", Version: "1", Digest: strings.Repeat("b", 64)},
		ApplicationProgress: &contract.ApplicationProgress{CadenceSeconds: 30, Completed: 3, Total: 4, Unit: "records", Attempt: 2, Machine: "m1", Session: "s1",
			ReceivedAt: at, UpdatedAt: at, AgeSeconds: 5, Stale: true, StageIndex: &code, StageCount: &code, TotalWorkKnown: true},
		CheckpointWarning: "Checkpoint uploads are blocked. Last accepted checkpoint was 1m ago.",
		ExecutionCause:    &contract.Cause{Operation: "environment", Class: "host", Code: contract.CauseEnvironmentBuildFailed, DetailCode: contract.BuildDiagnosticBackend, BuildSeconds: &buildSeconds, ExitCode: &code},
		WorkerSetup: &contract.WorkerSetup{StagingSeconds: 0.25, PreparationSeconds: 1.25, StagedBytes: 4096,
			Phases: contract.SetupPhases{
				Environment:  contract.EnvironmentSetup{Wait: 5 * time.Millisecond, Install: time.Second, Activate: 30 * time.Millisecond, Publish: 20 * time.Millisecond},
				SlowestInput: contract.InputSetup{Bytes: 4096, Wait: time.Millisecond, Fetch: 200 * time.Millisecond, Total: 225 * time.Millisecond},
			}},
		ResultTiming:    &contract.ResultTiming{CommandSeconds: &commandSeconds, UploadSeconds: 0.5, WorkerFinishSeconds: 0.25, QueueFinishSeconds: 0.125},
		Disk:            &contract.DiskUse{ReadBytes: 1, WriteBytes: 2, Reads: 3, Writes: 4, StallSeconds: 0.5},
		Beside:          &contract.Load{Cores: 1.5, DiskBytesPerSecond: 2.5},
		CPU:             &contract.CPUUse{Seconds: 1.5, WaitedSeconds: 0.5},
		EnvironmentView: &contract.EnvironmentView{Method: "apfs_clonefile", Duration: time.Second},
		OutputRefs:      contract.FileManifest{"out": ref}, FilesExpired: true,
		RebuiltBy:         []contract.RebuiltBy{{Form: "darwin/arm64/metal/1/gpu-from-cuda", Program: "p", Version: "v", Pieces: []string{"a"}, Refused: "different"}},
		ResumeFiles:       &contract.FileCheckpoint{Generation: gen, Files: contract.FileManifest{"generation-2/w": ref}},
		CheckpointNotices: []string{"Save 3 was not kept. Save 2 was kept."},
		Checkpoint:        "", Pause: &contract.JobPause{Reason: "hold", Until: &at, Parent: "p"}, PauseRevision: 1,
		Copies:            []contract.AttemptCopy{{Attempt: 1, Machine: "m0", Session: "s0", Progress: 1, ReleaseConfirmed: true}},
		Dependency:        &contract.DependencyState{Job: "producer", Piece: "a", State: "ready", ReadyAt: &at, Execution: contract.AttemptRef{Job: "producer", Attempt: 1}, Files: contract.FileManifest{"in": ref}, RebuiltBy: []contract.RebuiltBy{{Form: "darwin/arm64/metal/1/gpu-from-cuda"}}},
		FanOut:            &contract.FanOutState{Next: 1, Children: []string{"c1"}},
		Batch:             &contract.BatchState{Parent: "p", Pieces: []contract.FanOutPiece{{Key: "a"}}, Concurrency: 1},
		Cancellation:      &contract.Cancellation{JobID: &id, Project: "p", SubmissionKey: &key, State: "cancelled", WillNotRun: true, Release: &release, AcknowledgedAt: &at},
		CancellationScope: &contract.CancellationScope{Pieces: []contract.CancellationPiece{}, Members: []contract.CancellationMember{}},
		MemoryAttempts:    []contract.AttemptMemory{{Attempt: 2, Machine: "m1", Session: "s1", MemoryPeak: &contract.MemoryPeak{HostGB: 1, DeviceGB: 2}}},
		KeptFiles:         map[int]contract.FileManifest{1: {"kept/log": ref}},
		WorkerDataDeletions: map[int]contract.DeletionReceipt{
			2: {Machine: "m1", At: at, Verified: true, Removed: []string{"attempt_tree", "custody_payload"}},
			3: {Machine: "m0", At: at, Verified: true, NothingHeld: true, Removed: []string{}},
		},
		WorkerDataPending: map[int]string{1: "m0"},
		ReleasedAttempts:  map[int]string{2: "m1", 3: "m0"},
		SpecProjection:    &contract.SpecProjection{Projected: true, Omitted: []string{"run"}},
		ReplicaHostLimit:  2,
		CompletionTarget:  "receiver",
		Stall:             &contract.Stall{QuietSeconds: 60, WaitedSeconds: 60, LongestRunSeconds: 10, Runs: 3, Machine: "m1", Pieces: 1, Piece: "a", Upstream: "producer"},
		QuietSeconds:      60,
		WaitedSeconds:     60,
		StaysWhy:          "it has a sidecar",
		Spec: contract.Spec{Name: "n", Project: "p", JobPriority: "urgent", Priority: "experiment", Class: "experiment", SubmissionKey: key, Resumable: true,
			PlacementCost:  &contract.PlacementCost{Version: 2, Rows: []contract.PlacementTime{{}, {HostPeers: 1}}},
			Needs:          contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cuda"}}, MemoryGB: 1},
			ExtensionCheck: json.RawMessage(`{"work":"extension:x","directory":"private/dir","timeout":"1h"}`)},
	}
	v := reflect.ValueOf(j)
	for i := range v.NumField() {
		if f := v.Type().Field(i); f.Name != "Checkpoint" && v.Field(i).IsZero() {
			t.Errorf("set Job.%s in this test so its reply shape is checked", f.Name)
		}
	}
	f := newFake()
	f.put(j)
	h := Handler(f, fakeBlobs{}, Options{Token: token})
	w := serve(h, call{method: "GET", path: "/api/jobs/" + id})
	if w.Code != http.StatusOK {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	if err := pinned.Check(pinned.Job, w.Body.Bytes()); err != nil {
		t.Fatalf("%v\n%s", err, w.Body)
	}
	if strings.Contains(w.Body.String(), "private/dir") {
		t.Fatalf("reply carries the extension check's directory: %s", w.Body)
	}
}
