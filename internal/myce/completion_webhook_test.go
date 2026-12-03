package myce

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeReceiver struct {
	mu     sync.Mutex
	status int
	events []map[string]any
}

func (f *fakeReceiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var event map[string]any
	body, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(body, &event)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, event)
	w.WriteHeader(f.status)
}

func (f *fakeReceiver) set(status int) { f.mu.Lock(); f.status = status; f.mu.Unlock() }
func (f *fakeReceiver) last() map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.events[len(f.events)-1]
}

func (f *fakeReceiver) received() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.events)
}

func httpCode(err error) string {
	var api *HTTPError
	if errors.As(err, &api) {
		return api.Code
	}
	return ""
}

// One path: a project registers its receiver through the API (canary first),
// the queue delivers the terminal event, and failures become an owner-facing
// finding on the job and in status until the owner re-registers.
func TestNotifyReceiverRegistrationDeliveryAndFinding(t *testing.T) {
	q, clock := fixture(t)
	q.notifyDestinations.loopback = true // as in myce dev; the default denies it
	receiver := &fakeReceiver{status: http.StatusInternalServerError}
	server := httptest.NewServer(receiver)
	defer server.Close()
	api := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer api.Close()
	c := Client{URL: api.URL, Token: "test"}
	ctx := t.Context()
	secret := server.URL + "/hook/secret-token"

	if _, err := c.RegisterNotifyReceiver(ctx, "test", "orch", "http://example.com/hook"); httpCode(err) != "notify_receiver_invalid" {
		t.Fatal("plain HTTP off loopback accepted", err)
	}
	if _, err := c.RegisterNotifyReceiver(ctx, "test", "orch", secret); httpCode(err) != "notify_canary_failed" || strings.Contains(err.Error(), "secret-token") {
		t.Fatal("failed canary registered or leaked the URL", err)
	}
	if receiver.last()["status"] != "canary" {
		t.Fatal("canary event shape", receiver.last())
	}
	notifyCtx := WithCompletionTarget(ctx, "orch")
	if _, err := c.Submit(notifyCtx, spec("experiment")); httpCode(err) != "completion_target_unknown" {
		t.Fatal("unregistered target accepted", err)
	}

	receiver.set(http.StatusOK)
	receipt, err := c.RegisterNotifyReceiver(ctx, "test", "orch", secret)
	if err != nil || receipt.Canary != "delivered" || receipt.Name != "orch" {
		t.Fatal("registration", receipt, err)
	}
	j, err := c.Submit(notifyCtx, spec("experiment"))
	if err != nil || j.Notify == nil || j.Notify.Target != "orch" || j.Completion != nil {
		t.Fatal("submission binding", j, err)
	}

	receiver.set(http.StatusNotFound)
	cancelAck(t, q, j.ID)
	q.mu.Lock()
	q.buildCompletionIndex()
	q.mu.Unlock()
	if err := q.deliverCompletionWebhook(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	deliveryID := receiver.last()["delivery_id"]
	if deliveryID != "job-completion/"+j.ID || receiver.last()["status"] != "cancelled" {
		t.Fatal("event", receiver.last())
	}
	raw := map[string]json.RawMessage{}
	if err := c.Call(ctx, http.MethodGet, "/api/jobs/"+j.ID, nil, &raw); err != nil {
		t.Fatal(err)
	}
	if _, old := raw["completion"]; old || strings.Contains(string(raw["notify"]), "secret-token") {
		// A previous client claims only when it sees "completion"; without
		// it, that client runs its own notifier and never calls the queue.
		t.Fatal("reply exposes the stored binding", raw)
	}
	got, err := c.GetJob(ctx, j.ID)
	if err != nil || got.Notify.State != "retrying" || got.Finding == nil || got.Finding.Code != "notify_retrying" || !strings.Contains(got.Finding.What, "HTTP 404") {
		t.Fatal("retrying finding", got.Notify, got.Finding, err)
	}
	for range completionWebhookAttempts {
		clock.Advance(time.Hour)
		if err := q.deliverCompletionWebhook(ctx, j.ID); err != nil {
			t.Fatal(err)
		}
	}
	got, _ = c.GetJob(ctx, j.ID)
	if got.Notify.State != "failed" || got.Notify.Failures != completionWebhookAttempts || got.Finding.Code != "notify_failed" || !strings.Contains(got.Finding.Action, "myce notify set orch --project test") {
		t.Fatal("exhausted finding", got.Notify, got.Finding)
	}
	var status CompactStatus
	if err := c.Call(ctx, http.MethodGet, "/api/status", nil, &status); err != nil {
		t.Fatal(err)
	}
	encoded, _ := json.Marshal(status)
	if len(status.Notify) != 1 || status.Notify[0].JobID != j.ID || status.Notify[0].Finding.Code != "notify_failed" || strings.Contains(string(encoded), "secret-token") {
		t.Fatal("status finding", status.Notify)
	}
	if !strings.Contains(strings.Join(status.Lines(false), "\n"), "notify orch job") {
		t.Fatal("status text omits the finding")
	}
	// Rotation after a fix redelivers what the receiver missed, same ID.
	receiver.set(http.StatusAccepted)
	receipt, err = c.RegisterNotifyReceiver(ctx, "test", "orch", secret)
	if err != nil || receipt.Redelivering != 1 {
		t.Fatal("rotation", receipt, err)
	}
	if err := q.deliverCompletionWebhook(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	got, _ = c.GetJob(ctx, j.ID)
	if receiver.last()["delivery_id"] != deliveryID || got.Notify.State != "delivered" || got.Finding != nil {
		t.Fatal("redelivery", receiver.last(), got.Notify, got.Finding)
	}
	// The retired claim protocol answers nothing an old observer can act on.
	if err := c.Call(ctx, http.MethodPost, "/api/jobs/"+j.ID+"/completion", map[string]string{"operation": "claim", "delivery_id": "x"}, nil); err == nil {
		t.Fatal("claim route still served")
	}
}

func notifyFixture(t *testing.T) (*Queue, *fakeReceiver, string) {
	t.Helper()
	q, _ := fixture(t)
	q.notifyDestinations.loopback = true
	receiver := &fakeReceiver{status: http.StatusOK}
	server := httptest.NewServer(receiver)
	t.Cleanup(server.Close)
	if _, err := q.RegisterNotifyReceiver(t.Context(), "test", "orch", NotifyReceiverRequest{URL: server.URL}); err != nil {
		t.Fatal(err)
	}
	return q, receiver, server.URL
}

func notifiedJob(t *testing.T, q *Queue, s Spec) *Job {
	t.Helper()
	j, err := q.submitContext(WithCompletionTarget(t.Context(), "orch"), s, nil)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestNotifyOncePerSubmittedJob(t *testing.T) {
	for _, mode := range []string{"plain", "retried", "pieces", "cancelled pieces"} {
		t.Run(mode, func(t *testing.T) {
			q, receiver, _ := notifyFixture(t)
			q.mu.Lock()
			q.buildCompletionIndex()
			q.mu.Unlock()
			canaries := len(receiver.received())
			drain := func() {
				q.mu.RLock()
				ids := make([]string, 0, len(q.completionPending))
				for id := range q.completionPending {
					ids = append(ids, id)
				}
				q.mu.RUnlock()
				for _, id := range ids {
					if err := q.deliverCompletionWebhook(t.Context(), id); err != nil {
						t.Fatal(err)
					}
				}
			}
			s := spec("experiment")
			switch mode {
			case "retried":
				s = spec("production")
			case "pieces", "cancelled pieces":
				s.FanOut = &FanOut{}
				for i := range 10 {
					s.FanOut.Pieces = append(s.FanOut.Pieces, FanOutPiece{Key: fmt.Sprintf("piece-%02d", i)})
				}
			}
			submitted := notifiedJob(t, q, s)
			drain()
			worker := machine("one", "fake")
			start := func() *Job {
				t.Helper()
				running := check(t, q, worker, nil).Job
				if running == nil {
					t.Fatal("expected an assignment")
				}
				if err := q.Started(result(running, false)); err != nil {
					t.Fatal(err)
				}
				return running
			}
			wantStatus := "succeeded"
			switch mode {
			case "plain":
				finish(t, q, start(), true)
			case "retried":
				finishInterrupted(t, q, start())
				drain()
				retry := start()
				if retry.ID != submitted.ID || retry.Attempt != 2 {
					t.Fatalf("expected a second attempt of the same job, got %s attempt %d", retry.ID, retry.Attempt)
				}
				finish(t, q, retry, true)
			case "pieces":
				for i := range s.FanOut.Pieces {
					child := start()
					if child.Batch == nil || child.Batch.Parent != submitted.ID {
						t.Fatal("expected a piece of the submitted job")
					}
					if child.NotifyTarget() != "" {
						t.Errorf("piece %d inherited the parent receiver", i+1)
					}
					finish(t, q, child, true)
					if i < len(s.FanOut.Pieces)-1 {
						drain()
					}
				}
			case "cancelled pieces":
				child := start()
				// Model a binding inherited by a piece persisted by an older queue.
				if err := q.update(func() error {
					q.touchJob(child.ID).Completion = &CompletionState{WebhookTarget: "orch"}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
				cancelAck(t, q, submitted.ID)
				if terminal(job(t, q, child.ID).State) {
					t.Fatal("expected a piece still stopping")
				}
				drain()
				finishInterrupted(t, q, child)
				wantStatus = "cancelled"
			}
			early := len(receiver.received()) - canaries
			drain()
			drain() // A successful POST stays delivered.
			events := receiver.received()[canaries:]
			t.Logf("completion POSTs: %d before the final attempt or piece settled, %d total", early, len(events))
			if early != 0 || len(events) != 1 {
				t.Fatal("expected one completion POST after the final attempt or piece")
			}
			if event := events[0]; event["job_id"] != submitted.ID || event["status"] != wantStatus || event["delivery_id"] != "job-completion/"+submitted.ID {
				t.Fatal("wrong terminal event", event)
			}
		})
	}
}

// Outcomes are fenced on the receiver registration, and a superseded job's
// completion is never sent.
func TestNotifyRotationFenceAndSupersede(t *testing.T) {
	q, receiver, url := notifyFixture(t)
	ctx := t.Context()
	j := notifiedJob(t, q, spec("experiment"))
	cancelAck(t, q, j.ID)
	q.mu.Lock()
	q.buildCompletionIndex()
	q.mu.Unlock()
	event, before, err := q.claimCompletionWebhook(ctx, j.ID)
	if err != nil || event.ID == "" || before.Version != 1 {
		t.Fatal("claim", event, before.Version, err)
	}
	if _, err := q.RegisterNotifyReceiver(ctx, "test", "orch", NotifyReceiverRequest{URL: url}); err != nil {
		t.Fatal(err)
	}
	if err := q.recordCompletionWebhook(ctx, event, before.Version, notifyErrorUnreachable); err != nil {
		t.Fatal(err)
	}
	if n := notifyStatus(q.retainedJob(j.ID)); n.State != "pending" || n.Failures != 0 {
		t.Fatal("a replaced registration's failure was charged", n)
	}
	if err := q.recordCompletionWebhook(ctx, event, before.Version+1, ""); err != nil {
		t.Fatal(err)
	}
	if n := notifyStatus(q.retainedJob(j.ID)); n.State != "delivered" {
		t.Fatal("current registration's outcome dropped", n)
	}

	old := notifiedJob(t, q, spec("experiment"))
	replacement := spec("experiment")
	replacement.SubmissionKey, replacement.Supersedes = "retry", old.ID
	notifiedJob(t, q, replacement)
	cancelAck(t, q, old.ID)
	q.mu.Lock()
	q.buildCompletionIndex()
	q.mu.Unlock()
	sent := len(receiver.events)
	if err := q.deliverCompletionWebhook(ctx, old.ID); err != nil {
		t.Fatal(err)
	}
	if len(receiver.events) != sent || notifyStatus(q.retainedJob(old.ID)).State != "superseded" {
		t.Fatal("superseded completion was delivered", notifyStatus(q.retainedJob(old.ID)))
	}
}

// Receivers are checked at connect time against the resolved address:
// public only, unless the operator allows a host or range.
func TestNotifyDestinationPolicy(t *testing.T) {
	var none NotifyDestinations
	for addr, want := range map[string]bool{
		"8.8.8.8": true, "2606:4700::1111": true,
		"127.0.0.1": false, "10.1.2.3": false, "172.16.0.1": false, "192.168.1.5": false,
		"169.254.169.254": false, "100.64.0.1": false, "0.0.0.0": false, "::1": false,
		"fe80::1": false, "fd00::1": false, "::ffff:10.0.0.1": false, "::ffff:127.0.0.1": false,
		"64:ff9b::a00:1": false, "2002:a00:1::": false,
		// A zone must not hide an address from the special-use ranges.
		"64:ff9b::a00:1%eth0": false, "2002:a00:1::%x": false, "fe80::1%en0": false, "fd00::1%en0": false,
	} {
		if got := none.allows("receiver.example", netip.MustParseAddr(addr)); got != want {
			t.Errorf("default policy allows %s = %v, want %v", addr, got, want)
		}
	}
	allow, err := ParseNotifyDestinations(" 192.168.1.0/24, nas.internal ,10.0.0.7")
	if err != nil {
		t.Fatal(err)
	}
	if !allow.allows("x", netip.MustParseAddr("192.168.1.5")) || !allow.allows("x", netip.MustParseAddr("10.0.0.7")) ||
		allow.allows("x", netip.MustParseAddr("10.0.0.8")) || !allow.allows("NAS.internal", netip.MustParseAddr("10.9.9.9")) {
		t.Fatal("operator allow-list", allow)
	}
	if _, err := ParseNotifyDestinations("10.0.0.0/33"); err == nil {
		t.Fatal("invalid range accepted")
	}
	// Cleartext needs an allowed address that isn't public, whatever the
	// name: an allowed HTTP host that now resolves publicly gets nothing.
	plain, _ := ParseNotifyDestinations("receiver.internal,8.8.8.0/24,fd00::/8")
	for addr, want := range map[string]bool{"10.0.0.1": true, "8.8.8.8": false, "fd00::1%en0": true} {
		if got := plain.allowsPlain("receiver.internal", netip.MustParseAddr(addr)); got != want {
			t.Errorf("plain HTTP to receiver.internal at %s = %v, want %v", addr, got, want)
		}
	}
	if plain.validURL("http://8.8.8.8/hook") || plain.post(t.Context(), "http://8.8.8.8/hook", completionWebhookEvent{}) != notifyErrorDenied {
		t.Fatal("cleartext to a public address allowed")
	}

	q, _ := fixture(t)
	receiver := &fakeReceiver{status: http.StatusOK}
	server := httptest.NewServer(receiver)
	defer server.Close()
	port := server.URL[strings.LastIndex(server.URL, ":"):]
	ctx := t.Context()
	// A name that resolves to loopback is refused when connecting, and the
	// metadata address never sees a request.
	for _, target := range []string{"https://localhost" + port + "/hook", "https://169.254.169.254/latest", "http://127.0.0.1" + port} {
		_, err := q.RegisterNotifyReceiver(ctx, "test", "orch", NotifyReceiverRequest{URL: target})
		if code := httpCode(err); code != "notify_canary_failed" && code != "notify_receiver_invalid" {
			t.Fatal("private destination accepted", target, err)
		}
	}
	if len(receiver.events) != 0 {
		t.Fatal("a denied destination was contacted")
	}
	if _, err := q.RegisterNotifyReceiver(ctx, "test", "orch", NotifyReceiverRequest{URL: "https://localhost" + port}); !strings.Contains(fmt.Sprint(err), "--notify-allow") {
		t.Fatal("denial does not name the operator setting", err)
	}
	// The operator allows the range: plain HTTP to it works.
	q.notifyDestinations, _ = ParseNotifyDestinations("127.0.0.0/8")
	if _, err := q.RegisterNotifyReceiver(ctx, "test", "orch", NotifyReceiverRequest{URL: server.URL}); err != nil || len(receiver.events) != 1 {
		t.Fatal("operator-allowed receiver refused", err)
	}
	// Deliveries are checked too: without the allowance the attempt fails
	// with a finding that names the setting.
	q.notifyDestinations = NotifyDestinations{}
	j := notifiedJob(t, q, spec("experiment"))
	cancelAck(t, q, j.ID)
	q.mu.Lock()
	q.buildCompletionIndex()
	q.mu.Unlock()
	if err := q.deliverCompletionWebhook(ctx, j.ID); err != nil {
		t.Fatal(err)
	}
	if f := notifyFinding(q.retainedJob(j.ID)); len(receiver.events) != 1 || f == nil || !strings.Contains(f.What, "--notify-allow") {
		t.Fatal("private delivery not refused", f)
	}
}

// Receiver URLs live in the queue database, so it and its sidecars are owner
// only even when they already existed with broader modes.
func TestQueueDatabaseFilesArePrivate(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "state")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "queue.db")
	clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	q, err := Open(path, t.TempDir(), clock)
	if err != nil {
		t.Fatal(err)
	}
	q.Close()
	// As an older release under umask 022 left them.
	if err := os.Chmod(path, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+"-wal", nil, 0644); err != nil {
		t.Fatal(err)
	}
	if q, err = Open(path, t.TempDir(), clock); err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	for _, file := range []string{path, path + "-wal", path + "-shm"} {
		info, err := os.Stat(file)
		if err != nil || info.Mode().Perm() != 0600 {
			t.Fatalf("%s is not owner-only: %v %v", filepath.Base(file), info.Mode(), err)
		}
	}
}

// The retired operator file stays an operator finding until it is removed,
// and the queue never opens it.
func TestRetiredWebhookFileFinding(t *testing.T) {
	q, _ := fixture(t)
	path := filepath.Join(t.TempDir(), "webhooks.json")
	if err := os.WriteFile(path, nil, 0); err != nil { // unreadable: an open would fail
		t.Fatal(err)
	}
	q.retiredWebhooks = path
	q.checkRetiredCompletionWebhooks()
	api := httptest.NewServer(API{Queue: q, Token: "test"}.Handler())
	defer api.Close()
	var status CompactStatus
	if err := (Client{URL: api.URL, Token: "test"}).Call(t.Context(), http.MethodGet, "/api/status", nil, &status); err != nil || !slices.Contains(status.Operator, retiredWebhooksFinding) {
		t.Fatal("operator finding missing", status.Operator, err)
	}
	if !strings.Contains(strings.Join(status.Lines(false), "\n"), "operator: the retired --completion-webhooks") {
		t.Fatal("status text omits the operator finding")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	q.checkRetiredCompletionWebhooks()
	if slices.Contains(q.operatorFindings(), retiredWebhooksFinding) {
		t.Fatal("finding outlived the file")
	}
}

// Registrations live in their own table, so they survive a reopen and a
// previous release rewriting queue_state (scripts/upgrade-compat.py checks
// the real previous binary).
func TestNotifyReceiversSurviveReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "queue.db")
	clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	q, err := Open(path, t.TempDir(), clock, WithLoopbackReceivers())
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(&fakeReceiver{status: http.StatusOK})
	defer server.Close()
	if _, err := q.RegisterNotifyReceiver(t.Context(), "test", "orch", NotifyReceiverRequest{URL: server.URL}); err != nil {
		t.Fatal(err)
	}
	q.Close()
	if q, err = Open(path, t.TempDir(), clock); err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if r := q.notifyReceivers[notifyReceiverID("test", "orch")]; r.URL != server.URL || r.Version != 1 {
		t.Fatal("registration lost on reopen", r.Version)
	}
}

// Owner-only files mean nothing in a directory others can write.
func TestQueueStateDirectoryMustBePrivate(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 10, 8, 12, 0, 0, 0, time.UTC)}
	writable := filepath.Join(t.TempDir(), "shared")
	if err := os.Mkdir(writable, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(writable, 0770); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(filepath.Join(writable, "queue.db"), t.TempDir(), clock); err == nil || !strings.Contains(err.Error(), "writable by other users") {
		t.Fatal("group-writable state directory accepted", err)
	}
	readable := filepath.Join(t.TempDir(), "readable")
	if err := os.Mkdir(readable, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(readable, 0750); err != nil {
		t.Fatal(err)
	}
	q, err := Open(filepath.Join(readable, "queue.db"), t.TempDir(), clock)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	if findings := q.operatorFindings(); len(findings) != 1 || !strings.Contains(findings[0], "readable by other users") {
		t.Fatal("readable state directory not reported", findings)
	}
}
