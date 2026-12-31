package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
)

type receiver struct {
	url    string
	mu     sync.Mutex
	got    []contract.CompletionWebhook
	status int
}

func newReceiver(t *testing.T) *receiver {
	r := &receiver{status: 200}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var e contract.CompletionWebhook
		_ = json.NewDecoder(req.Body).Decode(&e)
		r.mu.Lock()
		r.got = append(r.got, e)
		status := r.status
		r.mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	r.url = srv.URL + "/hook"
	return r
}

func (r *receiver) events() []contract.CompletionWebhook {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]contract.CompletionWebhook(nil), r.got...)
}

func (r *receiver) setStatus(s int) {
	r.mu.Lock()
	r.status = s
	r.mu.Unlock()
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func (f *fakeQueue) subscribers() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.subs)
}

func (f *fakeQueue) setView(jobs ...contract.Job) {
	f.mu.Lock()
	f.view.Jobs = jobs
	f.mu.Unlock()
}

// start runs Deliver until the returned stop is called, and waits for it to
// subscribe.
func start(t *testing.T, f *fakeQueue, hook string, clock contract.Clock) (stop func() error) {
	t.Helper()
	before := f.subscribers()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Deliver(ctx, f, hook, []string{"127.0.0.0/8", "::1"}, clock) }()
	eventually(t, "Deliver to subscribe", func() bool { return f.subscribers() > before })
	return func() error { cancel(); return <-done }
}

func finished(id string, state contract.JobState) contract.Job {
	return contract.Job{ID: id, State: state, Spec: contract.Spec{Project: "p", SubmissionKey: "key-" + id},
		OutputRefs: contract.FileManifest{"r.txt": {SHA256: strings.Repeat("c", 64), SizeBytes: 3}}}
}

// A fan-out parent that failed waits for its last piece; a failed delivery
// retries with the same delivery_id after the backoff.
func TestWebhookWaitsForPiecesAndRetries(t *testing.T) {
	f, rcv, clock := newFake(), newReceiver(t), contract.NewFakeClock(t0)
	f.receivers["p/agent"] = contract.Receiver{URL: rcv.url}
	parent := finished("parent", contract.StateFailed)
	parent.CompletionTarget = "agent"
	parent.FanOut = &contract.FanOutState{Children: []string{"a", "b"}}
	piece := func(id string, s contract.JobState) contract.Job {
		return contract.Job{ID: id, State: s, Batch: &contract.BatchState{Parent: "parent"}}
	}
	f.setView(parent, piece("a", contract.StateFailed), piece("b", contract.StateRunning))
	rcv.setStatus(503)
	stop := start(t, f, "", clock)
	defer func() { _ = stop() }()
	f.publish(contract.Event{Kind: "job", Job: "a", State: contract.StateFailed})
	time.Sleep(20 * time.Millisecond)
	if n := len(rcv.events()); n != 0 {
		t.Fatalf("delivered before the pieces settled: %d", n)
	}
	f.setView(parent, piece("a", contract.StateFailed), piece("b", contract.StateCancelled))
	f.publish(contract.Event{Kind: "job", Job: "b", State: contract.StateCancelled})
	eventually(t, "the first attempt", func() bool { return len(rcv.events()) == 1 })
	rcv.setStatus(200)
	eventually(t, "the retry", func() bool { clock.Advance(retryBase); return len(rcv.events()) == 2 })
	got := rcv.events()
	if got[0].ID != got[1].ID || got[1].ID != "job-completion/parent" {
		t.Errorf("retry changed the delivery: %+v", got)
	}
}

type observeRecordFailure struct {
	*fakeQueue
	failed chan<- error
}

func (q observeRecordFailure) RecordCompletionDelivery(ctx context.Context, id string, outcome contract.WebhookOutcome) error {
	err := q.fakeQueue.RecordCompletionDelivery(ctx, id, outcome)
	if err != nil {
		select {
		case q.failed <- err:
		default:
		}
	}
	return err
}

// Delivery never stops the queue: an ended event stream resumes from the
// last sequence delivered, and a pass whose record can't be saved is logged
// and run again until the record is saved.
func TestDeliveryOutlivesEndedStreamAndFailedPass(t *testing.T) {
	f, rcv, clock := newFake(), newReceiver(t), contract.NewFakeClock(t0)
	f.receivers["p/agent"] = contract.Receiver{URL: rcv.url}
	j := finished("a", contract.StateRunning)
	j.CompletionTarget = "agent"
	f.setView(j)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	failed := make(chan error, 1)
	observed := observeRecordFailure{f, failed}
	go func() { done <- Deliver(ctx, observed, "", []string{"127.0.0.0/8", "::1"}, clock) }()
	eventually(t, "Deliver to subscribe", func() bool { return f.subscribers() == 1 })
	f.publish(contract.Event{Kind: "job", Job: "a", State: contract.StateRunning})

	writeErr := errors.New("database is locked")
	f.mu.Lock()
	close(f.subs[0]) // the stream ends without ctx ending
	f.subs = nil
	f.errs["RecordCompletionDelivery"] = writeErr
	f.mu.Unlock()
	eventually(t, "Deliver to resubscribe", func() bool { return f.subscribers() == 1 })
	f.mu.Lock()
	resumed := f.after[len(f.after)-1]
	f.mu.Unlock()
	if resumed != 1 {
		t.Fatalf("resubscribed after seq %d, want 1", resumed)
	}

	j.State = contract.StateSucceeded
	f.setView(j)
	f.publish(contract.Event{Kind: "job", Job: "a", State: contract.StateSucceeded})
	eventually(t, "the completion", func() bool { return len(rcv.events()) == 1 })
	select {
	case err := <-failed:
		if !errors.Is(err, writeErr) {
			t.Fatalf("saving the completion: %v", err)
		}
	case err := <-done:
		t.Fatalf("Deliver returned before saving the completion: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("delivery never attempted to save the completion")
	}
	select {
	case err := <-done:
		t.Fatalf("Deliver returned: %v", err)
	default:
	}
	f.mu.Lock()
	delete(f.errs, "RecordCompletionDelivery")
	f.mu.Unlock()
	eventually(t, "the record to be saved", func() bool {
		clock.Advance(retryBase)
		return f.completionOutcome("a").Delivered
	})
	if n := len(rcv.events()); n != 1 {
		t.Fatalf("receiver got %d posts, want 1", n)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Delivery is at least once, keyed by delivery_id: a queue that dies after
// the receiver acknowledged a POST but before its record committed sends it
// again after the restart, with the same delivery_id (#2853 round 4,
// blocker 10).
func TestCrashBeforeTheRecordResendsTheSameDelivery(t *testing.T) {
	f, rcv, clock := newFake(), newReceiver(t), contract.NewFakeClock(t0)
	f.receivers["p/agent"] = contract.Receiver{URL: rcv.url}
	j := finished("a", contract.StateSucceeded)
	j.CompletionTarget = "agent"
	f.setView(j)
	f.mu.Lock()
	f.errs["RecordCompletionDelivery"] = errors.New("queue died before the commit")
	f.mu.Unlock()
	stop := start(t, f, "", clock)
	eventually(t, "the first POST", func() bool { return len(rcv.events()) == 1 })
	if err := stop(); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	delete(f.errs, "RecordCompletionDelivery")
	f.mu.Unlock()
	stop = start(t, f, "", clock)
	defer func() { _ = stop() }()
	eventually(t, "the resend", func() bool { return len(rcv.events()) == 2 })
	got := rcv.events()
	if got[0].ID != "job-completion/a" || got[1].ID != got[0].ID {
		t.Fatalf("resend changed the delivery_id: %q then %q", got[0].ID, got[1].ID)
	}
}

type deposed struct{ *fakeQueue }

func (deposed) Confirm() error { return errors.New("another machine runs the queue") }

// A machine that no longer runs the queue tells nobody anything: the one that
// does may have decided otherwise.
func TestNothingIsSentThatTheQueueCannotConfirm(t *testing.T) {
	f, rcv, clock := newFake(), newReceiver(t), contract.NewFakeClock(t0)
	f.receivers["p/agent"] = contract.Receiver{URL: rcv.url}
	j := finished("a", contract.StateSucceeded)
	j.CompletionTarget = "agent"
	f.setView(j)
	f.view.Machines = []contract.MachineView{{ID: "m2", Silent: true, Sample: contract.Sample{At: t0.Add(-time.Hour)}}}
	ran := filepath.Join(t.TempDir(), "ran")
	d := &deliverer{q: deposed{f}, dest: parseAllow([]string{"127.0.0.1"}), clock: clock, active: map[receiverKey]string{}, changed: make(chan struct{}, 1)}
	if _, err := d.pass(t.Context()); err != nil {
		t.Fatal(err)
	}
	d.posts.Wait()
	hook := filepath.Join(filepath.Dir(ran), "hook")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\ntouch "+ran+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	h := healthDelivery{q: deposed{f}, clock: clock, hook: hook, due: map[string]time.Time{}, health: map[string]healthRecord{}}
	if _, err := h.pass(t.Context()); err == nil {
		t.Error("the health hook had nothing to say")
	}
	if _, err := os.Stat(ran); err == nil || len(rcv.events()) != 0 || f.completionOutcome("a") != (contract.WebhookOutcome{}) {
		t.Errorf("hook %v, posts %v, outcome %+v", err, rcv.events(), f.completionOutcome("a"))
	}
}

// Save the first completion before starting the next POST to the same
// receiver. Shutdown waits for that in-flight POST and saves its outcome.
func TestEachCompletionIsRecordedBeforeTheNext(t *testing.T) {
	f, clock := newFake(), contract.NewFakeClock(t0)
	var mu sync.Mutex
	var order []string // job ID of each POST
	slow, release := make(chan struct{}), make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var e contract.CompletionWebhook
		_ = json.NewDecoder(req.Body).Decode(&e)
		mu.Lock()
		order = append(order, e.JobID)
		n := len(order)
		mu.Unlock()
		if n == 2 { // the second POST is slow
			close(slow)
			<-release
		}
		w.WriteHeader(200)
	}))
	defer srv.Close()
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock() // before srv.Close, which waits for the handler
	f.receivers["p/agent"] = contract.Receiver{URL: srv.URL + "/hook"}
	a, b := finished("a", contract.StateSucceeded), finished("b", contract.StateSucceeded)
	a.CompletionTarget, b.CompletionTarget = "agent", "agent"
	f.setView(a, b)
	stop := start(t, f, "", clock)
	<-slow
	mu.Lock()
	first, second := order[0], order[1]
	mu.Unlock()
	if !f.completionOutcome(first).Delivered || f.completionOutcome(second).Delivered {
		t.Fatalf("wrong receipts while %s was in flight after %s was accepted", second, first)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- stop() }()
	time.Sleep(20 * time.Millisecond)
	unblock()
	if err := <-stopped; err != nil {
		t.Fatal(err)
	}
	if !f.completionOutcome(second).Delivered {
		t.Fatalf("the POST in flight at shutdown was not recorded")
	}
}

// Health alerts reach the hook once on opening and once on closing, as JSON
// on stdin, without the fleet token in its environment. A restart sends nothing again.
func TestHealthHook(t *testing.T) {
	t.Setenv(contract.EnvToken, token)
	dir := t.TempDir()
	hook := filepath.Join(dir, "hook")
	script := "#!/bin/sh\nif [ \"$1\" = --check ]; then exit 3; fi\nn=$(ls " + dir + " | wc -l | tr -d ' ')\ncat > " + dir + "/$n.json\nenv > " + dir + "/$n.env\n"
	if err := os.WriteFile(hook, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	f, clock := newFake(), contract.NewFakeClock(t0)
	silent := contract.MachineView{ID: "m2", Silent: true, Sample: contract.Sample{At: t0.Add(-time.Hour)}}
	f.view.Machines = []contract.MachineView{silent}
	deliveries := func() []healthEvent {
		var out []healthEvent
		files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
		for _, p := range files {
			data, _ := os.ReadFile(p)
			var e healthEvent
			if json.Unmarshal(data, &e) == nil {
				out = append(out, e)
			}
		}
		return out
	}
	stop := start(t, f, hook, clock)
	eventually(t, "the opening", func() bool { return len(deliveries()) == 1 })
	f.mu.Lock()
	f.view.Machines = []contract.MachineView{{ID: "m2", Fresh: true, Sample: contract.Sample{At: t0}}}
	f.mu.Unlock()
	f.publish(contract.Event{Kind: "machine", Machine: "m2"})
	clock.Advance(time.Second)
	eventually(t, "the closing to be recorded", func() bool {
		data, _ := f.Setting(context.Background(), healthSetting)
		return len(deliveries()) == 2 && string(data) == "{}"
	})
	_ = stop()
	stop = start(t, f, hook, clock)
	f.publish(contract.Event{Kind: "machine", Machine: "m2"})
	time.Sleep(20 * time.Millisecond)
	_ = stop()

	got := deliveries()
	if len(got) != 2 || got[0].State != "open" || got[0].Code != "machine_silent" || got[0].Machine != "m2" ||
		got[1].State != "closed" || got[1].ID != got[0].ID+"/closed" {
		t.Fatalf("deliveries = %+v", got)
	}
	envs, _ := filepath.Glob(filepath.Join(dir, "*.env"))
	for _, p := range envs {
		data, _ := os.ReadFile(p)
		if strings.Contains(string(data), token) {
			t.Errorf("the hook saw the fleet token")
		}
	}
}

type healthReads struct {
	*fakeQueue
	calls chan struct{}
}

func (q healthReads) View(ctx context.Context) (contract.View, error) {
	q.calls <- struct{}{}
	return q.fakeQueue.View(ctx)
}

func TestHealthHookCoalescesChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clock := contract.NewFakeClock(t0)
		q := healthReads{newFake(), make(chan struct{}, 8)}
		d := healthDelivery{q: q, status: new(HookStatus), clock: clock}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		changed := make(chan struct{}, 1)
		nudge := func() {
			select {
			case changed <- struct{}{}:
			default:
			}
			synctest.Wait()
		}
		expect := func(want int) {
			t.Helper()
			if got := len(q.calls); got != want {
				t.Fatalf("views: %d, want %d", got, want)
			}
		}
		done := make(chan struct{})
		go func() { defer close(done); d.run(ctx, changed) }()
		synctest.Wait()
		expect(1)
		nudge()
		nudge()
		clock.Advance(999 * time.Millisecond)
		synctest.Wait()
		expect(1)
		clock.Advance(time.Millisecond)
		synctest.Wait()
		expect(2)
		clock.Advance(time.Second)
		synctest.Wait()
		expect(2) // the burst had one pass
		nudge()
		expect(3)
		nudge() // shutdown can cancel a pending pass
		cancel()
		<-done
		expect(3)
	})
}

func TestBlockedHealthCheckDoesNotDelayCompletion(t *testing.T) {
	hook := filepath.Join(t.TempDir(), "hook")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\ntouch \"$0.started\"\nexec sleep 60\n"), 0700); err != nil {
		t.Fatal(err)
	}
	f, rcv, clock := newFake(), newReceiver(t), contract.NewFakeClock(t0)
	f.receivers["p/agent"] = contract.Receiver{URL: rcv.url}
	stop := start(t, f, hook, clock)
	defer func() {
		if err := stop(); err != nil {
			t.Error(err)
		}
	}()
	eventually(t, "blocked check", func() bool { _, err := os.Stat(hook + ".started"); return err == nil })
	job := finished("example", contract.StateFailed)
	job.CompletionTarget = "agent"
	f.setView(job)
	f.publish(contract.Event{Kind: "job", Job: job.ID, State: job.State})
	eventually(t, "completion during check", func() bool { return f.completionOutcome(job.ID).Delivered })
}

func TestHealthHookFailureIsLoggedAndRetried(t *testing.T) {
	hook := filepath.Join(t.TempDir(), "hook")
	if err := os.WriteFile(hook, []byte("#!/bin/sh\nexit 3\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	previous := log.Writer()
	log.SetOutput(&logs)
	t.Cleanup(func() { log.SetOutput(previous) })
	f, clock := newFake(), contract.NewFakeClock(t0)
	f.view.Machines = []contract.MachineView{{ID: "fixture", Silent: true, Sample: contract.Sample{At: t0.Add(-time.Hour)}}}
	d := healthDelivery{q: f, clock: clock, hook: hook, due: map[string]time.Time{}, health: map[string]healthRecord{}}
	next, err := d.pass(t.Context())
	if err != nil || !next.After(t0) || d.health["machine_silent/fixture"].Failures != 1 {
		t.Fatalf("health hook failure did not schedule a retry: %v, %v, %+v", next, err, d.health)
	}
	if !strings.Contains(logs.String(), "machine_silent/fixture") || !strings.Contains(logs.String(), "exit status 3") {
		t.Fatalf("health hook failed without a diagnostic: %q", logs.String())
	}
	for range 6 {
		clock.Advance(next.Sub(clock.Now()))
		next, err = d.pass(t.Context())
		if err != nil {
			t.Fatal(err)
		}
	}
	f.errs["SetSetting"] = errors.New("unchanged backoff must not rewrite the map")
	clock.Advance(next.Sub(clock.Now()))
	next, err = d.pass(t.Context())
	if err != nil || next.Sub(clock.Now()) != 320*time.Second {
		t.Fatalf("steady retry: %v, %v", next, err)
	}

}

type observedWait struct {
	*fakeQueue
	read chan struct{}
}

func (f observedWait) Wait(ctx context.Context, r contract.WaitRequest) (contract.WaitReply, error) {
	out, err := f.fakeQueue.Wait(ctx, r)
	if len(r.After) > 0 {
		select {
		case f.read <- struct{}{}:
		default:
		}
	}
	return out, err
}

func TestWaitLongPoll(t *testing.T) {
	f := fixtureQueue()
	f.errs["View"] = errors.New("subscribing must not load the entire queue")
	read := make(chan struct{}, 1)
	h := Handler(observedWait{f, read}, fakeBlobs{}, Options{Token: token})
	post := func(body string) map[string]any {
		return decodeBody(t, serve(h, call{method: "POST", path: "/api/wait", body: body}))
	}
	if got := post(`{"ids":["example"],"seconds":30}`); got["jobs"].([]any)[0].(map[string]any)["revision"] != float64(3) {
		t.Fatalf("an unseen revision must answer at once: %v", got)
	}
	reply := make(chan map[string]any, 1)
	go func() { reply <- post(`{"ids":["example"],"after":{"example":3},"seconds":30}`) }()

	select {
	case <-read:
		// The fake retains canceled subscriptions. The immediate reply
		// opened the first one. This poll must subscribe before reading.
		if got := f.subscribers(); got != 2 {
			t.Fatalf("got %d subscriptions, want one per poll", got)
		}
	case <-t.Context().Done():
		t.Fatal(t.Context().Err())
	}
	f.publish(contract.Event{Kind: "machine"}) // not a job change: keeps waiting
	// The prefix became ambiguous after the first read. This poll is
	// already bound to the job whose revision the caller saw.
	f.put(contract.Job{ID: "example-other", Revision: 1})
	j, _ := f.find("example-job-id")
	j.Revision, j.State = 4, contract.StateRunning
	f.put(j)
	f.publish(contract.Event{Kind: "job", Job: j.ID, Revision: 4})
	select {
	case got := <-reply:
		if row := got["jobs"].([]any)[0].(map[string]any); row["revision"] != float64(4) || row["state"] != "running" {
			t.Errorf("woke with %v", row)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the job change did not wake the waiter")
	}
	started := time.Now()
	got := post(`{"ids":["example-job-id"],"after":{"example-job-id":4},"seconds":1}`)
	if took := time.Since(started); took < time.Second || got["jobs"].([]any)[0].(map[string]any)["revision"] != float64(4) {
		t.Errorf("deadline reply after %v: %v", took, got)
	}
	// A canceled connection can still deliver a response to the client.
	// Returning without writing would turn this into an empty HTTP 200.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	req := httptest.NewRequestWithContext(ctx, "POST", "/api/wait", strings.NewReader(`{"ids":["example-job-id"],"after":{"example-job-id":4},"seconds":30}`))
	req.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable || decodeBody(t, w)["code"] != "status_unavailable" {
		t.Fatalf("canceled wait: %d %q", w.Code, w.Body)
	}
}

func TestDestinations(t *testing.T) {
	d := parseAllow([]string{"192.168.1.0/24, receiver.internal", "10.0.0.7"})
	for _, c := range []struct {
		url string
		ok  bool
	}{
		{"https://hooks.example.com/x", true},
		{"http://hooks.example.com/x", false},
		{"http://192.168.1.20:8080/x", true},
		{"http://10.0.0.7/x", true},
		{"http://10.0.0.8/x", false},
		{"http://receiver.internal/x", true},
		{"https://user:pw@hooks.example.com/x", false},
		{"https://hooks.example.com/x#frag", false},
		{"ftp://hooks.example.com/x", false},
	} {
		if err := d.check(c.url); (err == nil) != c.ok {
			t.Errorf("%s: %v", c.url, err)
		}
	}
	for ip, want := range map[string]bool{"8.8.8.8": true, "127.0.0.1": false, "10.1.2.3": false, "169.254.169.254": false,
		"100.64.0.1": false, "192.0.2.4": false, "::1": false, "fe80::1": false, "2606:4700::1111": true} {
		if public(net.ParseIP(ip)) != want {
			t.Errorf("public(%s) != %v", ip, want)
		}
	}
	// A public HTTPS URL that resolves to a private address is refused when
	// it connects, not only when it is written.
	event := contract.CompletionWebhook{ID: "job-completion/a", Event: contract.EventCompleted, JobID: "a", State: "succeeded"}
	if failure := parseAllow(nil).post(t.Context(), "https://127.0.0.1:1/x", event); failure != "receiver_destination_denied" {
		t.Errorf("loopback over https without an allowance: %q", failure)
	}
}

func TestWebhookSenderRejectsIncompleteEvents(t *testing.T) {
	rcv := newReceiver(t)
	d := parseAllow([]string{"127.0.0.0/8", "::1"})
	unencodable := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, payload := range []any{
		contract.CompletionWebhook{ID: "job-completion/a", Event: contract.EventCompleted, State: "succeeded"},
		contract.CompletionWebhook{ID: "job-completion/a", Event: contract.EventCompleted, JobID: "a", State: "running"},
		contract.CompletionWebhook{ID: "job-completion/a", Event: contract.EventCompleted, JobID: "a", State: "succeeded", FinishedAt: &unencodable},
		contract.SubmissionWebhook{Event: contract.EventSubmitted, JobID: "a"},
	} {
		if failure := d.post(t.Context(), rcv.url, payload); failure != "webhook_payload_invalid" {
			t.Errorf("invalid %T returned %q", payload, failure)
		}
	}
	if got := rcv.events(); len(got) != 0 {
		t.Fatalf("sent incomplete or unencodable events: %+v", got)
	}
}
