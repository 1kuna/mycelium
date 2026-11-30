package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/internal/myce"
)

type waitClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *waitClock) Now() time.Time          { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *waitClock) advance(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.now = c.now.Add(d) }

func waitQueue(t *testing.T) (*myce.Queue, *waitClock, string, string) {
	t.Helper()
	clock := &waitClock{now: time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)}
	db, checkpoints := filepath.Join(t.TempDir(), "queue.db"), t.TempDir()
	return waitOpenQueue(t, db, checkpoints, clock), clock, db, checkpoints
}

func waitOpenQueue(t *testing.T, db, checkpoints string, clock *waitClock) *myce.Queue {
	t.Helper()
	// These fixtures exercise CLI protocols, not storage. Storage tests keep
	// the real availability default by calling myce.Open directly.
	q, err := myce.Open(db, checkpoints, clock, myce.WithCheckpointAvailability(func() bool { return true }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { q.Close() })
	return q
}

// Headerless direct fixtures establish cadence before assignment.
func currentCLICheckin(q *myce.Queue, clock *waitClock, report myce.Checkin) (myce.Reply, error) {
	reply, err := fixtureQueueCheckin(q, report)
	if err != nil {
		return reply, err
	}
	snapshot, err := q.Snapshot()
	if err != nil {
		return reply, err
	}
	for _, m := range snapshot.Machines {
		if m.ID == report.Machine.ID && m.Session == report.Machine.Session && m.Suspect && reply.Job == nil && len(reply.Attempts) == 0 {
			clock.advance(time.Second)
			return fixtureQueueCheckin(q, report)
		}
	}
	return reply, nil
}

// Read the status API without running another mutation/probe that could hide
// the availability observed by the failed check-in.
func waitAssignmentDiagnostics(q *myce.Queue) string {
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest("GET", "/api/status", nil)
	request.Header.Set("Authorization", "Bearer diagnostic-fixture")
	myce.API{Queue: q, Token: "diagnostic-fixture"}.Handler().ServeHTTP(recorder, request)
	var status myce.Snapshot
	if err := json.Unmarshal(recorder.Body.Bytes(), &status); err != nil || recorder.Code != http.StatusOK {
		return fmt.Sprintf("status_code=%d status_error=%v", recorder.Code, err)
	}
	var waiting, workers []string
	for _, j := range status.Jobs {
		waiting = append(waiting, fmt.Sprintf("id=%s state=%s reason=%q", j.ID, j.State, j.Reason))
	}
	for _, m := range status.Machines {
		workers = append(workers, fmt.Sprintf("id=%s admission=%q checkpoint_unavailable=%t", m.ID, m.AdmissionReason, m.CheckpointUnavailable))
	}
	return fmt.Sprintf("waiting=%v nas_status=%q workers=%v", waiting, status.Warning, workers)
}

func TestWaitQueueIgnoresCheckpointStorage(t *testing.T) {
	q, clock, _, checkpoints := waitQueue(t)
	// CLI outcome fixtures do not prepare checkpoints. A missing real root
	// must not turn their synthetic assignment into a host I/O timing check.
	if err := os.Rename(checkpoints, checkpoints+".offline"); err != nil {
		t.Fatal(err)
	}
	waitSubmit(t, q)
	waitFinish(t, q, clock, true)
}
func waitSubmit(t *testing.T, q *myce.Queue) *myce.Job {
	t.Helper()
	s := myce.Spec{Name: "wait-test", Project: "test", Priority: "experiment"}
	s.Run.Command = []string{"echo", "done"}
	s.Needs.MemoryGB = 1
	s.Needs.Platform.Any = true
	j, err := q.Submit(s)
	if err != nil {
		t.Fatal(err)
	}
	return j
}

// A fake worker uses the real queue assignment/result protocol, without processes/GPU.
func waitFinish(t *testing.T, q *myce.Queue, clock *waitClock, success bool) {
	t.Helper()
	defer func() {
		if t.Failed() {
			t.Log(waitAssignmentDiagnostics(q))
		}
	}()
	// Observe assignment before completing it, just as a real worker does.
	// Advance only the old worker's first measured send interval; later
	// assignment retries keep the scheduling clock fixed.
	ctx, cancel := context.WithTimeout(context.Background(), devTestTimeout)
	defer cancel()
	var reply myce.Reply
	wait(t, ctx, func() bool {
		var err error
		reply, err = currentCLICheckin(q, clock, myce.Checkin{Machine: waitWorker()})
		if err != nil {
			t.Fatal(err)
		}
		return reply.Job != nil
	})
	if reply.Job == nil {
		t.Fatal("no assignment")
	}
	j := reply.Job
	err := q.Complete(myce.Result{Machine: j.Machine, Session: j.Session, Execution: myce.Execution{ID: j.ID, Attempt: j.Attempt}, Success: success, Error: "bad\ncommand"})
	if err != nil {
		t.Fatal(err)
	}
}

func waitWorker() myce.Machine {
	return myce.Machine{
		ID: "fake", Session: "session", GPU: "fake", FreeMemoryGB: 8, TotalMemoryGB: 8,
		HostMemoryMeasured: true, HostAvailableMemoryGB: 64,
		Capabilities:      []string{"native_isolation_landlock"},
		CapabilityProfile: &myce.CapabilityProfile{OS: "linux", Arch: "amd64", LogicalCPUs: 64, MemoryLayout: "separate", SystemMemoryBytes: 64 << 30, Accelerators: []myce.AcceleratorProfile{{Type: "fake", MemoryBytes: 8 << 30}}},
	}
}

func TestWaitQueueOutcomes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		states []string
		code   int
	}{
		{"success", []string{"succeeded"}, 0}, {"failure", []string{"failed"}, 1}, {"cancel", []string{"cancelled"}, 1}, {"mixed", []string{"failed", "succeeded", "cancelled"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, clock, _, _ := waitQueue(t)
			var ids []string
			for range tc.states {
				ids = append(ids, waitSubmit(t, q).ID)
				clock.advance(time.Millisecond)
			}
			server := httptest.NewServer(myce.API{Queue: q, Token: "test-only"}.Handler())
			defer server.Close()
			var out, diagnostics bytes.Buffer
			step := 0
			err := waitJobs(context.Background(), myce.Client{URL: server.URL, Token: "test-only"}, append(ids, ids[0]), 0, &out, &diagnostics, clock, func(_ context.Context, d time.Duration) error {
				if d < 0 || step >= len(ids) {
					t.Fatalf("unexpected pause %v, step %d", d, step)
				}
				clock.advance(d)
				if tc.states[step] == "cancelled" {
					if e := q.Cancel(ids[step]); e != nil {
						t.Fatal(e)
					}
				} else {
					waitFinish(t, q, clock, tc.states[step] == "succeeded")
				}
				step++
				return nil
			})
			if exitCode(err) != tc.code || step != len(ids) {
				t.Fatalf("code=%d err=%v step=%d", exitCode(err), err, step)
			}
			if len(strings.Split(strings.TrimSpace(out.String()), "\n")) != len(ids) {
				t.Fatal(out.String())
			}
			for i, id := range ids {
				if strings.Count(out.String(), id+" "+tc.states[i]) != 1 {
					t.Fatal(out.String())
				}
			}
			if tc.name == "failure" && out.String() != ids[0]+" failed\n" {
				t.Fatal(out.String())
			}
		})
	}
}

func TestWaitImmediatelyAfterSubmitWithStaleStatus(t *testing.T) {
	q, clock, _, _ := waitQueue(t)
	api := myce.API{Queue: q, Token: "test-only"}.Handler()
	var aggregateReads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/status" {
			aggregateReads.Add(1)
		}
		api.ServeHTTP(w, r)
	}))
	defer server.Close()
	c := myce.Client{URL: server.URL, Token: "test-only"}
	// Freeze the fake clock with an empty aggregate cache generation, then
	// commit a submission through the same authenticated API used in production.
	if _, err := status(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	s := myce.Spec{Name: "immediate-wait", Project: "test", Priority: "experiment", Run: myce.RunSpec{Command: []string{"true"}}, Needs: myce.ResourceNeeds{MemoryGB: 1, Platform: myce.Platform{Any: true}}}
	j, err := c.Submit(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	pauses := 0
	err = waitJobs(context.Background(), c, []string{j.ID[:8], j.ID}, 0, &out, &bytes.Buffer{}, clock, func(_ context.Context, _ time.Duration) error {
		pauses++
		if pauses > 1 {
			t.Fatal("wait did not observe committed cancellation")
		}
		return q.Cancel(j.ID)
	})
	if exitCode(err) != 1 || out.String() != j.ID+" cancelled\n" || pauses != 1 {
		t.Fatalf("immediate wait: err=%v output=%q pauses=%d", err, out.String(), pauses)
	}
	if aggregateReads.Load() != 1 {
		t.Fatal("wait read aggregate status", aggregateReads.Load())
	}
}
func TestWaitTimeoutDoesNotCancel(t *testing.T) {
	q, clock, _, _ := waitQueue(t)
	j := waitSubmit(t, q)
	// Successful long polls replace the client pause. Model that hold on the
	// fake clock, bounded by the current deadline rather than rounded seconds.
	var transportDeadline atomic.Int64
	transportDeadline.Store(clock.Now().Add(5 * time.Second).UnixNano())
	server := httptest.NewServer(waitPollingHandler(t, q, func(d time.Duration) {
		remaining := time.Unix(0, transportDeadline.Load()).Sub(clock.Now())
		clock.advance(min(d, max(0, remaining)))
	}))
	defer server.Close()
	var delays []time.Duration
	err := waitJobs(context.Background(), myce.Client{URL: server.URL, Token: "test-only"}, []string{j.ID}, 5*time.Second, &bytes.Buffer{}, &bytes.Buffer{}, clock, func(_ context.Context, d time.Duration) error {
		delays = append(delays, d)
		clock.advance(d)
		return nil
	})
	if exitCode(err) != 3 || clock.Now().Sub(time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)) > 5*time.Second {
		t.Fatalf("%v %v", err, delays)
	}
	s, e := q.Snapshot()
	if e != nil || s.Jobs[0].State != "queued" {
		t.Fatalf("%+v %v", s, e)
	}
	{
		s := myce.Spec{Name: "production", Project: "test", Priority: "production"}
		s.Run.Command = []string{"echo", "done"}
		s.Needs.MemoryGB = 1
		s.Needs.Platform = myce.Platform{Required: []string{"xpu"}}
		deadline := clock.Now().Add(3 * time.Second)
		transportDeadline.Store(deadline.UnixNano())
		s.StartBy = &deadline
		j, err := q.Submit(s)
		if err != nil {
			t.Fatal(err)
		}
		var out, diagnostics bytes.Buffer
		err = waitJobs(context.Background(), myce.Client{URL: server.URL, Token: "test-only"}, []string{j.ID}, 0, &out, &diagnostics, clock, func(_ context.Context, d time.Duration) error { clock.advance(d); return q.Tick() })
		if exitCode(err) != 1 || out.String() != j.ID+" failed\n" {
			t.Fatalf("exit=%d output=%s err=%v", exitCode(err), out.String(), err)
		}
	}
}
func TestWaitQueueRestartAndNetworkRecovery(t *testing.T) {
	q, clock, db, checkpoints := waitQueue(t)
	j := waitSubmit(t, q)
	server := httptest.NewServer(myce.API{Queue: q, Token: "test-only"}.Handler())
	address := server.Listener.Addr().String()
	queueURL := server.URL
	step := 0
	var out, diagnostics bytes.Buffer
	err := waitJobs(context.Background(), myce.Client{URL: queueURL, Token: "test-only"}, []string{j.ID}, time.Minute, &out, &diagnostics, clock, func(_ context.Context, d time.Duration) error {
		clock.advance(d)
		step++
		switch step {
		case 1:
			server.Close()
			if e := q.Close(); e != nil {
				t.Fatal(e)
			}
		case 2:
			// Connection refused; leave offline another adaptive retry.
		case 3:

			q = waitOpenQueue(t, db, checkpoints, clock)
			// Completion precedes restored HTTP availability: the original
			// waiter must discover it on its first successful retry, without
			// needing a fresh process or another job state transition (#278).
			waitFinish(t, q, clock, true)
			listener, e := net.Listen("tcp", address)
			if e != nil {
				t.Fatal(e)
			}
			server = httptest.NewUnstartedServer(myce.API{Queue: q, Token: "test-only"}.Handler())
			server.Listener.Close()
			server.Listener = listener
			server.Start()
			t.Cleanup(server.Close)
		default:
			t.Fatal("unexpected retry")
		}
		return nil
	})
	if err != nil || step != 3 || out.String() != j.ID+" succeeded\n" || !strings.Contains(diagnostics.String(), "restored") {
		t.Fatalf("%v %d %s %s", err, step, &out, &diagnostics)
	}
}
func TestWaitHelpUsageAuthAndEnvironment(t *testing.T) {
	q, clock, _, _ := waitQueue(t)
	j := waitSubmit(t, q)
	waitFinish(t, q, clock, true)
	server := httptest.NewServer(myce.API{Queue: q, Token: "private-test-token"}.Handler())
	defer server.Close()
	t.Setenv("MYCE_QUEUE", server.URL)
	t.Setenv("MYCE_TOKEN", "private-test-token")
	for _, tc := range []struct {
		args []string
		code int
	}{
		{[]string{"--help"}, 0}, {nil, 2}, {[]string{j.ID, "--timeout", "0"}, 2}, {[]string{j.ID, "--timeout", "bad"}, 2}, {[]string{j.ID, "--unknown"}, 2}, {[]string{j.ID, "--queue", "invalid"}, 2}, {[]string{j.ID, "--token", "wrong"}, 2}, {[]string{"missing"}, 2}, {[]string{j.ID, "--timeout", "1m"}, 0}, {[]string{"--timeout=1m", j.ID, j.ID}, 0},
	} {
		var out, diag bytes.Buffer
		err := waitCommand(context.Background(), tc.args, &out, &diag)
		if exitCode(err) != tc.code {
			t.Fatalf("%v: %v", tc.args, err)
		}
		if strings.Contains(diag.String(), "private-test-token") {
			t.Fatal("help exposed token")
		}
		if len(tc.args) > 0 && tc.args[0] == "--help" && !strings.Contains(diag.String(), "3 timeout") {
			t.Fatal(diag.String())
		}
	}
	t.Setenv("MYCE_TOKEN", "")
	if exitCode(waitCommand(context.Background(), []string{j.ID}, &bytes.Buffer{}, &bytes.Buffer{})) != 2 {
		t.Fatal("missing token")
	}
}
func TestWaitTransientHTTPAndInterrupted(t *testing.T) {
	for _, code := range []int{408, 429, 503} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			clock := &waitClock{now: time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)}
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					w.WriteHeader(code)
					return
				}
				fmt.Fprint(w, `{"jobs":[{"id":"job","state":"succeeded","revision":1}]}`)
			}))
			defer server.Close()
			err := waitJobs(context.Background(), myce.Client{URL: server.URL}, []string{"job"}, 0, &bytes.Buffer{}, &bytes.Buffer{}, clock, func(_ context.Context, d time.Duration) error { clock.advance(d); return nil })
			if err != nil || calls.Load() != 2 {
				t.Fatalf("%v %d", err, calls.Load())
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if exitCode(waitJobs(ctx, myce.Client{}, []string{"job"}, 0, &bytes.Buffer{}, &bytes.Buffer{}, myce.RealClock{}, waitPause)) != 4 {
		t.Fatal("interrupt code")
	}
}

// A request timeout is an outage, not the end of the user's overall wait.
type waitTransport func(*http.Request) (*http.Response, error)

func (f waitTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestWaitOutageDiagnosticsAndTerminalRecovery(t *testing.T) {
	for _, tc := range []struct {
		name, cause string
		err         error
	}{
		{"timeout", "timeout", context.DeadlineExceeded},
		{"truncated", "response_incomplete", io.ErrUnexpectedEOF},
		{"transport", "read_error", errors.New("private transport details")},
		{"http", "http_503", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := &waitClock{now: time.Date(2026, 10, 28, 0, 0, 0, 0, time.UTC)}
			started := clock.Now()
			calls := 0
			client := myce.Client{URL: "http://fixture.invalid/private-endpoint", Token: "private-token", HTTP: &http.Client{Transport: waitTransport(func(r *http.Request) (*http.Response, error) {
				// Adaptive retry spacing learns request cost from this clock.
				clock.advance(time.Second)
				calls++
				status, body := http.StatusOK, `{"jobs":[{"id":"job","state":"running","revision":1,"spec":{}}]}`
				if calls > 1 && clock.Now().Sub(started) < 75*time.Second {
					if tc.err != nil {
						return nil, tc.err
					}
					status, body = http.StatusServiceUnavailable, `{"error":"private response details"}`
				} else if calls > 1 {
					body = `{"jobs":[{"id":"job","state":"succeeded","revision":2}]}`
				}
				return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
			})}}
			var out, diagnostics bytes.Buffer
			err := waitJobs(context.Background(), client, []string{"job"}, 0, &out, &diagnostics, clock, func(_ context.Context, d time.Duration) error {
				clock.advance(d)
				if clock.Now().Sub(started) > 5*time.Minute {
					t.Fatal("wait failed to observe terminal job after outage")
				}
				return nil
			})
			if err != nil || out.String() != "job succeeded\n" {
				t.Fatalf("wait err=%v output=%q", err, out.String())
			}
			lines := strings.Split(strings.TrimSpace(diagnostics.String()), "\n")
			if len(lines) < 3 || lines[0] != "job running" || !strings.Contains(lines[1], "cause="+tc.cause+" attempts=1 elapsed=0s") || lines[len(lines)-1] != "wait: queue connection restored" {
				t.Fatalf("missing sanitized retry progress or recovery: %q", diagnostics.String())
			}
			if strings.Contains(diagnostics.String(), "private") || strings.Contains(diagnostics.String(), "fixture.invalid") {
				t.Fatal("retry diagnostics exposed private request or response data")
			}
		})
	}
}

func TestWaitRequestTimeoutRetriesUntilOverallDeadline(t *testing.T) {
	clock := &waitClock{now: time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)}
	calls := 0
	client := myce.Client{URL: "http://test", HTTP: &http.Client{Transport: waitTransport(func(r *http.Request) (*http.Response, error) {
		calls++
		if calls == 1 {
			return nil, context.DeadlineExceeded
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"jobs":[{"id":"job","state":"succeeded","revision":1}]}`))}, nil
	})}}
	err := waitJobs(context.Background(), client, []string{"job"}, time.Minute, &bytes.Buffer{}, &bytes.Buffer{}, clock, func(_ context.Context, d time.Duration) error { clock.advance(d); return nil })
	if err != nil || calls != 2 {
		t.Fatalf("%v calls=%d", err, calls)
	}
}
func TestWaitTimeoutWhileQueueOffline(t *testing.T) {
	clock := &waitClock{now: time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)}
	calls := 0
	client := myce.Client{URL: "http://test", HTTP: &http.Client{Transport: waitTransport(func(*http.Request) (*http.Response, error) { calls++; return nil, io.EOF })}}
	var delays []time.Duration
	err := waitJobs(context.Background(), client, []string{"job"}, 15*time.Second, &bytes.Buffer{}, &bytes.Buffer{}, clock, func(_ context.Context, d time.Duration) error {
		delays = append(delays, d)
		clock.advance(d)
		return nil
	})
	if exitCode(err) != 3 || calls < 2 || clock.Now().Sub(time.Date(2026, 10, 10, 12, 0, 0, 0, time.UTC)) != 15*time.Second {
		t.Fatalf("%v calls=%d delays=%v", err, calls, delays)
	}
}
func TestWaitDeadlineCancelsInFlightRequest(t *testing.T) {
	client := myce.Client{URL: "http://test", HTTP: &http.Client{Transport: waitTransport(func(r *http.Request) (*http.Response, error) { <-r.Context().Done(); return nil, r.Context().Err() })}}
	err := waitJobs(context.Background(), client, []string{"job"}, time.Millisecond, &bytes.Buffer{}, &bytes.Buffer{}, myce.RealClock{}, waitPause)
	if exitCode(err) != 3 {
		t.Fatal(err)
	}
}

func TestWaitUsesBatchReads(t *testing.T) {
	clock := &waitClock{now: time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC)}
	calls := 0
	client := myce.Client{URL: "http://fixture.invalid", HTTP: &http.Client{Transport: waitTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method != "POST" || r.URL.Path != "/api/wait" {
			t.Fatalf("unexpected request %s %s", r.Method, r.URL)
		}
		calls++
		state := "running"
		if calls == 4 {
			state = "succeeded"
		}
		body := fmt.Sprintf(`{"jobs":[{"id":"exact-job-id","state":%q,"revision":%d,"spec":{}}]}`, state, calls)
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}, nil
	})}}
	var out bytes.Buffer
	err := waitJobs(context.Background(), client, []string{"exact-job"}, 0, &out, &bytes.Buffer{}, clock, func(_ context.Context, d time.Duration) error {
		if d <= 0 {
			t.Fatal("invalid adaptive spacing", d)
		}
		clock.advance(d)
		return nil
	})
	if err != nil || out.String() != "exact-job-id succeeded\n" || calls != 4 {
		t.Fatalf("err=%v output=%q calls=%d", err, out.String(), calls)
	}
}

func TestWaitCancellationWaitsForWorkerAcknowledgement(t *testing.T) {
	q, clock, _, _ := waitQueue(t)
	j := waitSubmit(t, q)
	reply, err := currentCLICheckin(q, clock, myce.Checkin{Machine: waitWorker()})
	if err != nil || reply.Job == nil {
		t.Fatalf("assignment: %v %+v %s", err, reply, waitAssignmentDiagnostics(q))
	}
	result := myce.Result{Machine: reply.Job.Machine, Session: reply.Job.Session, Execution: myce.Execution{ID: j.ID, Attempt: reply.Job.Attempt}}
	if err = q.Started(result); err != nil {
		t.Fatal(err)
	}
	if err = q.Cancel(j.ID); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(myce.API{Queue: q, Token: "test-only"}.Handler())
	defer server.Close()
	var out bytes.Buffer
	pauses := 0
	err = waitJobs(context.Background(), myce.Client{URL: server.URL, Token: "test-only"}, []string{j.ID}, 0, &out, &bytes.Buffer{}, clock, func(_ context.Context, d time.Duration) error {
		pauses++
		if pauses > 1 {
			t.Fatal("unexpected pause")
		}
		if out.Len() != 0 {
			t.Fatal("printed before cancellation acknowledgement")
		}
		clock.advance(d)
		return q.Complete(result)
	})
	if exitCode(err) != 1 || pauses != 1 || !strings.Contains(out.String(), j.ID+" cancelled") {
		t.Fatalf("%v pauses=%d output=%s", err, pauses, &out)
	}
}

func waitPollingHandler(t *testing.T, q *myce.Queue, advanceHold func(time.Duration)) http.Handler {
	t.Helper()
	api := myce.API{Queue: q, Token: "test-only"}.Handler()
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/api/wait" {
			var request myce.WaitRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			// Return immediately; a supplied callback can model the transport hold
			// on the fixture clock, including timeout fixtures with bounded holds.
			// Real hold/wakeup coverage stays in TestWaitIndexCommitRollbackAndUnlockedReads.
			if len(request.After) > 0 && advanceHold != nil {
				advanceHold(time.Duration(request.Seconds) * time.Second)
			}
			request.Seconds = 0
			body, err := json.Marshal(request)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			r.Body = io.NopCloser(bytes.NewReader(body))
			r.ContentLength = int64(len(body))
		}
		api.ServeHTTP(w, r)
	})
}

func TestWaitDeadlineGuidance(t *testing.T) {
	q, clock, _, _ := waitQueue(t)
	server := httptest.NewServer(waitPollingHandler(t, q, clock.advance))
	defer server.Close()
	client := myce.Client{URL: server.URL, Token: "test-only"}
	s := myce.Spec{Name: "deadline-advice", Project: "synthetic", Class: "experiment"}
	s.Run.Command = []string{"echo", "done"}
	s.Needs.CPUCores = 1
	s.Needs.MemoryGB = 1
	j, err := client.Submit(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	var out, diagnostics bytes.Buffer
	err = waitJobs(context.Background(), client, []string{j.ID}, 7*time.Second, &out, &diagnostics, clock, func(_ context.Context, d time.Duration) error { clock.advance(d); return nil })
	if exitCode(err) != 3 || out.Len() != 0 {
		t.Fatal(err, out.String())
	}
	if diagnostics.String() != j.ID+" queued\n" {
		t.Fatal("default wait repeated scheduler details", diagnostics.String())
	}
	var structured bytes.Buffer
	err = waitJobsReporting(context.Background(), client, nil, []string{j.ID}, 7*time.Second, &structured, &diagnostics, clock, func(_ context.Context, d time.Duration) error { clock.advance(d); return nil }, true)
	var observed myce.Job
	if exitCode(err) != 3 || json.Unmarshal(bytes.TrimSpace(structured.Bytes()), &observed) != nil || observed.DeadlineGuidance == nil {
		t.Fatal("JSON lost deadline diagnostics", err, structured.String())
	}
}

// #607: a queue that restarts at a new authority mid-wait (worker upgrade
// replaced the config) and an old connection that never answers must not hang
// the wait; after the no-progress deadline it logs and reconnects.
func TestWaitReconnectsAfterQueueRestartWithoutProgress(t *testing.T) {
	budget := waitReadBudget
	waitReadBudget = 50 * time.Millisecond
	t.Cleanup(func() { waitReadBudget = budget })
	q, clock, db, checkpoints := waitQueue(t)
	j := waitSubmit(t, q)
	// The old queue accepted the connection and then stopped answering.
	stuck := myce.Client{URL: "http://old-queue", HTTP: &http.Client{Transport: waitTransport(func(r *http.Request) (*http.Response, error) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	})}}
	var restarted *httptest.Server
	reconnects := 0
	reconnect := func() (myce.Client, error) {
		if restarted == nil {
			return myce.Client{}, errors.New("queue restarting")
		}
		reconnects++
		return myce.Client{URL: restarted.URL, Token: "test-only"}, nil
	}
	var out, diagnostics bytes.Buffer
	pauses := 0
	err := waitJobsReporting(context.Background(), stuck, reconnect, []string{j.ID}, 0, &out, &diagnostics, clock, func(_ context.Context, d time.Duration) error {
		clock.advance(d)
		if pauses++; pauses == 1 {
			if e := q.Close(); e != nil {
				t.Fatal(e)
			}
			q = waitOpenQueue(t, db, checkpoints, clock)
			waitFinish(t, q, clock, true)
			restarted = httptest.NewServer(myce.API{Queue: q, Token: "test-only"}.Handler())
			t.Cleanup(restarted.Close)
		}
		if pauses > 50 {
			t.Fatalf("wait made no progress: %s", &diagnostics)
		}
		return nil
	}, false)
	if err != nil || reconnects != 1 || out.String() != j.ID+" succeeded\n" || !strings.Contains(diagnostics.String(), "blocked reading job "+j.ID+" (cause=timeout)") {
		t.Fatalf("%v reconnects=%d out=%s diagnostics=%s", err, reconnects, &out, &diagnostics)
	}
}

func TestWaitConciseStatesAndJSONReasons(t *testing.T) {
	for _, structured := range []bool{false, true} {
		t.Run(fmt.Sprint(structured), func(t *testing.T) {
			step := 0
			var projectedReads atomic.Int32
			reason := strings.Repeat("scheduler explanation ", 60) + "\nfull reason"
			states := []string{"queued", "queued", "running", "running", "succeeded"}
			stalled := &myce.AttemptStall{Kind: "stalled", Basis: "checkin_cadence", Checkins: 6, CPU: "unchanged", IO: "unavailable", WorkDir: "unchanged", ApplicationProgress: "unreported", LogOutput: "unobserved"}
			detail := func(i int) (string, *myce.AttemptStall) {
				if i == 3 {
					return fmt.Sprintf("%s %d", reason, 2), stalled
				}
				return fmt.Sprintf("%s %d", reason, i), nil
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				reason, stall := detail(step)
				if r.Method == "POST" && r.URL.Path == "/api/wait" {
					json.NewEncoder(w).Encode(myce.WaitReply{Jobs: []myce.WaitState{{ID: "job", State: states[step], Reason: reason, Stall: stall, Revision: uint64(step + 1), Spec: &myce.WaitSpec{}}}})
					return
				}
				if structured {
					if r.URL.Path != "/api/jobs/job" || r.URL.RawQuery != "" {
						projectedReads.Add(1)
						http.Error(w, "JSON must use full job reads", http.StatusBadRequest)
						return
					}
				}
				json.NewEncoder(w).Encode(myce.Job{ID: "job", State: states[step], Reason: reason, Stall: stall, DeadlineGuidance: &myce.DeadlineGuidance{Example: "deadline tutorial"}})
			}))
			defer server.Close()
			clock := &waitClock{now: time.Date(2026, 11, 6, 0, 0, 0, 0, time.UTC)}
			var out, diagnostics bytes.Buffer
			err := waitJobsReporting(context.Background(), myce.Client{URL: server.URL, Token: "fixture"}, nil, []string{"job"}, 0, &out, &diagnostics, clock, func(_ context.Context, d time.Duration) error {
				step++
				clock.advance(d)
				return nil
			}, structured)
			if err != nil {
				t.Fatal(err)
			}
			if !structured {
				if out.String() != "job succeeded\n" || diagnostics.String() != "job queued\njob running\njob running "+stalled.String()+"\n" {
					t.Fatalf("verbose or repeated states: %q %q", out.String(), diagnostics.String())
				}
			} else {
				lines := strings.Split(strings.TrimSpace(out.String()), "\n")
				if len(lines) != len(states) || diagnostics.Len() != 0 || projectedReads.Load() != 0 {
					t.Fatal("lost reason updates", out.String(), diagnostics.String())
				}
				for i, line := range lines {
					var j myce.Job
					reason, stall := detail(i)
					if err := json.Unmarshal([]byte(line), &j); err != nil || j.State != states[i] || j.Reason != reason || (j.Stall == nil) != (stall == nil) || stall != nil && *j.Stall != *stall {
						t.Fatal("truncated JSON diagnostics", line, err)
					}
				}
			}
		})
	}
	// The public flag must select the structured renderer too.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Both supported releases return batch state and full terminal details.
		if r.Method == http.MethodPost && r.URL.Path == "/api/wait" {
			fmt.Fprint(w, `{"jobs":[{"id":"job","state":"succeeded","revision":1}]}`)
			return
		}
		fmt.Fprint(w, `{"id":"job","state":"succeeded","reason":"full terminal reason"}`)
	}))
	defer server.Close()
	var out bytes.Buffer
	if err := waitCommand(context.Background(), []string{"job", "--json", "--queue", server.URL, "--token", "fixture"}, &out, io.Discard); err != nil || !strings.Contains(out.String(), `"reason":"full terminal reason"`) {
		t.Fatal("--json flag", err, out.String())
	}
}

func fixtureQueueCheckin(q *myce.Queue, c myce.Checkin) (myce.Reply, error) {
	keyed := c.AttemptProtocol != ""
	c.AttemptProtocol = "keyed-attempt-v1"
	if c.Running != nil {
		c.Attempts = []myce.AttemptReport{{Execution: *c.Running, Session: c.Machine.Session, Started: c.Started}}
	}
	c.Running, c.Started = nil, false
	r, err := q.CheckinKeyed(c)
	if !keyed {
		for _, a := range r.Attempts {
			if a.Job != nil {
				r.Job = a.Job
			}
			if len(c.Attempts) == 1 && c.Attempts[0].ID == a.ID && c.Attempts[0].Attempt == a.Attempt && c.Attempts[0].Session == a.Session {
				r.Stop, r.Kill, r.Hold = a.Stop, a.Kill, a.Hold
				r.GraceSeconds, r.PriorityStop, r.UserCancel = a.GraceSeconds, a.PriorityStop, a.UserCancel
			}
		}
	}
	return r, err
}
