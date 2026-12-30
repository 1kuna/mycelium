package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
)

func testClient(t *testing.T, h http.Handler) *Client {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	c, err := New(Config{Queue: srv.URL, Token: "secret-token"})
	if err != nil {
		t.Fatal(err)
	}
	c.period = 20 * time.Millisecond
	return c
}

func TestReplicatedRoundRateLimit(t *testing.T) {
	var calls atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc(contract.RouteCheckin, func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			fmt.Fprint(w, `{"error":"busy","code":"too_busy"}`)
			return
		}
		fmt.Fprint(w, `{}`)
	})
	_, err := testClient(t, mux).Checkin(t.Context(), contract.Checkin{Round: 1})
	var api *contract.APIError
	if !errors.As(err, &api) || api.Status != http.StatusTooManyRequests || calls.Load() != 1 {
		t.Fatalf("client retried capacity without the worker: %v, calls %d", err, calls.Load())
	}
}

// The queue decided nothing yet, so even a call that isn't safe to repeat is
// sent again.
func TestACallWaitsForFileCopies(t *testing.T) {
	var calls atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/jobs", func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprintf(w, `{"code":%q}`, contract.CodeFileCopyPending)
			return
		}
		fmt.Fprint(w, `{"id":"j"}`)
	})
	job, err := testClient(t, mux).Submit(t.Context(), contract.Spec{Name: "t"}, "")
	if err != nil || job.ID != "j" || calls.Load() != 2 {
		t.Fatalf("job %q after %d calls: %v", job.ID, calls.Load(), err)
	}
}

func TestCheckinReturnsControlBeforeRetry(t *testing.T) {
	for _, round := range []uint64{0, 1} {
		t.Run(fmt.Sprint(round), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			defer cancel()
			var calls, releases atomic.Uint64
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"queue_progress":{"releases":%d,"waiting":3}}`, releases.Add(1))
			})
			mux.HandleFunc(contract.RouteCheckin, func(w http.ResponseWriter, r *http.Request) {
				io.Copy(io.Discard, r.Body)
				switch calls.Add(1) {
				case 1:
					<-r.Context().Done() // check-in wedged while other calls finish
				case 2:
					w.WriteHeader(http.StatusTooManyRequests)
					fmt.Fprint(w, `{"code":"too_busy"}`)
				default:
					fmt.Fprint(w, `{}`)
				}
			})
			c := testClient(t, mux)
			report := contract.Checkin{Machine: "m", Session: "s", Round: round}
			_, err := c.Checkin(ctx, report)
			var api *contract.APIError
			if !errors.As(err, &api) || api.Code != contract.CodeQueueStalled || calls.Load() != 1 {
				t.Fatalf("blocked exchange was not reported: %v, %d calls", err, calls.Load())
			}
			report.Retry = round != 0
			_, err = c.Checkin(ctx, report)
			if !errors.As(err, &api) || api.Status != http.StatusTooManyRequests || calls.Load() != 2 {
				t.Fatalf("refused exchange was not reported: %v, %d calls", err, calls.Load())
			}
			if _, err := c.Checkin(ctx, report); err != nil || calls.Load() != 3 {
				t.Fatalf("next worker exchange did not recover: %v, %d calls", err, calls.Load())
			}
		})
	}
}

func TestFrozenCheckin(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc(contract.RouteCheckin, func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get(contract.CheckinDeliveryHeader); got != "sender/9" {
			t.Errorf("check-in delivery header = %q", got)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != `{"round":8,"sample":{"old_field":1e6},"retry":true}` {
			t.Errorf("lost original check-in on retry: %s, %v", body, err)
		}
		fmt.Fprint(w, `{}`)
	})
	c := contract.Checkin{Round: 8, Retry: true, DeliverySession: "sender", DeliveryNumber: 9, Frozen: json.RawMessage(`{"round":8,"sample":{"old_field":1e6}}`)}
	if _, err := testClient(t, mux).Checkin(t.Context(), c); err != nil {
		t.Fatal(err)
	}
}

func TestWorkerCheckinReplyWithAdditiveFields(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc(contract.RouteCheckin, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{
			"period":1000000000,
			"future_queue_field":{"enabled":true},
			"directives":[
				{"ref":{"id":"job-1","attempt":1},"action":"stop","grace":10000000000,"future_stop_timing":1},
				{"ref":{"id":"job-2","attempt":1},"action":"future_action"}
			]
		}`)
	})
	c := testClient(t, mux)
	reply, err := c.Checkin(t.Context(), contract.Checkin{Machine: "m", Session: "s"})
	if err != nil {
		t.Fatal(err)
	}
	if reply.Period != time.Second || len(reply.Directives) != 2 {
		t.Fatalf("check-in reply: %+v", reply)
	}
	d := reply.Directives[0]
	if d.Ref != (contract.AttemptRef{Job: "job-1", Attempt: 1}) || d.Action != contract.ActStop || d.Grace != 10*time.Second {
		t.Fatalf("directive: %+v", d)
	}
	if d := reply.Directives[1]; d.Action != "future_action" {
		t.Fatalf("unknown directive: %+v", d)
	}
}

// A call fails with queue_stalled only when ping shows no committed
// progress while callers wait; a slow queue that keeps committing, or one
// nobody waits on, never stalls a call.
func TestQueueStalledOnlyWhenProgressStops(t *testing.T) {
	for _, tc := range []struct {
		name    string
		ping    func(n int64) map[string]float64
		stalled bool
	}{
		{"commits stop with callers waiting", func(int64) map[string]float64 { return map[string]float64{"releases": 7, "waiting": 2, "p99_ms": 1} }, true},
		{"commits advance", func(n int64) map[string]float64 {
			return map[string]float64{"releases": float64(n), "waiting": 2, "p99_ms": 1}
		}, false},
		{"nobody waiting", func(int64) map[string]float64 { return map[string]float64{"releases": 7, "waiting": 0, "p99_ms": 1} }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var pings atomic.Int64
				transport := recoveryTransport(func(r *http.Request) (*http.Response, error) {
					var payload any
					switch r.URL.Path {
					case "/api/ping":
						payload = map[string]any{"version": 1, "queue_progress": tc.ping(pings.Add(1))}
					case "/api/jobs/slow":
						select {
						case <-r.Context().Done():
							return nil, r.Context().Err()
						case <-time.After(400 * time.Millisecond):
							payload = contract.Job{ID: "slow", State: contract.StateRunning}
						}
					default:
						return nil, fmt.Errorf("unexpected request %s", r.URL.Path)
					}
					body, err := json.Marshal(payload)
					if err != nil {
						return nil, err
					}
					return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(body))}, nil
				})
				c, err := New(Config{Queue: "http://queue.invalid", HTTP: &http.Client{Transport: transport}})
				if err != nil {
					t.Fatal(err)
				}
				c.period = 20 * time.Millisecond
				job, err := c.Job(t.Context(), "slow", "")
				if tc.stalled {
					var api *contract.APIError
					if !errors.As(err, &api) || api.Code != contract.CodeQueueStalled {
						t.Fatalf("expected queue stall, got %v", err)
					}
				} else if err != nil || job.State != contract.StateRunning {
					t.Fatalf("expected running job, got %+v, %v", job, err)
				}
				if pings.Load() == 0 {
					t.Fatal("the stall rule never read /api/ping")
				}
			})
		})
	}
}

// The queue works for others while one read or upload gets no answer. The
// caller hears about it, a few times and not at every probe.
func TestUnansweredCallSaysSo(t *testing.T) {
	for _, call := range []string{"read", "upload"} {
		t.Run(call, func(t *testing.T) {
			t.Parallel()
			var pings atomic.Int64
			silent := func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"queue_progress":{"releases":%d,"waiting":2,"p99_ms":1}}`, pings.Add(1))
			})
			mux.HandleFunc("GET /api/jobs/slow", silent)
			mux.HandleFunc("/api/files/", silent)
			c := testClient(t, mux)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			var err error
			want, times := "still waiting", 3
			var notice bytes.Buffer
			c.retryOutput = writerFunc(func(b []byte) (int, error) {
				if times--; times == 0 {
					cancel()
				}
				return notice.Write(b)
			})
			if call == "read" {
				_, err = c.Job(ctx, "slow", "")
			} else {
				path := filepath.Join(t.TempDir(), "input")
				if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
				want, times = "still trying", 1
				_, err = c.PutPath(ctx, path)
			}
			c.retryMu.Lock()
			defer c.retryMu.Unlock()
			if !errors.Is(err, context.Canceled) || !strings.Contains(notice.String(), want) || call == "read" && pings.Load() <= 3 {
				t.Fatalf("%v after %d probes, said %q", err, pings.Load(), notice.String())
			}
		})
	}
}

// A live queue that stops committing trips the progress watch. Wait must
// keep the same revisions through recovery.
func TestWaitRecoversAfterStall(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var calls atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"queue_progress":{"releases":7,"waiting":2,"p99_ms":1}}`)
	})
	mux.HandleFunc(contract.RouteWait, func(w http.ResponseWriter, r *http.Request) {
		var req contract.WaitRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req.IDs) != 1 || req.IDs[0] != "job" || req.After["job"] != 7 {
			t.Errorf("wait request: %+v, %v", req, err)
		}
		switch calls.Add(1) {
		case 1:
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
				t.Error("progress watch did not interrupt the stalled poll")
			}
		case 2:
			http.Error(w, "request timed out", http.StatusRequestTimeout)
		default:
			fmt.Fprint(w, `{"jobs":[{"id":"job","revision":8,"state":"succeeded"}]}`)
		}
	})
	c := testClient(t, mux)
	var notice bytes.Buffer
	c.retryOutput = &notice
	reply, err := c.Wait(ctx, contract.WaitRequest{IDs: []string{"job"}, After: map[string]uint64{"job": 7}})
	if err != nil || len(reply.Jobs) != 1 || reply.Jobs[0].State != contract.StateSucceeded || reply.Jobs[0].Revision != 8 {
		t.Fatalf("wait after stall: %+v, %v", reply, err)
	}
	if calls.Load() != 3 || strings.Count(notice.String(), "\n") != 1 || !strings.Contains(notice.String(), "still waiting") {
		t.Fatalf("%d requests, notice %q", calls.Load(), notice.String())
	}
}

func TestCallWaitsForItsProgressWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		probing, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
		send := recoveryTransport(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/api/ping" {
				close(probing)
				<-r.Context().Done()
				close(cancelled)
				<-release
				return nil, r.Context().Err()
			}
			<-probing
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		})
		c, err := New(Config{Queue: "http://127.0.0.1", HTTP: &http.Client{Transport: send}})
		if err != nil {
			t.Fatal(err)
		}
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			if err := c.Call(t.Context(), http.MethodGet, "/api/test", nil, nil); err != nil {
				t.Error(err)
			}
		}()
		<-cancelled
		synctest.Wait()
		select {
		case <-returned:
			t.Error("request returned before its progress watch stopped")
		default:
		}
		close(release)
		<-returned
	})
}

func TestWaitHTTPFailures(t *testing.T) {
	for _, status := range []int{401, 404, 408, 429, 500, 501, 502, 503, 504} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			var calls atomic.Int64
			mux := http.NewServeMux()
			mux.HandleFunc(contract.RouteWait, func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) == 1 {
					http.Error(w, http.StatusText(status), status)
					return
				}
				fmt.Fprint(w, `{"jobs":[{"id":"job","revision":1,"state":"succeeded"}]}`)
			})
			c := testClient(t, mux)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			reply, err := c.Wait(ctx, contract.WaitRequest{IDs: []string{"job"}, Seconds: WaitSeconds})
			switch status {
			case 408, 429, 502, 503, 504:
				if err != nil || calls.Load() != 2 || len(reply.Jobs) != 1 || reply.Jobs[0].State != contract.StateSucceeded {
					t.Fatalf("wait after HTTP %d: %+v, %v", status, reply, err)
				}
			default:
				var api *contract.APIError
				if !errors.As(err, &api) || api.Status != status || calls.Load() != 1 {
					t.Fatalf("expected immediate HTTP %d, got %v from %d calls", status, err, calls.Load())
				}
			}
		})
	}
}

func TestUnreachableQueueHonorsCallerDeadline(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	c, _ := New(Config{Queue: url})
	c.period = 10 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	if _, err := c.Job(ctx, "x", ""); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read should stop at the caller's deadline: %v", err)
	}
}

func TestInterruptedDownloadHonorsCallerDeadline(t *testing.T) {
	for _, status := range []int{502, 503, 504} {
		t.Run(strconv.Itoa(status), func(t *testing.T) {
			dir := t.TempDir()
			dest := filepath.Join(dir, "result")
			if err := os.WriteFile(dest, []byte("previous"), 0o600); err != nil {
				t.Fatal(err)
			}
			synctest.Test(t, func(t *testing.T) {
				var calls atomic.Int64
				transport := recoveryTransport(func(r *http.Request) (*http.Response, error) {
					if r.URL.Path == "/api/ping" {
						return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
					}
					if calls.Add(1) == 1 {
						body := io.MultiReader(strings.NewReader("abc"), iotest.ErrReader(io.ErrUnexpectedEOF))
						return &http.Response{StatusCode: http.StatusOK, ContentLength: 6, Body: io.NopCloser(body)}, nil
					}
					return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader("queue restarting"))}, nil
				})
				c, err := New(Config{Queue: "http://queue.invalid", HTTP: &http.Client{Transport: transport}})
				if err != nil {
					t.Fatal(err)
				}
				c.period = 20 * time.Millisecond
				var notice bytes.Buffer
				c.retryOutput = &notice
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				ref := contract.FileRef{SizeBytes: 6, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("abcdef")))}
				started := time.Now()
				err = c.Get(ctx, ref, dest)
				if took := time.Since(started); took != 100*time.Millisecond {
					t.Fatalf("download took %v, want the caller's 100ms deadline", took)
				}
				if !errors.Is(err, context.DeadlineExceeded) || calls.Load() < 2 {
					t.Fatalf("download error = %v after %d calls", err, calls.Load())
				}
				got, err := os.ReadFile(dest)
				entries, dirErr := os.ReadDir(dir)
				if err != nil || string(got) != "previous" || dirErr != nil || len(entries) != 1 {
					t.Fatalf("destination = %q, %v; directory = %v, %v", got, err, entries, dirErr)
				}
				if got := notice.String(); strings.Count(got, "\n") != 1 || !strings.Contains(got, "restarting; retrying") {
					t.Fatalf("notice = %q", got)
				}
			})
		})
	}
}

type recoveryTransport func(*http.Request) (*http.Response, error)

func (f recoveryTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCheckinHintsAfterReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		id := contract.WorkerSession{Machine: "m", Session: "worker"}
		start := time.Now()
		var calls, wakes int
		send := recoveryTransport(func(r *http.Request) (*http.Response, error) {
			if r.URL.Path == "/api/ping" {
				return nil, io.EOF // unanswered progress check while waiting for a hint
			}
			var got contract.WorkerSession
			if r.Method+" "+r.URL.Path != contract.RouteCheckinHint || r.Header.Get(contract.WorkerProtocolHeader) != contract.WorkerProtocol ||
				json.NewDecoder(r.Body).Decode(&got) != nil || got != id {
				t.Fatal("expected one worker session and no control data")
			}
			calls++
			status, body := http.StatusOK, "false"
			switch calls {
			case 1:
				return nil, io.ErrUnexpectedEOF
			case 2:
				if time.Since(start) < time.Second {
					t.Fatal("retried a lost hint without backoff")
				}
				<-time.After(contract.CheckinHintWait)
			case 3:
				<-r.Context().Done()
				return nil, r.Context().Err()
			case 4:
				return &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{"Retry-After": {"20"}},
					Body: io.NopCloser(strings.NewReader("{}"))}, nil
			case 5:
				if time.Since(start) < 2*contract.CheckinHintWait+21*time.Second {
					t.Fatal("ignored request backoff")
				}
				body = "true"
			case 6:
				status, body = http.StatusNotFound, "{}" // a proxy, or an older queue
			case 7:
				status, body = http.StatusInternalServerError, "{}"
			case 8:
				body = "<html>"
			case 9:
				status, body = http.StatusUnauthorized, "{}"
			default:
				t.Fatal("kept trying after its login was refused")
			}
			return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
		})
		c, err := New(Config{Queue: "http://queue.invalid", HTTP: &http.Client{Transport: send}})
		if err != nil {
			t.Fatal(err)
		}
		c.WatchCheckins(t.Context(), id, func() { wakes++ })
		if calls != 9 || wakes != 1 {
			t.Fatalf("got %d waits, %d early check-ins", calls, wakes)
		}
	})
}

func TestCheckinHintsResumePromptlyAfterServerErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls int
		var recoveredAt time.Time
		transport := recoveryTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			switch calls {
			case 1, 2, 3, 4:
				if calls == 4 {
					recoveredAt = time.Now() // the queue returns after this error
				}
				return &http.Response{StatusCode: http.StatusInternalServerError, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			case 5:
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("true"))}, nil
			default:
				t.Fatal("kept requesting hints after cancellation")
				return nil, context.Canceled
			}
		})
		c, err := New(Config{Queue: "http://queue.invalid", HTTP: &http.Client{Transport: transport}})
		if err != nil {
			t.Fatal(err)
		}
		c.WatchCheckins(ctx, contract.WorkerSession{Machine: "m", Session: "worker"}, func() { cancel() })
		if calls != 5 || time.Since(recoveredAt) != time.Second {
			t.Fatalf("got %d requests, worker woke %v after the last server error", calls, time.Since(recoveredAt))
		}
	})
}

func TestInterruptedDownloadRecoversAfterLongQueueRestart(t *testing.T) {
	dir := t.TempDir()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
		defer cancel()
		started := time.Now()
		firstDownload := true
		transport := recoveryTransport(func(req *http.Request) (*http.Response, error) {
			resp := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header)}
			body := "{}"
			switch {
			case req.URL.Path == "/api/ping":
			case firstDownload:
				firstDownload = false
				resp.ContentLength = 6
				resp.Body = io.NopCloser(io.MultiReader(strings.NewReader("abc"), iotest.ErrReader(io.ErrUnexpectedEOF)))
				return resp, nil
			case time.Since(started) <= 2*time.Minute:
				resp.StatusCode = http.StatusServiceUnavailable
			default:
				if got := req.Header.Get("Range"); got != "bytes=3-" {
					t.Errorf("resume range: %q", got)
				}
				resp.StatusCode = http.StatusPartialContent
				resp.Header.Set("Content-Range", "bytes 3-5/6")
				resp.ContentLength = 3
				body = "def"
			}
			resp.Body = io.NopCloser(strings.NewReader(body))
			return resp, nil
		})
		c, err := New(Config{Queue: "http://queue.invalid", HTTP: &http.Client{Transport: transport}})
		if err != nil {
			t.Fatal(err)
		}
		dest := filepath.Join(dir, "recovered")
		ref := contract.FileRef{SizeBytes: 6, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("abcdef")))}
		if err := c.Get(ctx, ref, dest); err != nil {
			t.Fatal(err)
		}
		if got, err := os.ReadFile(dest); err != nil || string(got) != "abcdef" {
			t.Fatalf("download = %q, %v", got, err)
		}
	})
}

// A keyed submit whose reply is lost is replayed; the queue answers the
// identical repeat with the same job. An unkeyed submit is not replayed.
func TestKeyedSubmitReplayedAfterDroppedReply(t *testing.T) {
	var calls atomic.Int64
	jobs := map[string]string{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"queue_progress": map[string]float64{"releases": float64(calls.Load())}})
	})
	mux.HandleFunc("POST /api/jobs", func(w http.ResponseWriter, r *http.Request) {
		var spec contract.Spec
		json.NewDecoder(r.Body).Decode(&spec)
		id, ok := jobs[spec.SubmissionKey]
		if !ok {
			id = fmt.Sprintf("job-%d", len(jobs)+1)
			jobs[spec.SubmissionKey] = id
		}
		if calls.Add(1) == 1 { // committed, then the reply is lost
			conn, _, _ := w.(http.Hijacker).Hijack()
			conn.Close()
			return
		}
		json.NewEncoder(w).Encode(contract.Job{ID: id, State: contract.StateQueued})
	})
	c := testClient(t, mux)
	job, err := c.Submit(context.Background(), contract.Spec{Project: "p", SubmissionKey: "k1"}, "")
	if err != nil || job.ID != "job-1" || calls.Load() != 2 {
		t.Fatalf("job %q err %v after %d calls; want job-1 after one replay", job.ID, err, calls.Load())
	}
	calls.Store(0)
	_, err = c.Submit(context.Background(), contract.Spec{Project: "p"}, "")
	if !errors.Is(err, io.EOF) || calls.Load() != 1 || !strings.Contains(err.Error(), "check myce status before submitting again") {
		t.Fatalf("unkeyed submit: err %v after %d calls; want one call and an actionable ambiguous acknowledgement", err, calls.Load())
	}
}

func TestUnkeyedSubmitReplyUncertainty(t *testing.T) {
	for _, kind := range []string{"reset", "timeout", "proxy error", "short body", "invalid reply", "queue refusal"} {
		t.Run(kind, func(t *testing.T) {
			var calls atomic.Int32
			c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					fmt.Fprint(w, "{}")
					return
				}
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Error(err)
					return
				}
				calls.Add(1)
				switch kind {
				case "reset":
					conn, _, err := w.(http.Hijacker).Hijack()
					if err != nil {
						t.Error(err)
						return
					}
					tcp := conn.(*net.TCPConn)
					_ = tcp.SetLinger(0)
					_ = tcp.Close()
				case "timeout":
					<-r.Context().Done()
				case "proxy error":
					http.Error(w, "<html>upstream closed</html>", http.StatusBadGateway)
				case "short body":
					w.Header().Set("Content-Length", "64")
					fmt.Fprint(w, "{}")
				case "invalid reply":
					fmt.Fprint(w, `{"id":`)
				case "queue refusal":
					w.WriteHeader(http.StatusServiceUnavailable)
					fmt.Fprint(w, `{"code":"custody_pending","error":"check-in required"}`)
				}
			}))
			ctx := t.Context()
			if kind == "timeout" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, 250*time.Millisecond)
				defer cancel()
			}
			_, err := c.Submit(ctx, contract.Spec{Project: "fixture"}, "")
			wantAdvice := kind != "queue refusal"
			if err == nil || calls.Load() != 1 ||
				strings.Contains(err.Error(), "submission may have been accepted") != wantAdvice {
				t.Fatalf("submit error = %v after %d requests, want advice = %t", err, calls.Load(), wantAdvice)
			}
			var api *contract.APIError
			switch kind {
			case "reset":
				if !errors.Is(err, syscall.ECONNRESET) {
					t.Fatalf("reset cause lost: %v", err)
				}
			case "timeout":
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("deadline cause lost: %v", err)
				}
			case "short body":
				if !errors.Is(err, io.ErrUnexpectedEOF) {
					t.Fatalf("body read cause lost: %v", err)
				}
			case "proxy error":
				if !errors.As(err, &api) || api.Status != http.StatusBadGateway || api.Code != "request_failed" {
					t.Fatalf("proxy status and code lost: %v", err)
				}
			case "queue refusal":
				if !errors.As(err, &api) || api.Code != "custody_pending" {
					t.Fatalf("refusal code lost: %v", err)
				}
			}
		})
	}
}

func TestUnkeyedSubmitBeforeSending(t *testing.T) {
	for _, cause := range []error{io.EOF, syscall.ECONNREFUSED, context.DeadlineExceeded} {
		t.Run(cause.Error(), func(t *testing.T) {
			transport := &http.Transport{
				DialTLSContext: func(context.Context, string, string) (net.Conn, error) {
					return nil, cause
				},
			}
			c, err := New(Config{Queue: "https://queue.invalid", HTTP: &http.Client{Transport: transport}})
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.Submit(t.Context(), contract.Spec{Project: "fixture"}, "")
			if !errors.Is(err, cause) || strings.Contains(err.Error(), "may have been accepted") {
				t.Fatalf("pre-send error = %v, want %v without acceptance advice", err, cause)
			}
		})
	}
}

func TestSubmitRequiresJobID(t *testing.T) {
	for _, body := range []string{`{}`, `null`, `{"id":""}`} {
		t.Run(body, func(t *testing.T) {
			var calls atomic.Int64
			c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/jobs" {
					calls.Add(1)
				}
				fmt.Fprint(w, body)
			}))
			_, err := c.Submit(t.Context(), contract.Spec{Project: "sample", SubmissionKey: "same-intent"}, "")
			if err == nil || !strings.Contains(err.Error(), "missing a job ID") || calls.Load() != 1 {
				t.Fatalf("submission error = %v after %d requests", err, calls.Load())
			}
		})
	}
}

func TestErrorEnvelopeAndRetryAfter(t *testing.T) {
	var calls atomic.Int64
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/jobs/x/pause", func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(429)
			w.Write([]byte(`{"error":"busy","code":"too_busy"}`))
			return
		}
		w.WriteHeader(409)
		w.Write([]byte(`{"error":"stale pause","code":"request_stale","field":"if_revision"}`))
	})
	err := testClient(t, mux).Call(context.Background(), http.MethodPost, "/api/jobs/x/pause", map[string]string{}, nil)
	var api *contract.APIError
	if !errors.As(err, &api) || api.Status != 409 || api.Code != "request_stale" || api.Field != "if_revision" {
		t.Fatalf("got %#v", err)
	}
}

// fakeStore is a minimal tus and blob server.
func fakeStore(t *testing.T, breakAt, missingStatus int) (*Client, map[string][]byte) {
	blobs, partial := map[string][]byte{}, map[string][]byte{}
	lengths := map[string]int64{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{}`)) })
	blob := func(w http.ResponseWriter, r *http.Request) {
		b, ok := blobs[r.PathValue("h")]
		if !ok {
			w.WriteHeader(missingStatus)
			return
		}
		w.Header().Set("ETag", `"`+r.PathValue("h")+`"`)
		from := 0
		if rg := r.Header.Get("Range"); rg != "" {
			fmt.Sscanf(rg, "bytes=%d-", &from)
			w.Header().Set("Content-Length", strconv.Itoa(len(b)-from))
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", from, len(b)-1, len(b)))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.Header().Set("Content-Length", strconv.Itoa(len(b)))
		}
		if r.Method == http.MethodHead {
			return
		}
		if breakAt > 0 && from == 0 { // send part, then break the stream
			w.Write(b[:breakAt])
			w.(http.Flusher).Flush()
			conn, _, _ := w.(http.Hijacker).Hijack()
			conn.Close()
			return
		}
		w.Write(b[from:])
	}
	mux.HandleFunc("GET /api/files/blobs/{h}", blob)
	mux.HandleFunc("HEAD /api/files/blobs/{h}", blob)
	mux.HandleFunc("POST /api/files/uploads/", func(w http.ResponseWriter, r *http.Request) {
		ref, ok := contract.DeclaredUpload(r.Header.Get("Upload-Metadata"), r.Header.Get("Upload-Length"))
		if !ok {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		lengths[ref.SHA256] = ref.SizeBytes
		w.WriteHeader(http.StatusCreated)
	})
	mux.HandleFunc("HEAD /api/files/uploads/{h}", func(w http.ResponseWriter, r *http.Request) {
		if _, done := blobs[r.PathValue("h")]; done {
			w.WriteHeader(404)
			return
		}
		w.Header().Set("Upload-Offset", strconv.Itoa(len(partial[r.PathValue("h")])))
		w.Header().Set("Upload-Length", strconv.FormatInt(lengths[r.PathValue("h")], 10))
	})
	mux.HandleFunc("PATCH /api/files/uploads/{h}", func(w http.ResponseWriter, r *http.Request) {
		h := r.PathValue("h")
		buf := make([]byte, r.ContentLength)
		r.Body.Read(buf)
		partial[h] = append(partial[h], buf...)
		if sum := sha256.Sum256(partial[h]); hex.EncodeToString(sum[:]) == h {
			blobs[h] = partial[h]
			w.Header().Set("X-Myce-Verified-Upload", h)
		}
		w.WriteHeader(204)
	})
	return testClient(t, mux), blobs
}

func TestPutThenGetResumesAndVerifies(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusGone} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			testPutThenGet(t, status)
		})
	}
}

func TestDownloadVerifiesAllBytesWhenResponseEndsEarly(t *testing.T) {
	for _, body := range []string{"result", "spoilt"} {
		t.Run(body, func(t *testing.T) {
			var requests atomic.Int64
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/files/blobs/{sha}", func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				w.Write([]byte(body))
				w.(http.Flusher).Flush()
				panic(http.ErrAbortHandler) // all bytes arrived, the final HTTP chunk did not
			})
			sha := sha256.Sum256([]byte("result"))
			ref := contract.FileRef{SHA256: hex.EncodeToString(sha[:]), SizeBytes: 6}
			dest := filepath.Join(t.TempDir(), "result")
			err := testClient(t, mux).Get(t.Context(), ref, dest)
			if body == "result" {
				got, readErr := os.ReadFile(dest)
				if err != nil || readErr != nil || string(got) != body {
					t.Fatalf("download: %v, saved bytes: %q (%v)", err, got, readErr)
				}
			} else if err == nil || !strings.Contains(err.Error(), "download verification failed") {
				t.Fatalf("expected digest refusal, got %v", err)
			}
			if got := requests.Load(); got != 1 {
				t.Fatalf("download made %d requests", got)
			}
		})
	}
}

func testPutThenGet(t *testing.T, missingStatus int) {
	c, blobs := fakeStore(t, 3, missingStatus)
	dir := t.TempDir()
	src := filepath.Join(dir, "in.txt")
	os.WriteFile(src, []byte("verified bytes"), 0o600)
	ref, err := c.PutPath(context.Background(), src)
	if err != nil || len(blobs) != 1 {
		t.Fatalf("put: %v (%d blobs)", err, len(blobs))
	}
	dest := filepath.Join(dir, "out", "got.txt")
	if err := c.Get(context.Background(), ref, dest); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(dest); string(b) != "verified bytes" {
		t.Fatalf("got %q", b)
	}
	// A shared folder under a worker's data root makes a Mac refuse every job.
	if info, err := os.Stat(filepath.Dir(dest)); err != nil || runtime.GOOS != "windows" && info.Mode().Perm() != 0o700 {
		t.Fatalf("download folder is not private: %v, %v", info, err)
	}
	blobs[ref.SHA256] = []byte("tampered bytes")
	if err := c.Get(context.Background(), ref, filepath.Join(dir, "bad")); err == nil {
		t.Fatal("a corrupted download verified")
	}
	if _, err := os.Stat(filepath.Join(dir, "bad")); !os.IsNotExist(err) {
		t.Fatal("a corrupted download was published")
	}
}

// An r6.77 joining file (its address and the hex SHA-256 of the queue's
// certificate) reaches the queue unchanged; any other identity is refused.
func TestJoiningFilePinsTheQueue(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer fleet-token" {
			w.WriteHeader(401)
		}
		w.Write([]byte(`{}`))
	}))
	defer srv.Close()
	sum := sha256.Sum256(srv.Certificate().Raw)
	good := hex.EncodeToString(sum[:])
	other := strings.Repeat("ab", 32)
	for pin, ok := range map[string]bool{good: true, other: false} {
		path := filepath.Join(t.TempDir(), "joining.json")
		os.WriteFile(path, []byte(`{"version":1,"fingerprint":"`+pin+`","token":"fleet-token","address":"`+srv.URL+`"}`), 0o600)
		c, err := New(Config{JoiningFile: path})
		if err != nil {
			t.Fatal(err)
		}
		c.period = 10 * time.Millisecond
		err = c.Call(context.Background(), http.MethodGet, "/api/status", nil, nil)
		if (err == nil) != ok || !ok && !errors.Is(err, contract.ErrIdentity) {
			t.Errorf("pin %s: err %v", pin, err)
		}
		// The Python client can read an installation that keeps the
		// address only in its joining file. Its CLI must use the same pin.
		config := filepath.Join(t.TempDir(), "config.json")
		data, _ := json.Marshal(contract.NodeConfig{JoiningFile: path})
		if err := os.WriteFile(config, data, 0600); err != nil {
			t.Fatal(err)
		}
		c, err = FromInstalled(config)
		if err != nil || c.base.String() != srv.URL || c.pin != pin || c.token != "fleet-token" {
			t.Fatalf("installed joining authority: %v", err)
		}
	}
}

func TestResolveJoiningFileUsesAlternateQueueAddress(t *testing.T) {
	active := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, "{}")
	}))
	defer active.Close()
	old := httptest.NewTLSServer(http.NotFoundHandler())
	old.Close()
	file := filepath.Join(t.TempDir(), "joining.json")
	data, err := json.Marshal(Joining{
		Version: 1, Token: "fixture", Fingerprint: contract.Fingerprint(active.Certificate().Raw),
		Address: old.URL, Others: []string{active.URL},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, data, 0600); err != nil {
		t.Fatal(err)
	}
	c, err := Resolve("", Config{JoiningFile: file, RetryOutput: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := c.Call(ctx, http.MethodGet, "/api/status", nil, nil); err != nil {
		t.Fatalf("could not reach the alternate queue address from the joining file: %v", err)
	}
}

// An empty list means none, also after the file is written again, and a
// misspelled setting rebuilds nothing rather than everything.
func TestReadInstalledRebuildSettings(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	for text, want := range map[string]struct {
		platforms, projects []string
		unknown             string
	}{
		`{}`:                          {},
		`{"rebuild_projects": []}`:    {projects: []string{}},
		`{"rebuild_projects": ["a"]}`: {projects: []string{"a"}},
		`{"rebuild_for": ["cuda"], "rebuild_project": ["a"]}`: {platforms: []string{}, unknown: `"rebuild_project"`},
		`{"rebiuld_for": []}`: {platforms: []string{}, unknown: `"rebiuld_for"`},
	} {
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			got, err := ReadInstalled(path)
			if err != nil || !reflect.DeepEqual(got.RebuildFor, want.platforms) || !reflect.DeepEqual(got.RebuildOnly, want.projects) || got.Unknown != want.unknown {
				t.Errorf("%s: platforms %#v, projects %#v, unknown %q, %v", text, got.RebuildFor, got.RebuildOnly, got.Unknown, err)
			}
			again, err := json.Marshal(got)
			if err == nil {
				err = os.WriteFile(path, again, 0o600)
			}
			if err != nil {
				t.Fatal(err)
			}
			want.unknown = "" // writing the file leaves it out, and what it switched off stays off
		}
	}
}

func TestReadInstalledReportsDamagedDefaultConfig(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	paths := DefaultConfigs()
	if err := os.MkdirAll(filepath.Dir(paths[0]), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths[0], []byte(`{"host":`), 0o600); err != nil {
		t.Fatal(err)
	}
	var malformed *json.SyntaxError
	if _, err := ReadInstalled(""); !errors.As(err, &malformed) {
		t.Fatalf("error = %v, want worker config syntax error", err)
	}
	if err := os.MkdirAll(filepath.Dir(paths[1]), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(paths[1], []byte(`{"host":"queue"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if cfg, err := ReadInstalled(""); err != nil || cfg.Host != "queue" {
		t.Fatalf("fallback config host = %q, error = %v", cfg.Host, err)
	}
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(b []byte) (int, error) { return f(b) }

func TestWaitRetriesSpreadAfterQueueRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const clients = 200
		start := time.Now()
		var buckets [10]atomic.Int64
		replies := make(chan error, clients)
		for range clients {
			go func() {
				calls := 0
				send := recoveryTransport(func(r *http.Request) (*http.Response, error) {
					if r.URL.Path == "/api/ping" {
						return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
					}
					var req contract.WaitRequest
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.After["job"] != 7 {
						t.Errorf("retry must preserve the wait cursor: %+v, %v", req, err)
					}
					calls++
					if calls == 1 {
						return &http.Response{StatusCode: http.StatusServiceUnavailable,
							Header: http.Header{"Retry-After": {"2"}}, Body: io.NopCloser(strings.NewReader("{}"))}, nil
					}
					elapsed := time.Since(start)
					if elapsed < 2*time.Second || elapsed >= 3*time.Second {
						t.Errorf("retry at %s, want within one recovery period after Retry-After", elapsed)
					} else {
						buckets[(elapsed-2*time.Second)/(100*time.Millisecond)].Add(1)
					}
					return &http.Response{StatusCode: http.StatusOK,
						Body: io.NopCloser(strings.NewReader(`{"jobs":[{"id":"job","revision":8,"state":"succeeded"}]}`))}, nil
				})
				c, err := New(Config{Queue: "http://127.0.0.1", HTTP: &http.Client{Transport: send}, RetryOutput: io.Discard})
				if err == nil {
					var reply contract.WaitReply
					reply, err = c.Wait(t.Context(), contract.WaitRequest{
						IDs: []string{"job"}, After: map[string]uint64{"job": 7}, Seconds: WaitSeconds,
					})
					if err == nil && (len(reply.Jobs) != 1 || reply.Jobs[0].Revision != 8) {
						err = fmt.Errorf("unexpected wait reply: %+v", reply)
					}
				}
				replies <- err
			}()
		}
		for range clients {
			if err := <-replies; err != nil {
				t.Error(err)
			}
		}
		var counts [10]int64
		for i := range buckets {
			counts[i] = buckets[i].Load()
		}
		t.Logf("retries per 100ms: %v", counts)
		for _, n := range counts {
			if n > clients/2 {
				t.Fatalf("most waiters reconnected in one 100ms bucket: %v", counts)
			}
		}
	})
}

func TestSubmitOptInTranslationRefusals(t *testing.T) {
	var calls atomic.Int64
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		fmt.Fprint(w, `{"code":"request_invalid","error":"invalid request"}`)
	}))
	s := contract.Spec{Project: "p", SubmissionKey: "translate", Needs: contract.ResourceNeeds{
		Translate: "cuda", Platform: contract.Platform{Required: []string{"metal"}},
	}}
	for _, tc := range []struct {
		change func(*contract.Spec)
		want   string
	}{
		{func(s *contract.Spec) { s.Class = "production" }, "production jobs"},
		{func(s *contract.Spec) { s.Advanced = &contract.Advanced{WorkerData: contract.WorkerDataEphemeral} }, "private or customer data"},
		{func(s *contract.Spec) {}, "update the queue"},
	} {
		next := s
		tc.change(&next)
		if _, err := c.Submit(t.Context(), next, ""); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("wanted %q, got %v", tc.want, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("sent %d requests, want only the allowed submission", calls.Load())
	}
}
