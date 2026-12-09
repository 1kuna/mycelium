package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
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

func TestCheckinLiveTreeAcrossQueueVersions(t *testing.T) {
	var current atomic.Bool
	var proofs, plain atomic.Int32
	c := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in contract.Checkin
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if in.Attempts[0].LiveTree {
			proofs.Add(1)
			if !current.Load() {
				w.WriteHeader(http.StatusBadRequest)
				json.NewEncoder(w).Encode(contract.APIError{Code: contract.CodeRequestInvalid, Field: "live_tree"})
				return
			}
		} else {
			plain.Add(1)
		}
		json.NewEncoder(w).Encode(contract.CheckinReply{AcceptsLiveTree: current.Load()})
	}))
	in := contract.Checkin{Attempts: []contract.AttemptReport{{Phase: contract.PhaseRunning, LiveTree: true}}}
	checkin := func(wantProof, wantPlain int32) {
		t.Helper()
		if _, err := c.Checkin(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		if proofs.Load() != wantProof || plain.Load() != wantPlain || !in.Attempts[0].LiveTree {
			t.Fatalf("check-ins with proof=%d without=%d, original report=%+v", proofs.Load(), plain.Load(), in.Attempts[0])
		}
	}
	checkin(1, 1) // the old queue rejects the field before reconciling
	checkin(1, 2) // send its schema without another rejected request
	current.Store(true)
	checkin(1, 3) // the new queue advertises support
	checkin(2, 3)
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
			var pings atomic.Int64
			mux := http.NewServeMux()
			mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, r *http.Request) {
				json.NewEncoder(w).Encode(map[string]any{"version": 1, "queue_progress": tc.ping(pings.Add(1))})
			})
			mux.HandleFunc("GET /api/jobs/slow", func(w http.ResponseWriter, r *http.Request) {
				select { // answers after 400ms unless the client gave up
				case <-r.Context().Done():
				case <-time.After(400 * time.Millisecond):
					json.NewEncoder(w).Encode(contract.Job{ID: "slow", State: contract.StateRunning})
				}
			})
			c := testClient(t, mux)
			_, err := c.Job(context.Background(), "slow", "")
			var api *contract.APIError
			if got := errors.As(err, &api) && api.Code == contract.CodeQueueStalled; got != tc.stalled {
				t.Fatalf("stalled=%v, want %v (err %v)", got, tc.stalled, err)
			}
			if pings.Load() == 0 {
				t.Fatal("the stall rule never read /api/ping")
			}
		})
	}
}

// An unreachable queue is a stall too: no answer is no progress.
func TestUnansweredQueueStalls(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()
	c, _ := New(Config{Queue: url})
	c.period = 10 * time.Millisecond
	_, err := c.Job(context.Background(), "x", "")
	var api *contract.APIError
	if !errors.As(err, &api) || api.Code != contract.CodeQueueStalled {
		t.Fatalf("got %v, want queue_stalled", err)
	}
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
	if _, err := c.Submit(context.Background(), contract.Spec{Project: "p"}, ""); err == nil || calls.Load() != 1 {
		t.Fatalf("unkeyed submit: err %v after %d calls; want one call and an error", err, calls.Load())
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
func fakeStore(t *testing.T, breakAt int) (*Client, map[string][]byte) {
	blobs, partial := map[string][]byte{}, map[string][]byte{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ping", func(w http.ResponseWriter, r *http.Request) { w.Write([]byte(`{}`)) })
	blob := func(w http.ResponseWriter, r *http.Request) {
		b, ok := blobs[r.PathValue("h")]
		if !ok {
			w.WriteHeader(404)
			return
		}
		w.Header().Set("ETag", `"`+r.PathValue("h")+`"`)
		from := 0
		if rg := r.Header.Get("Range"); rg != "" {
			fmt.Sscanf(rg, "bytes=%d-", &from)
			w.Header().Set("Content-Length", strconv.Itoa(len(b)-from))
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
	mux.HandleFunc("POST /api/files/uploads/", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(201) })
	mux.HandleFunc("HEAD /api/files/uploads/{h}", func(w http.ResponseWriter, r *http.Request) {
		if _, done := blobs[r.PathValue("h")]; done {
			w.WriteHeader(404)
			return
		}
		w.Header().Set("Upload-Offset", strconv.Itoa(len(partial[r.PathValue("h")])))
	})
	mux.HandleFunc("PATCH /api/files/uploads/{h}", func(w http.ResponseWriter, r *http.Request) {
		h := r.PathValue("h")
		buf := make([]byte, r.ContentLength)
		r.Body.Read(buf)
		partial[h] = append(partial[h], buf...)
		if sum := sha256.Sum256(partial[h]); hex.EncodeToString(sum[:]) == h {
			blobs[h] = partial[h]
		}
		w.WriteHeader(204)
	})
	return testClient(t, mux), blobs
}

func TestPutThenGetResumesAndVerifies(t *testing.T) {
	c, blobs := fakeStore(t, 3)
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
		if (err == nil) != ok || !ok && !errors.Is(err, ErrIdentity) {
			t.Errorf("pin %s: err %v", pin, err)
		}
	}
}
