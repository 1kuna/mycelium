package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"mycelium/v7/contract"
)

// roomy is a disk with plenty of room above any floor.
func roomy(string) (uint64, uint64, error) { return 1 << 50, 1 << 51, nil }

type queueSide struct {
	store *Store
	srv   *httptest.Server
	t     contract.Transfer
}

// newQueueSide serves a store over HTTP with the bearer check package api
// puts in front of it, and returns a transfer pointed at it.
func newQueueSide(t testing.TB, opts ...StoreOption) *queueSide {
	t.Helper()
	b, err := OpenStore(t.TempDir(), 0, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return serveQueueSide(t, b)
}

func serveQueueSide(t testing.TB, s *Store) *queueSide {
	t.Helper()
	s.disk = roomy
	h := s.Handler()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret-token" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return &queueSide{store: s, srv: srv, t: NewTransfer(srv.URL, "secret-token", srv.Client())}
}

// directReads serves downloads without sockets so synctest can advance time.
func (q *queueSide) directReads(req *http.Request) (*http.Response, error) {
	rec := httptest.NewRecorder()
	q.srv.Config.Handler.ServeHTTP(rec, req)
	return rec.Result(), nil
}

func (q *queueSide) storeBytes(t *testing.T, data []byte) contract.FileRef {
	t.Helper()
	ref := refOf(data)
	if err := q.store.Put(t.Context(), bytes.NewReader(data), ref); err != nil {
		t.Fatal(err)
	}
	return ref
}

func refOf(data []byte) contract.FileRef {
	sum := sha256.Sum256(data)
	return contract.FileRef{SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(data))}
}

func writeFile(t testing.TB, path string, data []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// pattern is n fixed bytes that zstd cannot shrink, so tests can count what
// crosses the wire.
func pattern(n int) []byte {
	b := make([]byte, n)
	rand.NewChaCha8([32]byte{}).Read(b)
	return b
}

// carried reports whether wire is size incompressible bytes plus framing.
func carried(wire, size int64) bool { return wire >= size && wire <= size+size/1000 }

// fakeQueue is the queue's file reference index, enough to drive retention:
// it learns uploads through OnStored, holds live jobs' inputs, condemns the
// rest after the cutoff, and refuses a submit naming a condemned file as
// retryable until the next CondemnFiles call ends the condemnation.
type fakeQueue struct {
	contract.Queue
	clock     contract.Clock
	mu        sync.Mutex
	uploaded  map[string]time.Time
	held      map[string]bool
	condemned map[string]bool
}

func newFakeQueue(clock contract.Clock) *fakeQueue {
	return &fakeQueue{clock: clock, uploaded: map[string]time.Time{}, held: map[string]bool{}, condemned: map[string]bool{}}
}

func (q *fakeQueue) stored(ref contract.FileRef) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.uploaded[ref.SHA256] = q.clock.Now()
	return nil
}

func (q *fakeQueue) FinishFileSweep(_ context.Context, removed []contract.FileRef) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, f := range removed {
		delete(q.uploaded, f.SHA256)
	}
	q.condemned = map[string]bool{}
	return nil
}

func (q *fakeQueue) CondemnFiles(_ context.Context, before time.Time) ([]contract.FileRef, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.condemned = map[string]bool{}
	var out []contract.FileRef
	for sha, at := range q.uploaded {
		if !q.held[sha] && at.Before(before) {
			q.condemned[sha] = true
			out = append(out, contract.FileRef{SHA256: sha})
		}
	}
	return out, nil
}

// submit stands for core.Submit's file check: Stat outside the lock, then
// the condemnation fence inside it.
func (q *fakeQueue) submit(ctx context.Context, b contract.Blobs, ref contract.FileRef) error {
	ok, err := b.Stat(ctx, ref)
	if err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if !ok || q.condemned[ref.SHA256] {
		return &contract.APIError{Status: http.StatusServiceUnavailable, Code: "file_condemned", RetryAfter: time.Second}
	}
	q.held[ref.SHA256] = true
	return nil
}

// fakeWorkerAPI accepts checkpoints like core: the current attempt only,
// above the accepted generation, every file in the store.
type fakeWorkerAPI struct {
	b        contract.Blobs
	current  contract.AttemptRef
	mu       sync.Mutex
	accepted contract.FileCheckpoint
	sent     int // publications received, accepted or not
	stale    bool
}

func (a *fakeWorkerAPI) Checkin(context.Context, contract.Checkin) (contract.CheckinReply, error) {
	return contract.CheckinReply{}, nil
}
func (a *fakeWorkerAPI) Complete(context.Context, contract.AttemptResult) error { return nil }
func (a *fakeWorkerAPI) AppendLogs(context.Context, contract.LogBatch) error    { return nil }
func (a *fakeWorkerAPI) Sleep(context.Context, contract.SleepNotice) error      { return nil }
func (a *fakeWorkerAPI) PublishCheckpoint(ctx context.Context, p contract.CheckpointPublication) (contract.CheckpointAck, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.sent++
	if a.stale || p.Ref != a.current {
		return contract.CheckpointAck{}, contract.ErrStale
	}
	if p.Checkpoint.Generation <= a.accepted.Generation {
		return contract.CheckpointAck{Generation: a.accepted.Generation}, nil
	}
	for _, ref := range append(mapValues(p.Checkpoint.Files), p.Marker) {
		if ok, err := a.b.Stat(ctx, ref); err != nil || !ok {
			return contract.CheckpointAck{Generation: a.accepted.Generation}, nil
		}
	}
	a.accepted = p.Checkpoint
	return contract.CheckpointAck{Accepted: true, Generation: p.Checkpoint.Generation}, nil
}

func (a *fakeWorkerAPI) generation() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.accepted.Generation
}

func mapValues(m contract.FileManifest) []contract.FileRef {
	var out []contract.FileRef
	for _, v := range m {
		out = append(out, v)
	}
	return out
}

func causeCode(t *testing.T, err error) contract.Cause {
	t.Helper()
	c, ok := CauseOf(err)
	if !ok {
		t.Fatalf("error %v has no typed cause", err)
	}
	return c
}

// putPath uploads the file at path through t.
func putPath(ctx context.Context, t contract.Transfer, path string) (contract.FileRef, error) {
	f, err := os.Open(path)
	if err != nil {
		return contract.FileRef{}, err
	}
	defer f.Close()
	return t.Put(ctx, f)
}
