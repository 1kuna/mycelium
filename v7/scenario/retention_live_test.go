package scenario

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/files"
)

type retentionClock struct {
	contract.SystemClock
	advance atomic.Int64
}

func (c *retentionClock) Now() time.Time {
	return c.SystemClock.Now().Add(time.Duration(c.advance.Load()))
}

func TestWorkerReusesResultBytesWhileTheOldJobExpires(t *testing.T) {
	t.Parallel()
	clock := new(retentionClock)
	const retention = time.Second
	waiting, resume := make(chan struct{}), make(chan struct{})
	resumeCompletion := sync.OnceFunc(func() { close(resume) })
	var held atomic.Bool
	l := newLiveConfigured(t, nil, dev.QueueConfig{Clock: clock, Retention: retention}, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/workers/complete" {
				body, err := io.ReadAll(r.Body)
				var result contract.AttemptResult
				if err != nil || json.Unmarshal(body, &result) != nil {
					t.Error("could not read worker completion")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				if result.Machine == "fake-2" && held.CompareAndSwap(false, true) {
					close(waiting)
					select {
					case <-r.Context().Done():
						return
					case <-resume:
					}
				}
			}
			next.ServeHTTP(w, r)
		})
	})
	defer resumeCompletion()
	unused := filepath.Join(t.TempDir(), "unused")
	if err := os.WriteFile(unused, []byte("unclaimed bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	witness, err := l.c.PutPath(l.ctx, unused)
	if err != nil {
		t.Fatal(err)
	}

	// The fake worker also accounts for its own memory before launch.
	s := sized(command("sh", "-ec", "printf shared > result.txt", l.marker), 1)
	s.AllowedMachines = []string{"fake-1"}
	s.Outputs = map[string]string{"result.txt": "result.txt"}
	first := l.submit(s)
	l.finishes(first.ID)
	old := l.job(first.ID)
	if old.State != contract.StateSucceeded || old.FinishedAt == nil || old.OutputRefs["result.txt"].SHA256 == "" {
		t.Fatalf("first producer did not publish its result: %s", old.State)
	}
	clock.advance.Store(int64(2 * retention))
	s.AllowedMachines = []string{"fake-2"}
	second := l.submit(s)
	select {
	case <-waiting:
	case <-time.After(20 * time.Second):
		t.Fatal("second producer did not reach completion")
	}
	// The first producer and the control upload are both old. The second
	// producer has sent the same bytes but is held before it can name them.
	now := old.FinishedAt.Add(retention + time.Nanosecond)
	if err := files.Sweep(l.ctx, l.node.Queue, l.node.Blobs, retention, now); err != nil {
		t.Fatal(err)
	}
	blob := func(ref contract.FileRef) string {
		return filepath.Join(l.root, "queue", "blobs", ref.SHA256[:2], ref.SHA256)
	}
	if _, err := os.Stat(blob(witness)); !os.IsNotExist(err) {
		t.Fatalf("the sweep did not remove the unclaimed control: %v", err)
	}
	ref := old.OutputRefs["result.txt"]
	if data, err := os.ReadFile(blob(ref)); err != nil || string(data) != "shared" {
		t.Fatalf("the sweep removed reused bytes: %q, %v", data, err)
	}
	resumeCompletion()
	l.finishes(second.ID)
	got := l.job(second.ID)
	if got.State != contract.StateSucceeded || got.Starts != 1 || !got.OutputRefs["result.txt"].SameBytes(ref) {
		t.Fatalf("second producer did not settle its reused result: %s, %d starts, refs %v", got.State, got.Starts, got.OutputRefs)
	}
	s = sized(command("sh", "-ec", "cat input > result.txt", l.marker), 1)
	s.AllowedMachines = []string{"fake-1"}
	s.Files = contract.FileManifest{"input": ref}
	s.Outputs = map[string]string{"result.txt": "result.txt"}
	consumer := l.submit(s)
	l.finishes(consumer.ID)
	if got := l.job(consumer.ID); got.State != contract.StateSucceeded || l.result(got) != "shared" {
		t.Fatalf("consumer could not read the shared bytes: %s", got.State)
	}
}
