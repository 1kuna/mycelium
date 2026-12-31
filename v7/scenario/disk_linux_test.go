package scenario

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func TestWorkerRetriesResultAfterFullUploadVolume(t *testing.T) {
	if !mountNamespace(t) {
		return
	}
	ref := refOf(strings.Repeat("X", 2<<20))
	failed := make(chan int, 1)
	var once sync.Once
	var lostReply atomic.Bool
	l := newLive(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPatch && r.URL.Path == contract.RouteUploads+ref.SHA256 {
				rec := httptest.NewRecorder()
				next.ServeHTTP(rec, r)
				once.Do(func() { failed <- rec.Code })
				if rec.Code == http.StatusNoContent && lostReply.CompareAndSwap(false, true) {
					http.Error(w, "upload reply lost after commit", http.StatusBadGateway)
					return
				}
				for k, v := range rec.Header() {
					w.Header()[k] = v
				}
				w.WriteHeader(rec.Code)
				_, _ = rec.Body.WriteTo(w)
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	uploads := filepath.Join(l.root, "queue", "uploads")
	detach := mountCleanupFixture(t, uploads)
	s := sized(command("sh", "-ec", "head -c 2097152 /dev/zero | tr '\\000' X > result.txt", l.marker), 1)
	s.Outputs = map[string]string{"result.txt": "result.txt"}
	j := l.submit(s)
	select {
	case status := <-failed:
		if status != http.StatusServiceUnavailable {
			t.Fatalf("partial upload returned HTTP %d", status)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("worker did not try to publish its result")
	}
	info, err := os.Stat(filepath.Join(uploads, ref.SHA256))
	if err != nil {
		t.Fatal(err)
	}
	if info.Size() <= 0 || info.Size() >= ref.SizeBytes {
		t.Fatalf("expected disk to fill after a partial write, wrote %d of %d bytes", info.Size(), ref.SizeBytes)
	}
	if got := l.job(j.ID); got.State.Terminal() || len(got.OutputRefs) != 0 {
		t.Fatalf("partial upload settled the job: %s, refs %v", got.State, got.OutputRefs)
	}
	detach()
	l.finishes(j.ID)
	got := l.job(j.ID)
	if !lostReply.Load() {
		t.Fatal("fixture never lost a successful upload reply")
	}
	if got.State != contract.StateSucceeded || got.Attempt != 1 || got.Starts != 1 || !got.OutputRefs["result.txt"].SameBytes(ref) {
		t.Fatalf("after space returned: %s, attempt %d, %d starts, refs %v", got.State, got.Attempt, got.Starts, got.OutputRefs)
	}
	if result := refOf(l.result(got)); !result.SameBytes(ref) {
		t.Fatal("the published result differs from the original output")
	}
}
