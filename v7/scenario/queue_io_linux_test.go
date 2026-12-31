package scenario

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"mycelium/v7/contract"
)

func TestQueueMakesProgressDuringBlockedResultRead(t *testing.T) {
	t.Parallel()
	completing := make(chan struct{})
	readResult := make(chan struct{})
	returned := make(chan struct{})
	var first atomic.Bool
	l := newLive(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/workers/complete" || !first.CompareAndSwap(false, true) {
				next.ServeHTTP(w, r)
				return
			}
			close(completing)
			select {
			case <-r.Context().Done():
				return
			case <-readResult:
			}
			// The FIFO stands in for a blocked file open. Ask the worker to
			// retry once the FIFO is removed and the original file is back.
			next.ServeHTTP(httptest.NewRecorder(), r)
			close(returned)
			http.Error(w, "fixture result read interrupted", http.StatusServiceUnavailable)
		})
	})

	s := command("sh", "-ec", "printf first > result.txt", l.marker)
	s.AllowedMachines = []string{"fake-1"}
	s.Outputs = map[string]string{"result.txt": "result.txt"}
	j := l.submit(s)
	select {
	case <-completing:
	case <-time.After(20 * time.Second):
		t.Fatal("worker did not reach result publication")
	}
	ref := refOf("first")
	path := filepath.Join(l.root, "queue", "blobs", ref.SHA256[:2], ref.SHA256)
	if err := os.Rename(path, path+".saved"); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(path, 0600); err != nil {
		t.Fatal(err)
	}
	restore := func() {
		t.Helper()
		// Opening both ends wakes a reader even after its request times out.
		fd, err := unix.Open(path, unix.O_RDWR|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
		if err != nil {
			t.Error(err)
		} else {
			defer unix.Close(fd)
		}
		if err := os.Rename(path+".saved", path); err != nil {
			t.Error(err)
		}
	}
	defer func() {
		if restore != nil {
			restore()
		}
	}()
	close(readResult)

	ctx, cancel := context.WithTimeout(l.ctx, 12*time.Second)
	defer cancel()
	s = command("true")
	s.AllowedMachines = []string{"fake-2"}
	other, err := l.c.Submit(ctx, s, "")
	if err != nil {
		t.Fatalf("the other worker could not submit while result I/O stalled: %v", err)
	}
	for rev := other.Revision; ; {
		reply, err := l.c.Wait(ctx, contract.WaitRequest{IDs: []string{other.ID}, After: map[string]uint64{other.ID: rev}})
		if err != nil {
			t.Fatalf("the other worker could not settle while result I/O stalled: %v", err)
		}
		if len(reply.Jobs) == 0 {
			continue
		}
		state := reply.Jobs[0]
		if state.State == contract.StateSucceeded {
			break
		}
		if state.State.Terminal() {
			t.Fatalf("the other worker ended with %s", state.State)
		}
		rev = state.Revision
	}
	select {
	case <-returned:
		t.Fatal("result read returned before the FIFO was released")
	default:
	}
	restore()
	restore = nil
	l.finishes(j.ID)
	if got := l.job(j.ID); got.State != contract.StateSucceeded || got.Starts != 1 || l.result(got) != "first" {
		t.Fatalf("blocked result did not settle on its original attempt: %s, %d starts", got.State, got.Starts)
	}
}
