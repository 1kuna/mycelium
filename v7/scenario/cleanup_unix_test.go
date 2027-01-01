//go:build darwin || linux

package scenario

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/contract"
)

func checkMountedCleanup(t *testing.T, mountVolume func(*testing.T, string) func()) {
	completing := make(chan contract.AttemptRef, 1)
	accept := make(chan struct{})
	release := sync.OnceFunc(func() { close(accept) })
	var first, held atomic.Bool
	l := newLive(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/workers/complete":
				if first.CompareAndSwap(false, true) {
					data, err := io.ReadAll(r.Body)
					var result contract.AttemptResult
					if err != nil || json.Unmarshal(data, &result) != nil {
						t.Error("cannot read completion")
						http.Error(w, "invalid completion", http.StatusBadRequest)
						return
					}
					r.Body = io.NopCloser(bytes.NewReader(data))
					completing <- result.Ref
					select {
					case <-accept:
					case <-r.Context().Done():
						return
					}
				}
			case "/api/workers/checkin":
				data, err := io.ReadAll(r.Body)
				var checkin contract.Checkin
				if err != nil || json.Unmarshal(data, &checkin) != nil {
					t.Error("cannot read check-in")
					http.Error(w, "invalid check-in", http.StatusBadRequest)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(data))
				for _, a := range checkin.Attempts {
					if a.FilesStay && strings.Contains(a.Held, "fixture-volume") {
						held.Store(true)
					}
				}
			}
			next.ServeHTTP(w, r)
		})
	})
	defer release()
	s := sized(command("true"), 1)
	s.AllowedMachines = []string{"fake-1"}
	s.WorkerData = contract.WorkerDataEphemeral
	j := l.submit(s)
	select {
	case ref := <-completing:
		if ref.Job != j.ID || ref.Attempt != 1 {
			t.Fatalf("unexpected completion: %+v", ref)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("worker did not submit its result")
	}
	state := l.workers["fake-1"].node.StateRoot
	attempts := filepath.Join(state, "attempts")
	root := filepath.Join(attempts, j.ID+"-1")
	// Not an attempt name: the worker reclaims an attempt whose job the queue does not know.
	unowned := filepath.Join(attempts, "unowned-folder", "sentinel")
	if err := os.Mkdir(filepath.Dir(unowned), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unowned, []byte("unowned data"), 0600); err != nil {
		t.Fatal(err)
	}
	mount := filepath.Join(root, "fixture-volume")
	if err := os.Mkdir(mount, 0700); err != nil {
		t.Fatal(err)
	}
	detach := mountVolume(t, mount)
	sentinel := filepath.Join(mount, "sentinel")
	if err := os.WriteFile(sentinel, []byte("mounted data"), 0600); err != nil {
		t.Fatal(err)
	}
	release()
	l.eventually("worker reports mounted data left in place", held.Load)
	if got, err := os.ReadFile(sentinel); err != nil || string(got) != "mounted data" {
		t.Fatalf("mounted data after release: %q, %v", got, err)
	}
	if j := l.job(j.ID); j.WorkerDataDeletions[1].Verified {
		t.Fatal("queue recorded deletion with a mounted filesystem still present")
	}
	s = sized(command("true"), 1)
	s.AllowedMachines = []string{"fake-1"}
	other := l.submit(s)
	l.finishes(other.ID)
	if got := l.job(other.ID); got.State != contract.StateSucceeded {
		t.Fatalf("other job did not finish: %s", got.State)
	}
	detach()
	l.eventually("worker confirms deletion after the volume detaches", func() bool {
		return l.job(j.ID).WorkerDataDeletions[1].Verified
	})
	if _, err := os.Stat(root); !os.IsNotExist(err) {
		t.Fatalf("released attempt directory after detach: %v", err)
	}
	l.stopWorker("fake-1")
	l.startWorker("fake-1")
	l.awaitBound("fake-1")
	if got, err := os.ReadFile(unowned); err != nil || string(got) != "unowned data" {
		t.Fatalf("unowned data after cleanup and worker restart: %q, %v", got, err)
	}
}
