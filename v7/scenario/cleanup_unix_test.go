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

	"mycelium/v7/cli"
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

func TestHostSettlesWithPrivateDeletionPending(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can remove the permission fixture")
	}
	const host = "fake-1"
	var blocked atomic.Bool
	l := newLive(t, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/workers/checkin" {
				data, err := io.ReadAll(r.Body)
				var c contract.Checkin
				if err != nil || json.Unmarshal(data, &c) != nil {
					t.Error("cannot read check-in")
					http.Error(w, "invalid check-in", http.StatusBadRequest)
					return
				}
				r.Body = io.NopCloser(bytes.NewReader(data))
				next.ServeHTTP(w, r)
				if c.Machine == host {
					for _, a := range c.Attempts {
						if a.FilesStay {
							blocked.Store(true)
						}
					}
				}
				return
			}
			next.ServeHTTP(w, r)
		})
	})
	parent := filepath.Join(l.workers[host].node.StateRoot, "attempts")
	t.Cleanup(func() { _ = os.Chmod(parent, 0700) })
	s := sized(command("chmod", "0500", parent), 1)
	s.AllowedMachines = []string{host}
	s.WorkerData = contract.WorkerDataEphemeral
	j := l.submit(s)
	l.finishes(j.ID)
	l.eventually("worker reports deletion blocked by permissions", blocked.Load)

	var out, stderr bytes.Buffer
	if code := cli.Main([]string{"host", "status", host, "--queue", l.srv.URL, "--token", "live-token"}, strings.NewReader(""), &out, &stderr); code != 0 {
		t.Fatalf("host status exited %d: %s", code, stderr.String())
	}
	// Keep the status proof independent of the test machine's temporary path.
	t.Logf("host status: %s", strings.ReplaceAll(out.String(), l.root, "<fixture>"))
	var st contract.HostState
	if err := json.Unmarshal(out.Bytes(), &st); err != nil || !st.Quiescent {
		t.Errorf("host with only disk cleanup left should be quiescent: %s (%v)", out.String(), err)
	}
	root := filepath.Join(parent, j.ID+"-1")
	if _, err := os.Stat(root); err != nil {
		t.Fatalf("blocked attempt directory: %v", err)
	}
	if len(st.DiskCleanup) != 1 || st.DiskCleanup[0].Ref.Job != j.ID ||
		!strings.Contains(st.DiskCleanup[0].Reason, "Owner UID") || st.DiskCleanup[0].Next == "" {
		t.Errorf("host status is missing the folder owner or next step: %+v", st.DiskCleanup)
	}
	if job := l.job(j.ID); job.WorkerDataPending[1] != host || job.WorkerDataDeletions[1].Verified {
		t.Fatalf("expected private deletion to remain pending: pending=%v deleted=%v", job.WorkerDataPending, job.WorkerDataDeletions)
	}
	// A worker restart is allowed here. The pending deletion survives it.
	l.stopWorker(host)
	blocked.Store(false)
	l.startWorker(host)
	l.eventually("worker resumes blocked deletion after restart", blocked.Load)
	if l.job(j.ID).WorkerDataDeletions[1].Verified {
		t.Fatal("restarted worker verified deletion while the attempt directory still exists")
	}
	if err := os.Chmod(parent, 0700); err != nil {
		t.Fatal(err)
	}
	l.eventually("worker confirms deletion after permissions are restored", func() bool {
		return l.job(j.ID).WorkerDataDeletions[1].Verified
	})
	if _, err := os.Lstat(root); !os.IsNotExist(err) {
		t.Fatalf("attempt directory after verified deletion: %v", err)
	}
}
