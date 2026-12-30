package scenario

import (
	"bytes"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"

	"mycelium/v7/client"
	"mycelium/v7/contract"
)

func TestWorkerResumesItsFinalCheckpoint(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("checkpoint moves require a confined Unix rename")
	}
	t.Parallel()
	for _, name := range []string{"intact", "damaged", "restart before Complete"} {
		t.Run(name, func(t *testing.T) {
			var blob atomic.Pointer[string]
			var downloads atomic.Int64
			var blockResult, replaying atomic.Bool
			var replayedSaves atomic.Int64
			blockResult.Store(name == "restart before Complete")
			l := newLive(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if blockResult.Load() && r.Method+" "+r.URL.Path == contract.RouteComplete {
						http.Error(w, "wait for worker restart", http.StatusServiceUnavailable)
						return
					}
					if replaying.Load() && r.Method+" "+r.URL.Path == contract.RouteCheckpoint {
						replayedSaves.Add(1)
					}
					if hash := blob.Load(); hash != nil && r.Method == http.MethodGet &&
						strings.HasPrefix(r.URL.Path, "/api/files/blobs/"+*hash) {
						downloads.Add(1)
					}
					next.ServeHTTP(w, r)
				})
			})
			s, _ := l.counter("save-and-resume", 6)
			s.Advanced = &contract.Advanced{Pin: &contract.Pin{Host: "fake-1", Reason: "exercise resume on the writer"}}
			j := l.submit(s)
			l.eventually("third save is accepted", l.saved(j.ID, 3))
			j = l.job(j.ID)
			var paused contract.Job
			if err := l.c.Call(l.ctx, http.MethodPost, client.JobPath(j.ID, "/pause"),
				contract.PauseJobRequest{Yield: true, Reason: "check resume", Project: s.Project, IfAttempt: &j.Attempt}, &paused); err != nil {
				t.Fatal(err)
			}
			root := l.workers["fake-1"].node
			if blockResult.Load() {
				l.eventually("fourth save accepted", l.saved(j.ID, 4))
				cp := l.job(j.ID).ResumeFiles
				cache := filepath.Join(root.CacheRoot, "inputs", contract.FileKey(cp.Files["generation-4/state.json"]))
				l.eventually("save moved before result delivery", func() bool {
					_, err := os.Stat(cache)
					return err == nil
				})
				source := filepath.Join(root.StateRoot, "attempts", j.ID+"-1", "checkpoint", "generation-4", "state.json")
				if _, err := os.Stat(source); !os.IsNotExist(err) {
					t.Fatalf("the first attempt still has the moved file: %v", err)
				}
				l.stopWorker("fake-1")
				replaying.Store(true)
				blockResult.Store(false)
				l.startWorker("fake-1")
			}
			l.eventually("paused after final save", func() bool {
				paused = l.job(j.ID)
				return paused.State == contract.StatePaused && paused.ResumeFiles != nil && paused.ResumeFiles.Generation == 4
			})
			ref := paused.ResumeFiles.Files["generation-4/state.json"]
			cache := filepath.Join(root.CacheRoot, "inputs", contract.FileKey(ref))
			l.eventually("original attempt released", func() bool {
				_, err := os.Stat(filepath.Join(root.StateRoot, "attempts", j.ID+"-1"))
				return os.IsNotExist(err)
			})
			if data, err := os.ReadFile(cache); err != nil || string(data) != `{"step": 4}` {
				t.Fatalf("cached final checkpoint = %q, err = %v", data, err)
			}
			if got := replayedSaves.Load(); got != 0 {
				t.Fatalf("worker replayed %d checkpoint publications after recovering its result", got)
			}
			replaying.Store(false)
			damaged := name == "damaged"
			if damaged {
				if err := os.WriteFile(cache+".damaged", []byte(`{"step": 9}`), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(cache+".damaged", cache); err != nil {
					t.Fatal(err)
				}
			}
			blob.Store(&ref.SHA256)
			var resumed contract.Job
			if err := l.c.Call(l.ctx, http.MethodPost, client.JobPath(j.ID, "/resume"),
				contract.ResumeJobRequest{IfRevision: paused.PauseRevision}, &resumed); err != nil {
				t.Fatal(err)
			}
			l.finishes(j.ID)
			if got := l.job(j.ID); got.State != contract.StateSucceeded || got.Starts != 2 || l.result(got) != "6" {
				t.Fatalf("resume finished in state %s after %d starts", got.State, got.Starts)
			}
			if got := downloads.Load(); damaged != (got > 0) {
				t.Fatalf("damaged cache = %t, checkpoint downloads = %d", damaged, got)
			}
			t.Logf("checkpoint download requests = %d", downloads.Load())
		})
	}
}

func TestWorkerRefusesSameSizeDamagedCheckpoint(t *testing.T) {
	t.Parallel()
	l := newLive(t)
	s, _ := l.counter("damaged-save", 6)
	// Leave the accepted save alone when the first process is told to move.
	s.Run.Command[3] = strings.Replace(helperJob, "\n    step += 1", "\n    if stop:\n        sys.exit(143)\n    step += 1", 1)
	j := l.submit(s)
	l.eventually("third save is accepted", l.saved(j.ID, 3))
	j = l.job(j.ID)
	if j.ResumeFiles.Generation != 3 || len(j.ResumeFiles.Files) != 1 {
		t.Fatalf("unexpected accepted save: %+v", j.ResumeFiles)
	}
	for _, ref := range j.ResumeFiles.Files {
		path := filepath.Join(l.root, "queue", "blobs", ref.SHA256[:2], ref.SHA256)
		original, err := os.ReadFile(path)
		if err != nil || string(original) != `{"step": 3}` {
			t.Fatalf("original checkpoint: %q, %v", original, err)
		}
		// Keep valid application data and the exact length. Only digest
		// verification can tell the changed checkpoint from a real one.
		corrupt := bytes.Replace(original, []byte("3"), []byte("9"), 1)
		if err := os.WriteFile(path+".changed", corrupt, 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".changed", path); err != nil {
			t.Fatal(err)
		}
	}
	var state contract.HostState
	if err := l.c.Call(l.ctx, http.MethodPost, "/api/hosts/"+j.Machine+"/maintenance",
		contract.HostOff{Machine: j.Machine, Off: true, Stop: true, Reason: "service"}, &state); err != nil {
		t.Fatal(err)
	}
	l.finishes(j.ID)
	got := l.job(j.ID)
	if got.State != contract.StateFailed || got.Starts != 1 || got.Attempt != 2 || got.DiagnosticCode != "checkpoint_floor_missing" || len(got.OutputRefs) != 0 {
		t.Fatalf("damaged save: %s attempt %d, %d starts, diagnostic %q, outputs %v", got.State, got.Attempt, got.Starts, got.DiagnosticCode, got.OutputRefs)
	}
}
