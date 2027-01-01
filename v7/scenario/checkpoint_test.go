package scenario

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/cli"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/dev"
)

func TestWorkerResumesItsFinalCheckpoint(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("checkpoint moves require a confined Unix rename")
	}
	t.Parallel()
	for _, name := range []string{"intact", "damaged", "restart before Complete", "restart before Complete reply"} {
		t.Run(name, func(t *testing.T) {
			var blob atomic.Pointer[string]
			var downloads atomic.Int64
			var blockResult, replaying atomic.Bool
			var replayedSaves atomic.Int64
			loseReply := name == "restart before Complete reply"
			restart := name == "restart before Complete" || loseReply
			var commitMu sync.Mutex
			var committed atomic.Bool
			blockResult.Store(restart)
			l := newLive(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if loseReply && r.Method+" "+r.URL.Path == contract.RouteCheckin {
						commitMu.Lock()
						defer commitMu.Unlock()
						if committed.Load() && blockResult.Load() {
							http.Error(w, "wait for worker restart", http.StatusServiceUnavailable)
							return
						}
					}
					if blockResult.Load() && r.Method+" "+r.URL.Path == contract.RouteComplete {
						if loseReply {
							// Commit the result before stopping the worker. Neither
							// the reply nor a check-in may confirm it to this session.
							commitMu.Lock()
							rec := httptest.NewRecorder()
							next.ServeHTTP(rec, r)
							ok := rec.Code == http.StatusOK || rec.Code == http.StatusNoContent
							committed.Store(ok)
							commitMu.Unlock()
							if ok {
								<-r.Context().Done()
							} else {
								t.Errorf("Complete returned HTTP %d: %s", rec.Code, rec.Body)
								w.WriteHeader(rec.Code)
							}
							return
						}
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
				if loseReply {
					l.eventually("first session's Complete committed", committed.Load)
					if got := l.job(j.ID); got.ReleasedAttempts[1] != "fake-1" {
						t.Fatalf("the first attempt has no queue release: %v", got.ReleasedAttempts)
					}
				}
				l.stopWorker("fake-1")
				replaying.Store(true)
				blockResult.Store(false)
				l.startWorker("fake-1")
				l.awaitBound("fake-1")
			}
			l.eventually("paused after final save", func() bool {
				paused = l.job(j.ID)
				return paused.State == contract.StatePaused && paused.ResumeFiles != nil && paused.ResumeFiles.Generation == 4
			})
			if paused.Starts != 1 || paused.ReleasedAttempts[1] != "fake-1" {
				t.Fatalf("after pausing: %d starts, released attempts %v", paused.Starts, paused.ReleasedAttempts)
			}
			ref := paused.ResumeFiles.Files["generation-4/state.json"]
			cache := filepath.Join(root.CacheRoot, "inputs", contract.FileKey(ref))
			// A restarted worker can leave the released folder for disk maintenance.
			if !restart {
				l.eventually("original attempt folder removed", func() bool {
					_, err := os.Stat(filepath.Join(root.StateRoot, "attempts", j.ID+"-1"))
					return os.IsNotExist(err)
				})
			}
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

// The command writes a second save after one file of the first has reached
// storage. In one case it exits immediately. In the other it keeps running
// while the publisher moves on to the second generation.
func TestCheckpointAtExit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name  string
		exits bool
	}{
		{"exit interrupts upload", true},
		{"normal replacement", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			digests := map[string]bool{
				fmt.Sprintf("/api/files/blobs/%x", sha256.Sum256([]byte("abcd"))): true,
				fmt.Sprintf("/api/files/blobs/%x", sha256.Sum256([]byte("efgh"))): true,
			}
			var first atomic.Pointer[string]
			blocked := make(chan struct{})
			markBlocked := sync.OnceFunc(func() { close(blocked) })
			l := newLiveConfigured(t, nil, dev.QueueConfig{NotifyAllow: []string{"127.0.0.0/8"}}, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodHead && digests[r.URL.Path] {
						path := r.URL.Path
						first.CompareAndSwap(nil, &path)
						if path != *first.Load() {
							markBlocked()
							if tc.exits {
								<-r.Context().Done()
							} else {
								http.Error(w, "test refuses the second blob of generation 1", http.StatusForbidden)
							}
							return
						}
					}
					next.ServeHTTP(w, r)
				})
			})
			events := make(chan map[string]any, 1)
			receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var event map[string]any
				if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
					t.Error(err)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				events <- event
			}))
			t.Cleanup(receiver.Close)
			if err := l.node.Queue.SetReceiver(l.ctx, "proj", "agent", contract.Receiver{URL: receiver.URL}); err != nil {
				t.Fatal(err)
			}

			spec, gate := l.counter("checkpoint-at-exit", 0)
			spec.Run.Command[3] = checkpointAtExitJob
			if tc.exits {
				spec.Run.Env["EXIT_AFTER_SAVE"] = "1"
			}
			job, err := l.c.Submit(l.ctx, spec, "agent")
			if err != nil {
				t.Fatal(err)
			}
			select {
			case <-blocked:
			case <-time.After(30 * time.Second):
				t.Fatal("generation 1 never reached its second upload")
			}
			if err := os.WriteFile(gate, nil, 0600); err != nil {
				t.Fatal(err)
			}
			if !tc.exits {
				l.eventually("generation 2 is accepted while the command still runs", l.saved(job.ID, 2))
				if err := os.WriteFile(gate+".finish", nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			l.finishes(job.ID)
			job = l.job(job.ID)
			if job.State != contract.StateSucceeded || job.ExitCode == nil || *job.ExitCode != 0 ||
				job.ResumeFiles == nil || job.ResumeFiles.Generation != 2 {
				t.Fatalf("expected success with generation 2, got %s, exit %v, checkpoint %+v", job.State, job.ExitCode, job.ResumeFiles)
			}
			event := nextCompletion(t, events)
			message, err := json.Marshal(event)
			if err != nil {
				t.Fatal(err)
			}
			runCLI := func(command string, extra ...string) string {
				t.Helper()
				var stdout, stderr bytes.Buffer
				args := append([]string{command, "--queue", l.srv.URL, "--token", "live-token", job.ID}, extra...)
				if code := cli.Main(args, strings.NewReader(""), &stdout, &stderr); code != 0 {
					t.Fatalf("myce %s returned %d: %s", command, code, stderr.String())
				}
				return stdout.String()
			}
			status := runCLI("status")
			raw := runCLI("status", "--json")
			log := runCLI("logs")
			t.Logf("status: %scompletion: %s\nlog: %s", status, message, log)
			want := "Save 1 was not kept. The job ended before its upload finished (1 of 2 files, 4 B of 8 B confirmed stored). Save 2 was kept."
			for name, output := range map[string]string{"status": status, "status JSON": raw, "completion": string(message), "log": log} {
				if tc.exits && !strings.Contains(output, want) {
					t.Errorf("%s missing notice: %s", name, output)
				}
				if !tc.exits && (strings.Contains(output, "confirmed stored") || strings.Contains(output, "checkpoint_notices")) {
					t.Errorf("%s reported normal replacement: %s", name, output)
				}
			}
		})
	}
}

const checkpointAtExitJob = `
import importlib.util, os, sys, time
from pathlib import Path
spec = importlib.util.spec_from_file_location("checkpoint", sys.argv[1])
cp = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cp)
checkpoint = cp.Checkpoint()

def wait(path):
    deadline = time.monotonic() + 45
    while not path.exists():
        if time.monotonic() >= deadline:
            raise RuntimeError("test did not release command")
        time.sleep(0.02)

gate = Path(os.environ["PIDFILE"])
with checkpoint.save_files(expected_bytes=8) as folder:
    (folder / "a").write_bytes(b"abcd")
    (folder / "b").write_bytes(b"efgh")
wait(gate)
with checkpoint.save_files(expected_bytes=6) as folder:
    (folder / "done").write_bytes(b"result")
if not os.environ.get("EXIT_AFTER_SAVE"):
    wait(Path(str(gate) + ".finish"))
Path("result.txt").write_text("done")
`
