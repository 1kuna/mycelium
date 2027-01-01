//go:build darwin || linux

package dev

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/cli"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/probe"
)

func TestWorkerFinalCheckpointWithColdPart(t *testing.T) {
	modes := []string{"reuse", "corrupt", "capacity", "outage", "local offline", "slow upload", "second copy", "silent queue", "publish retry",
		"restart after 1s save", "restart after 40ms save", "unavailable after 40ms save", "result headroom"}
	legacy := os.Getenv("MYCE_CHECKPOINT_LEGACY_TEST")
	if legacy != "" {
		modes = append(modes, "legacy worker")
	}
	for _, mode := range modes {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := testhost.Context(t)
			defer cancel()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			wait := func(what string, ready func() bool) {
				t.Helper()
				for !ready() {
					select {
					case <-ctx.Done():
						t.Fatalf("waiting for %s: %v", what, ctx.Err())
					case <-time.After(50 * time.Millisecond):
					}
				}
			}
			root, worker := t.TempDir(), disposableWorkerDir(t)
			coldRoot := t.TempDir()
			share, offline := filepath.Join(coldRoot, "share"), filepath.Join(coldRoot, "offline")
			must(os.Mkdir(share, 0700))
			const partSize = 12 << 10
			total := uint64(200 << 30)
			if mode == "result headroom" {
				total = 512 << 30
			}
			floor := files.Floor(total)
			previous, payload := "previous", strings.Repeat("x", partSize)
			fileRef := func(data string) contract.FileRef {
				return contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), SizeBytes: int64(len(data))}
			}
			ref := fileRef(payload)
			var free atomic.Uint64
			free.Store(150 << 30)
			queueClock, clock, coldClock := &Clock{}, &Clock{}, &Clock{}
			opts := api.Options{Token: "test"}
			n, err := NewQueue(QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: queueClock, API: opts})
			must(err)
			closeQueue := sync.OnceValue(n.Close)
			defer closeQueue()
			exited := func(ctx context.Context) bool {
				view, err := n.Queue.View(ctx)
				if err != nil {
					return false
				}
				for _, machine := range view.Machines {
					for _, running := range machine.Running {
						if running.Exited {
							return true
						}
					}
				}
				return false
			}
			files.WithDiskUsage(func(string) (uint64, uint64, error) { return free.Load(), total, nil })(n.store)
			cold := n.store.WithColdTier(share, "", 1, n.Queue, coldClock, nil)
			if mode != "local offline" && mode != "result headroom" {
				must(n.Blobs.Put(ctx, strings.NewReader(payload), ref))
				coldCtx, stopCold := context.WithCancel(ctx)
				coldDone := make(chan struct{})
				go func() { defer close(coldDone); cold.Run(coldCtx, func() bool { return false }) }()
				defer func() { stopCold(); <-coldDone }()
				wait("the second copy", func() bool {
					counts := cold.Health().Counts
					return counts != nil && counts.Files == 1 && counts.OneCopy == 0
				})
				coldClock.Advance(time.Hour)
				wait("demotion", func() bool {
					counts := cold.Health().Counts
					return counts != nil && counts.NASOnly == 1
				})
				stopCold()
				<-coldDone
			}

			blob := filepath.Join("blobs", ref.SHA256[:2], ref.SHA256)
			if mode == "corrupt" {
				must(os.WriteFile(filepath.Join(share, blob), []byte(strings.Repeat("y", partSize)), 0600))
			}
			var saveSeconds float64
			switch mode {
			case "restart after 1s save":
				saveSeconds = 1
			case "restart after 40ms save", "unavailable after 40ms save":
				saveSeconds = 0.04
			}
			marker := func(gen int, data string) string {
				p, err := json.Marshal(map[string]any{"protocol": contract.CheckpointProtocolFiles, "myce_checkpoint": map[string]any{
					"generation": gen, "save_seconds": saveSeconds,
					"files": contract.FileManifest{fmt.Sprintf("generation-%d/state", gen): fileRef(data)}}})
				must(err)
				return string(p)
			}
			finalMarker := fileRef(marker(2, payload))
			var restarting atomic.Bool
			var missedUploads, capacityRefusals atomic.Int32
			var final, silent atomic.Bool
			var attempts, uploads atomic.Int32
			var answered, unanswered atomic.Int32
			retryPublish := make(chan struct{})
			var detached sync.Once
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if restarting.Load() {
					switch {
					case mode == "unavailable after 40ms save" && r.Method == http.MethodPost && r.URL.Path == contract.RouteUploads:
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusServiceUnavailable)
						_ = json.NewEncoder(w).Encode(contract.APIError{Code: contract.CodeFileStoreUnavailable, Message: "backing volume unavailable"})
						missedUploads.Add(1)
						return
					case r.Method == http.MethodHead && strings.HasSuffix(r.URL.Path, "/"+finalMarker.SHA256):
						if mode != "unavailable after 40ms save" {
							missedUploads.Add(1)
							w.WriteHeader(http.StatusServiceUnavailable)
							return
						}
					case mode != "unavailable after 40ms save" && missedUploads.Load() > 0 &&
						(r.Method+" "+r.URL.Path == contract.RouteCheckin || r.URL.Path == "/api/ping"):
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
				}
				if mode == "capacity" && r.Method == http.MethodPost && r.URL.Path == contract.RouteUploads {
					rec := httptest.NewRecorder()
					n.Handler.ServeHTTP(rec, r)
					for key, values := range rec.Header() {
						w.Header()[key] = values
					}
					w.WriteHeader(rec.Code)
					_, _ = w.Write(rec.Body.Bytes())
					if rec.Code == http.StatusInsufficientStorage {
						capacityRefusals.Add(1)
					}
					return
				}
				switch r.Method + " " + r.URL.Path {
				case contract.RouteComplete:
					silent.Store(false)
				case contract.RouteCheckin, "GET /api/ping":
					if silent.Load() {
						w.WriteHeader(http.StatusServiceUnavailable)
						if r.Method+" "+r.URL.Path == contract.RouteCheckin {
							unanswered.Add(1)
						}
						return
					}
				}
				if final.Load() && r.Method+" "+r.URL.Path == contract.RouteCheckpoint {
					if (mode == "silent queue" || mode == "publish retry" || mode == "second copy") && !exited(r.Context()) {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					attempt := attempts.Add(1)
					if mode == "publish retry" && attempt == 1 {
						_, _ = io.Copy(io.Discard, r.Body)
						select {
						case <-retryPublish:
							w.WriteHeader(http.StatusServiceUnavailable)
						case <-r.Context().Done():
						case <-ctx.Done():
						}
						return
					}
					if mode == "silent queue" {
						silent.Store(true)
						_, _ = io.Copy(io.Discard, r.Body)
						select {
						case <-r.Context().Done():
						case <-ctx.Done():
						}
						return
					}
					if mode == "outage" {
						detached.Do(func() {
							if err := os.Rename(share, offline); err != nil {
								t.Error(err)
							}
						})
					}
				}
				if final.Load() && r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/"+ref.SHA256) {
					uploads.Add(1)
				}
				n.Handler.ServeHTTP(w, r)
				if r.Method+" "+r.URL.Path == contract.RouteCheckin {
					answered.Add(1)
				}
			}))
			defer srv.Close()
			c, err := client.New(client.Config{Queue: srv.URL, Token: opts.Token})
			must(err)
			done := make(chan error, 2)
			go func() { done <- n.Run(ctx) }()
			node := contract.NodeConfig{Host: workerName(0), Roles: []string{"worker"}, Queue: srv.URL, Role: "node",
				StateRoot: filepath.Join(worker, "state"), CacheRoot: filepath.Join(worker, "cache")}
			var uploadHTTP *http.Client
			if mode == "slow upload" {
				uploadHTTP = &http.Client{Transport: slowCheckpointUpload{digest: ref.SHA256}}
			}
			cfgJSON, err := json.Marshal(node)
			must(err)
			go func() {
				if mode == "legacy worker" {
					cmd := exec.CommandContext(ctx, legacy, "-test.run=^TestCheckpointLegacyWorker$")
					cmd.Env = append(os.Environ(), "MYCE_CHECKPOINT_TEST_NODE="+string(cfgJSON))
					cmd.Cancel = func() error { return cmd.Process.Signal(os.Interrupt) }
					out, err := cmd.CombinedOutput()
					if err != nil {
						err = fmt.Errorf("legacy worker: %w: %s", err, out)
					}
					done <- err
					return
				}
				done <- RunWorker(ctx, WorkerConfig{Node: node, API: c, Transfer: files.NewTransfer(srv.URL, opts.Token, uploadHTTP),
					Prober: probe.Fake(4, 16, nil), Clock: clock, Version: Version, disposable: true})
			}()
			stop := sync.OnceFunc(func() {
				cancel()
				for range 2 {
					if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
						t.Error(err)
					}
				}
			})
			defer stop()

			want := int64(2)
			if mode == "capacity" || mode == "silent queue" {
				want = 1
			}
			runningSave := ""
			if mode == "capacity" {
				free.Store(floor + 10<<10)
				runningSave = `while [ ! -f .myce-accepted.json ]; do sleep 0.1; done
save`
			}
			command := fmt.Sprintf(`
set -eu
cd "$MYCE_CHECKPOINT_DIR"
if [ -f generation-1/state ] || [ -f generation-2/state ]; then
  test -f generation-%d/state
  exit
fi
save() {
  mkdir -p generation-2
  head -c %d /dev/zero | tr '\000' x > generation-2/state
  printf '%%s' '%s' > generation.tmp
  mv generation.tmp generation.json
}
trap 'save; exit 0' TERM
mkdir -p generation-1
printf '%%s' '%s' > generation-1/state
printf '%%s' '%s' > generation.tmp
mv generation.tmp generation.json
%s
while true; do sleep 1; done
`, want, partSize, marker(2, payload), previous, marker(1, previous), runningSave)
			job, err := c.Submit(ctx, contract.Spec{Name: "checkpoint worker", Project: "test", Run: contract.RunSpec{Command: []string{"sh", "-c", command}},
				Resumable: true, CheckpointPolicy: "local_files"}, "")
			must(err)
			readJob := func() contract.Job {
				t.Helper()
				job, err := c.Job(ctx, job.ID, "")
				must(err)
				return job
			}
			wait("the first accepted generation", func() bool {
				job = readJob()
				return job.State == contract.StateRunning && job.Progress == 1
			})
			if mode == "capacity" {
				// After two replies the running publisher has seen a refusal
				// and started the warning timer. Advance only the worker.
				wait("running refusals", func() bool { return capacityRefusals.Load() >= 2 })
				clock.Advance(time.Minute + time.Second)
				wait("the running checkpoint warning", func() bool {
					job = readJob()
					return job.State == contract.StateRunning && strings.Contains(job.CheckpointWarning, "above the disk floor") &&
						strings.Contains(job.CheckpointWarning, "Last accepted checkpoint was")
				})
				var status, notices bytes.Buffer
				connection := []string{"--queue", srv.URL, "--token", opts.Token, "--joining-file", ""}
				if code := cli.Main(append([]string{"status", job.ID}, connection...), strings.NewReader(""), &status, &notices); code != 0 ||
					!strings.Contains(status.String(), "above the disk floor") {
					t.Fatalf("status exit %d: %s %s", code, &status, &notices)
				}
				notices.Reset()
				if code := cli.Main(append([]string{"wait", job.ID, "--timeout", "1s"}, connection...), strings.NewReader(""), io.Discard, &notices); code != 3 ||
					strings.Count(notices.String(), "above the disk floor") != 1 {
					t.Fatalf("wait exit %d: %s", code, &notices)
				}
			}
			if mode == "local offline" {
				must(os.Rename(share, offline))
			}
			var output contract.Job
			if mode == "result headroom" {
				free.Store(floor + 8<<20)
				path := filepath.Join(t.TempDir(), "input")
				must(os.WriteFile(path, []byte("new input"), 0600))
				_, err := c.PutPath(ctx, path)
				var api *contract.APIError
				if !errors.As(err, &api) || api.Status != http.StatusInsufficientStorage {
					t.Fatalf("new input below the cleanup target: %v", err)
				}
				output, err = c.Submit(ctx, contract.Spec{
					Name: "output below cleanup target", Project: "test",
					Run:     contract.RunSpec{Command: []string{"sh", "-c", "printf finished > result"}},
					Outputs: map[string]string{"result": "result"},
				}, "")
				must(err)
			}
			var finishCopies func()
			if mode == "second copy" {
				n.store.RequireSecondCopies()
			}
			start := time.Now()
			final.Store(true)
			restarting.Store(saveSeconds > 0)
			_, err = n.Queue.Pause(ctx, job.ID, contract.PauseJobRequest{
				Reason: "exercise a planned final save", Project: "test", Yield: true, IfAttempt: &job.Attempt,
			})
			must(err)
			if saveSeconds > 0 {
				// After two replies the worker has processed one failure.
				wait("the interrupted final upload", func() bool { return missedUploads.Load() >= 2 })
				clock.Advance(30 * time.Second)
				restarting.Store(false)
			}
			if mode == "capacity" {
				wait("the exited worker report", func() bool { return exited(ctx) })
				before := capacityRefusals.Load()
				wait("final upload refusals", func() bool { return capacityRefusals.Load() >= before+2 })
				clock.Advance(contract.FirstSaveGrace + time.Second)
			}
			if mode == "silent queue" {
				// Drain any check-in already in flight when silence began.
				wait("the unanswered check-ins", func() bool { return unanswered.Load() >= 2 })
				clock.Advance(contract.FirstSaveGrace + time.Second)
			}
			if mode == "publish retry" {
				wait("the first final publication", func() bool { return attempts.Load() == 1 })
				for range 2 {
					before := answered.Load()
					clock.Advance(8 * time.Minute)
					wait("answered check-ins during publication", func() bool { return answered.Load() >= before+2 })
				}
				close(retryPublish)
			}
			if mode == "second copy" {
				wait("the first final publication", func() bool { return attempts.Load() > 0 })
				before := answered.Load()
				clock.Advance(12 * time.Second)
				wait("answered check-ins while the copy is held", func() bool { return answered.Load() >= before+2 })
				if held := readJob(); held.Progress != 1 || held.ReleaseConfirmed {
					t.Fatalf("without its second copy, the job reached generation %d (released: %t)", held.Progress, held.ReleaseConfirmed)
				}
				copyCtx, stopCopies := context.WithCancel(ctx)
				copyDone := make(chan struct{})
				go func() { defer close(copyDone); cold.Run(copyCtx, func() bool { return false }) }()
				finishCopies = func() { stopCopies(); <-copyDone }
				defer finishCopies()
			}
			wait("the paused attempt to release", func() bool {
				job = readJob()
				return job.State == contract.StatePaused && job.ReleaseConfirmed
			})
			if job.Progress != want || mode != "capacity" && attempts.Load() == 0 {
				t.Fatalf("paused with generation %d after %d final publications, want %d", job.Progress, attempts.Load(), want)
			}
			if mode == "result headroom" {
				wait("the finished result", func() bool {
					output, err = c.Job(ctx, output.ID, "")
					must(err)
					return output.State.Terminal()
				})
				result := output.OutputRefs["result"]
				if output.State != contract.StateSucceeded || !result.SameBytes(fileRef("finished")) {
					t.Fatalf("finished output: %s, %v, %v", output.State, result, output.ExecutionCause)
				}
				must(c.Get(ctx, result, filepath.Join(t.TempDir(), "result")))
				must(c.Get(ctx, ref, filepath.Join(t.TempDir(), "final-save")))
			}
			if mode == "publish retry" && attempts.Load() < 2 {
				t.Fatal("the final checkpoint was accepted without retrying publication")
			}
			if mode == "capacity" {
				if _, err := os.Stat(filepath.Join(root, blob)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("the part should still be NAS-only: %v", err)
				}
				if job.ExecutionCause == nil || !strings.Contains(job.ExecutionCause.Reason, "above the disk floor") {
					t.Fatalf("paused job should explain the capacity refusal: %+v", job.ExecutionCause)
				}
			}
			if mode == "slow upload" && time.Since(start) < 4*time.Second {
				t.Fatal("the test did not exercise the delayed save")
			}
			if mode == "second copy" {
				finishCopies()
				markerRef := fileRef(marker(2, payload))
				_, err := os.Stat(filepath.Join(share, "blobs", markerRef.SHA256[:2], markerRef.SHA256))
				must(err)
			}
			if mode != "outage" && mode != "local offline" {
				must(os.Rename(share, offline))
			}
			if mode == "legacy worker" {
				if attempts.Load() < 2 || uploads.Load() == 0 {
					t.Fatalf("legacy worker made %d final publications and %d part uploads", attempts.Load(), uploads.Load())
				}
				markerRef := fileRef(marker(2, payload))
				stop()
				must(closeQueue())
				cmd := exec.CommandContext(t.Context(), legacy, "-test.run=^TestCheckpointLegacyQueue$", "-test.v")
				cmd.Env = append(os.Environ(), "MYCE_CHECKPOINT_TEST_DB="+filepath.Join(root, "queue.db"),
					"MYCE_CHECKPOINT_TEST_NAS="+share, "MYCE_CHECKPOINT_TEST_JOB="+job.ID,
					fmt.Sprintf("MYCE_CHECKPOINT_TEST_MARKER=%s/%d", markerRef.SHA256, markerRef.SizeBytes))
				out, err := cmd.CombinedOutput()
				if err != nil {
					t.Fatalf("rollback read: %v: %s", err, out)
				}
				t.Logf("legacy worker published %d times and resent the part in %d PATCH requests", attempts.Load(), uploads.Load())
				t.Log(string(out))
				return
			}
			_, err = n.Queue.Resume(ctx, job.ID, contract.ResumeJobRequest{IfRevision: job.PauseRevision})
			must(err)
			wait("the resumed command to finish", func() bool {
				job = readJob()
				return job.State.Terminal()
			})
			if job.State != contract.StateSucceeded {
				t.Fatalf("job resumed from generation %d and ended %s: %+v", job.Progress, job.State, job.Reason)
			}
			t.Logf("worker released after %d final publications and ran from generation %d with NAS offline", attempts.Load(), want)
		})
	}
}

// slowCheckpointUpload forces raw PATCH bodies and pulls the test part in
// small pieces for longer than the final publication's idle allowance.
type slowCheckpointUpload struct{ digest string }

func (s slowCheckpointUpload) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodPatch && strings.HasSuffix(r.URL.Path, "/"+s.digest) {
		r = r.Clone(r.Context())
		r.Body = slowCheckpointBody{ReadCloser: r.Body, ctx: r.Context()}
	}
	response, err := http.DefaultTransport.RoundTrip(r)
	if err == nil && r.Method == http.MethodPost {
		response.Header.Del("X-Myce-Accept-Encoding")
	}
	return response, err
}

type slowCheckpointBody struct {
	io.ReadCloser
	ctx context.Context
}

func (s slowCheckpointBody) Read(b []byte) (int, error) {
	select {
	case <-s.ctx.Done():
		return 0, s.ctx.Err()
	case <-time.After(200 * time.Millisecond):
		return s.ReadCloser.Read(b[:min(len(b), 512)])
	}
}
