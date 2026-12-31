//go:build darwin || linux

package dev

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/probe"
)

func TestWorkerFinalCheckpointWithColdPart(t *testing.T) {
	for _, mode := range []string{"reuse", "corrupt", "capacity", "outage", "local offline", "slow upload"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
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
			const total, partSize = 200 << 30, 12 << 10
			floor := files.Floor(total)
			previous, payload := "previous", strings.Repeat("x", partSize)
			fileRef := func(data string) contract.FileRef {
				return contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), SizeBytes: int64(len(data))}
			}
			ref := fileRef(payload)
			var free atomic.Uint64
			free.Store(150 << 30)
			clock, coldClock := &Clock{}, &Clock{}
			opts := api.Options{Token: "test"}
			n, err := NewQueue(QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: clock, API: opts})
			must(err)
			defer n.Close()
			files.WithDiskUsage(func(string) (uint64, uint64, error) { return free.Load(), total, nil })(n.store)
			cold := n.store.WithColdTier(share, "", 1, n.Queue, coldClock, nil)
			if mode != "slow upload" && mode != "local offline" {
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
			var final atomic.Bool
			var attempts atomic.Int32
			var detached sync.Once
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if final.Load() && r.Method+" "+r.URL.Path == contract.RouteCheckpoint {
					attempts.Add(1)
					if mode == "outage" {
						detached.Do(func() {
							if err := os.Rename(share, offline); err != nil {
								t.Error(err)
							}
						})
					}
				}
				n.Handler.ServeHTTP(w, r)
			}))
			defer srv.Close()
			c, err := client.New(client.Config{Queue: srv.URL, Token: opts.Token})
			must(err)
			done := make(chan error, 2)
			go func() { done <- n.Run(ctx) }()
			node := contract.NodeConfig{Host: workerName(0), Roles: []string{"worker"}, Queue: srv.URL, Role: "node",
				StateRoot: filepath.Join(worker, "state"), CacheRoot: filepath.Join(worker, "cache")}
			var uploadHTTP *http.Client
			grace := "8s"
			if mode == "slow upload" {
				grace = "2s"
				uploadHTTP = &http.Client{Transport: slowCheckpointUpload{digest: ref.SHA256}}
			}
			go func() {
				done <- RunWorker(ctx, WorkerConfig{Node: node, API: c, Transfer: files.NewTransfer(srv.URL, opts.Token, uploadHTTP),
					Prober: probe.Fake(4, 16, nil), Clock: clock, Version: Version, disposable: true})
			}()
			defer func() {
				cancel()
				for range 2 {
					if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
						t.Error(err)
					}
				}
			}()

			marker := func(gen int, data string) string {
				p, err := json.Marshal(map[string]any{"protocol": contract.CheckpointProtocolFiles, "myce_checkpoint": map[string]any{
					"generation": gen, "files": contract.FileManifest{fmt.Sprintf("generation-%d/state", gen): fileRef(data)}}})
				must(err)
				return string(p)
			}
			want := int64(2)
			if mode == "outage" || mode == "capacity" {
				want = 1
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
  exit 0
}
trap save TERM
mkdir -p generation-1
printf '%%s' '%s' > generation-1/state
printf '%%s' '%s' > generation.tmp
mv generation.tmp generation.json
while true; do sleep 1; done
`, want, partSize, marker(2, payload), previous, marker(1, previous))
			job, err := c.Submit(ctx, contract.Spec{Name: "checkpoint worker", Project: "test", Run: contract.RunSpec{Command: []string{"sh", "-c", command}},
				Resumable: true, CheckpointPolicy: "local_files", CheckpointGrace: grace}, "")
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
			if want == 1 {
				free.Store(floor + 10<<10)
			}
			if mode == "local offline" {
				must(os.Rename(share, offline))
			}
			start := time.Now()
			final.Store(true)
			_, err = n.Queue.Pause(ctx, job.ID, contract.PauseJobRequest{
				Reason: "exercise a planned final save", Project: "test", Yield: true, IfAttempt: &job.Attempt,
			})
			must(err)
			wait("the paused attempt to release", func() bool {
				job = readJob()
				return job.State == contract.StatePaused && job.ReleaseConfirmed
			})
			if job.Progress != want || attempts.Load() == 0 {
				t.Fatalf("paused with generation %d after %d final publications, want %d", job.Progress, attempts.Load(), want)
			}
			if mode == "corrupt" && attempts.Load() < 2 {
				t.Fatal("the worker never retried its final publication")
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
				t.Fatal("the upload did not outlast the idle timeout")
			}
			if mode != "outage" && mode != "local offline" {
				must(os.Rename(share, offline))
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
