package myce

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// While the queue is too slow to take a save before the next ones land, the
// job keeps saving without waiting, its folder keeps only the save in flight
// and the newest, and the save in flight still publishes even though newer
// markers replaced generation.json during its upload.
func TestDevSlowCheckpointUploadKeepsSavesBoundedAndPublishes(t *testing.T) {
	root := t.TempDir()
	var stalled atomic.Bool
	var committedMu sync.Mutex
	var committed []int64 // Generations the queue accepted, in order.
	reached := make(chan struct{})
	release := make(chan struct{})
	reachedOnce, releaseOnce := sync.OnceFunc(func() { close(reached) }), sync.OnceFunc(func() { close(release) })
	defer releaseOnce()
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"),
		Checkpoints: filepath.Join(root, "checkpoints"), FileStore: filepath.Join(root, "file-store"),
		Token: "dev-fixture", GPU: "fake", MemoryGB: 8, Workers: 1, Interval: 50 * time.Millisecond,
		EnvironmentCacheLimit: 1 << 30,
		configureWorker: func(w *Worker) {
			w.Client.HTTP = &http.Client{Transport: clientTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.Method == http.MethodPatch && strings.HasPrefix(r.URL.Path, "/api/files/uploads/") && stalled.CompareAndSwap(false, true) {
					reachedOnce()
					select {
					case <-release:
					case <-r.Context().Done():
						return nil, r.Context().Err()
					}
				}
				if r.Method != http.MethodPost || r.URL.Path != "/api/files/checkpoint" {
					return http.DefaultTransport.RoundTrip(r)
				}
				body, err := io.ReadAll(r.Body)
				if err != nil {
					return nil, err
				}
				r.Body = io.NopCloser(bytes.NewReader(body))
				resp, err := http.DefaultTransport.RoundTrip(r)
				var p checkpointPublication
				if err == nil && resp.StatusCode < 300 && json.Unmarshal(body, &p) == nil {
					committedMu.Lock()
					committed = append(committed, p.Checkpoint.Generation)
					committedMu.Unlock()
				}
				return resp, err
			})}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		releaseOnce()
		_ = os.WriteFile(filepath.Join(root, "more"), nil, 0600)
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	if err = d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	pythonPath, err := filepath.Abs("../../clients/python/src")
	if err != nil {
		t.Fatal(err)
	}
	s := spec("experiment")
	s.Advanced = &Advanced{Resumable: true, CheckpointPolicy: "local_files"}
	s.Needs.MemoryGB = 1
	s.Run.Env = map[string]string{"PYTHONPATH": pythonPath, "PYTHONDONTWRITEBYTECODE": "1"}
	s.Run.Command = []string{"python3", "-c", `
import json
import sys
import time
from pathlib import Path
from mycelium import Checkpoint

root = Path(sys.argv[1])
checkpoint = Checkpoint()

def save(n):
    with checkpoint.save_files(expected_bytes=64) as folder:
        (folder / "state.bin").write_text(f"generation {n}")

def accepted():
    try:
        return json.loads((checkpoint.directory / ".myce-accepted.json").read_bytes())["generation"]
    except FileNotFoundError:
        return 0

save(1)
while not (root / "more").exists():
    time.sleep(.01)
for n in range(2, 6):
    save(n)
kept = sorted(int(p.name.removeprefix("generation-")) for p in checkpoint.directory.glob("generation-*"))
(root / "kept.tmp").write_text(json.dumps(kept))
(root / "kept.tmp").replace(root / "kept")
while accepted() < 5:
    time.sleep(.01)
`, root}
	client := d.Client()
	var submitted Job
	if err := client.Call(ctx, "POST", "/api/jobs", s, &submitted); err != nil {
		t.Fatal(err)
	}
	select {
	case <-reached:
	case <-ctx.Done():
		t.Fatal("generation 1 never started uploading")
	}
	if err := os.WriteFile(filepath.Join(root, "more"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool { _, err := os.Stat(filepath.Join(root, "kept")); return err == nil })
	kept, err := os.ReadFile(filepath.Join(root, "kept"))
	if err != nil || string(kept) != "[1, 4, 5]" {
		t.Fatalf("saves kept during the slow upload = %s (%v), want the one in flight and the newest two", kept, err)
	}
	releaseOnce()
	completed, err := client.Wait(ctx, submitted.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != "succeeded" || completed.Attempt != 1 {
		t.Fatalf("job after the slow upload = %s attempt %d: %s", completed.State, completed.Attempt, completed.Reason)
	}
	committedMu.Lock()
	defer committedMu.Unlock()
	if best := bestFileCheckpoint(completed); best == nil || best.Generation != 5 || !slices.Equal(committed, []int64{1, 5}) {
		t.Fatalf("accepted generations = %v, best %+v; want the save in flight (1), then the newest (5)", committed, best)
	}
}
