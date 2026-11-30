package myce

import (
	"context"
	"path/filepath"
	"testing"
	"time"
)

// The dev worker's simulated OS notification uses the real sleep RPC and
// attempt supervision. A second command runner must read the accepted save.
func TestDevWorkerSleepMovesRunningWork(t *testing.T) {
	root := t.TempDir()
	notifications := make(chan func(bool), 1)
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"),
		Checkpoints: filepath.Join(root, "checkpoints"), FileStore: filepath.Join(root, "files"),
		Token: "dev-fixture", Workers: 2, GPU: "cpu", Interval: defaultWorkerInterval,
		configureWorker: func(w *Worker) {
			w.Machine.HostID = w.Machine.ID
			if w.Machine.ID == "fake-1" {
				w.sleepSource = func(changed func(bool)) (func(), error) {
					notifications <- changed
					return func() {}, nil
				}
			}
		},
	}, func(q *Queue) {
		if err := q.SetLossTimeouts(time.Minute, time.Minute, time.Minute); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), testWaitTimeout)
	defer cancel()
	if err := d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	changed := <-notifications
	defer changed(false) // Leave dev's first worker awake for cleanup, even after a failed assertion.
	c := d.Client()
	s := cpuSpec(1, .25)
	s.Resumable = true
	s.Run.Command = []string{"sh", "-eu", "-c", `
		test -z "${MYCE_TOKEN+x}"
		save="$MYCE_CHECKPOINT_DIR/save.json"
		if [ "$MYCE_ATTEMPT" -gt 1 ]; then
			test "$(cat "$save")" = '{"myce_checkpoint":{"generation":1},"value":{"step":42}}'
			exit 0
		fi
		test ! -e "$save"
		printf '%s\n' '{"myce_checkpoint":{"generation":1},"value":{"step":42}}' > "$save.tmp"
		mv "$save.tmp" "$save"
		while :; do sleep 1; done
	`}
	j, err := c.Submit(ctx, s)
	if err != nil {
		t.Fatal(err)
	}
	readJob := func() Job {
		t.Helper()
		var out Job
		if err := c.Call(ctx, "GET", "/api/jobs/"+j.ID, nil, &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	await(t, func() bool {
		running := readJob()
		return running.StartedAt != nil && len(running.FileCheckpoints) != 0
	})
	first := readJob()
	if first.Machine != "fake-1" || first.Attempt != 1 {
		t.Fatalf("unexpected first placement: %s/%d", first.Machine, first.Attempt)
	}
	changed(true)
	// The notification waits for its own acknowledgement, so the old logical
	// attempt must be gone before any loss timeout could be observed.
	after := readJob()
	if after.Machine == first.Machine || after.Losses != 0 ||
		len(after.AttemptHistory) == 0 || after.AttemptHistory[0].Reason != workerSleepingReason {
		t.Fatalf("sleep did not immediately move the first attempt: %+v", after)
	}
	completed, err := c.Wait(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.State != "succeeded" || completed.Machine != "fake-2" || completed.Attempt != 2 || completed.ResumeFiles == nil || completed.ResumeFiles.Generation != 1 {
		t.Fatalf("second worker did not complete from the accepted save: %+v", completed)
	}
	changed(false)
	await(t, func() bool {
		d.Queue.mu.RLock()
		defer d.Queue.mu.RUnlock()
		m := d.Queue.s.Machines[first.Machine]
		return m != nil && !m.Gone
	})
}
