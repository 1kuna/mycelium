package myce

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// myce dev journey (MY-68): a lower-weight resumable job holding the dev host
// a higher-weight job needs is moved after the wait bound, through the real
// API and command runner, and the higher-weight job starts. Dev workers share
// one physical host; TestRankReclaimMovesToAnotherHost covers the move to a
// different host.
func TestDevRankReclaimMovesLowerRankedJob(t *testing.T) {
	root := t.TempDir()
	d, err := startTestDev(t, DevConfig{
		Address: "127.0.0.1:0", Database: filepath.Join(root, "queue.db"), Checkpoints: filepath.Join(root, "checkpoints"),
		Token: "dev-fixture", GPU: "fake", MemoryGB: 8, Workers: 2, Interval: 50 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := d.Close(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	if err = d.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	client := d.client
	call := func(method, path string, in, out any) {
		t.Helper()
		if err := client.Call(ctx, method, path, in, out); err != nil {
			t.Fatal(err)
		}
	}
	policy := defaultPriorityPolicy()
	policy.Projects = map[string]ProjectPolicy{"robotics": {Weight: 4}, "reviews": {Weight: 1}}
	var record PriorityPolicyRecord
	call("PUT", "/api/policy", map[string]any{"expected_revision": d.Queue.PriorityPolicy().Revision, "policy": policy}, &record)

	started := filepath.Join(root, "low-started")
	low := spec("experiment")
	low.Project, low.Name, low.CheckpointPolicy = "reviews", "review", "local_files"
	// The first attempt runs until it is stopped; the moved attempt finishes.
	low.Run.Command = []string{"sh", "-c", `if [ "$MYCE_ATTEMPT" -gt 1 ]; then exit 0; fi; touch "$1"; while :; do sleep 0.05; done`, "low", started}
	var lowJob Job
	call("POST", "/api/jobs", low, &lowJob)
	read := func(id string) *Job {
		t.Helper()
		j, err := client.GetJob(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	await(t, func() bool {
		_, err := os.Stat(started)
		return err == nil && read(lowJob.ID).StartedAt != nil
	})
	first := read(lowJob.ID)

	high := spec("experiment")
	high.Project, high.Name, high.CheckpointPolicy = "robotics", "training", "local_files"
	var highJob Job
	call("POST", "/api/jobs", high, &highJob)
	// Advance past the wait bound in small steps so check-ins stay fresh.
	for elapsed := time.Duration(0); elapsed <= ProductionStartTimeout; elapsed += 2 * time.Second {
		call("POST", "/api/dev/clock/advance", map[string]float64{"seconds": 2}, nil)
		time.Sleep(60 * time.Millisecond)
	}
	doneHigh, err := client.Wait(ctx, highJob.ID)
	if err != nil {
		t.Fatal(err)
	}
	doneLow, err := client.Wait(ctx, lowJob.ID)
	if err != nil {
		t.Fatal(err)
	}
	if doneHigh.State != "succeeded" || doneHigh.Attempt != 1 {
		t.Fatalf("higher-ranked job did not run: %s attempt %d", doneHigh.State, doneHigh.Attempt)
	}
	// A loaded host can add an uncharged admission requeue, so the moved job
	// may finish on any later attempt; what matters is that nothing was charged.
	if doneLow.State != "succeeded" || doneLow.Attempt <= first.Attempt || doneLow.InfrastructureRetries != 0 || doneLow.Losses != 0 {
		t.Fatalf("lower-ranked job was not moved cleanly: state=%s attempt=%d retries=%d losses=%d",
			doneLow.State, doneLow.Attempt, doneLow.InfrastructureRetries, doneLow.Losses)
	}
	if len(doneLow.AttemptHistory) == 0 || !strings.HasPrefix(doneLow.AttemptHistory[0].Reason, "making room for a higher-ranked project's job "+highJob.ID) {
		t.Fatalf("first attempt did not end for the higher-ranked job: %+v", doneLow.AttemptHistory)
	}
}
