//go:build darwin || linux

package dev

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/files"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
)

// The real queue and native worker settle a batch that has a malformed item,
// a valid sibling, and a stuck item. The application leaves a copy in shared
// temp so the test can distinguish directory cleanup from replica deletion.
func TestNativePipelineBatchDrainsAndVerifiesDeletionScope(t *testing.T) {
	ctx, n, c, control, state := nativePipelineWorker(t, nil)
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	job, err := c.Submit(ctx, contract.Spec{Name: "native pipeline", Project: "test", Class: "test", SubmissionKey: "pipeline",
		Pipeline: &contract.PipelineSpec{
			Stages: []contract.PipelineStage{{Name: "test", Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 4},
				Job: contract.Spec{Run: contract.RunSpec{Command: []string{exe, "-test.run=^TestNativePipelineApplication$", "--", "pipeline-app"}},
					WorkerData: contract.WorkerDataEphemeral, Outputs: map[string]string{"out": "file"}}}},
			Tasks: []contract.PipelineTask{{Key: "warm"}, {Key: "bad"}, {Key: "valid"}, {Key: "on-term"}, {Key: "stuck"}},
		}}, "")
	if err != nil {
		t.Fatal(err)
	}
	exitTask := job.PipelineTasks["on-term"]["test"]
	control.exitTask.Store(&exitTask)
	readTask := func(key string) contract.Job {
		t.Helper()
		j, err := c.Job(ctx, job.PipelineTasks[key]["test"], "")
		if err != nil {
			t.Fatal(err)
		}
		return j
	}
	waitFor := func(what string, ready func() bool) {
		t.Helper()
		tick := time.NewTicker(25 * time.Millisecond)
		defer tick.Stop()
		for !ready() {
			select {
			case <-ctx.Done():
				t.Fatalf("timed out waiting for %s", what)
			case <-tick.C:
			}
		}
	}
	if err := n.Queue.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor("sibling results", func() bool {
		return readTask("valid").State.Terminal() && readTask("bad").State.Terminal()
	})
	bad, valid, warm := readTask("bad"), readTask("valid"), readTask("warm")
	if bad.DiagnosticCode != "pipeline_task_result_invalid" || valid.State != contract.StateSucceeded || valid.Resident == nil || warm.Resident == nil || *valid.Resident != *warm.Resident {
		t.Fatalf("batch results: malformed=%s, sibling=%s, warm=%s", bad.DiagnosticCode, valid.State, warm.State)
	}
	replica := *warm.Resident
	tree := filepath.Join(state, "attempts", fmt.Sprintf("%s-%d", replica.Job, replica.Attempt))
	waitFor("task directory deletion", func() bool { return readTask("warm").WorkerDataDeletions[1].Verified })
	if d := readTask("warm").WorkerDataDeletions[1]; !slices.Equal(d.Removed, []string{"task_tree", "task_staging"}) || !slices.Equal(d.Retained, []string{"replica_tree"}) {
		t.Fatalf("task receipt exceeds its scope: %+v", d)
	}
	if _, err := os.Stat(filepath.Join(tree, "tmp", "shared-copy")); err != nil {
		t.Fatalf("replica temp should still hold the deliberate cross-task copy: %v", err)
	}
	if _, err := os.Stat(filepath.Join(tree, "scratch", "pipeline", warm.ID+"-1")); !os.IsNotExist(err) {
		t.Fatalf("task directory still exists: %v", err)
	}
	waitFor("exit result fixture", func() bool {
		_, err := os.Stat(filepath.Join(tree, "scratch", "pipeline", exitTask+"-1", "scratch", "item"))
		return err == nil
	})
	if _, err := n.Queue.SetHostOff(ctx, contract.HostOff{Machine: "test-worker", Off: true, Stop: true}); err != nil {
		t.Fatal(err)
	}
	stopDeadline, stopTimer := context.WithTimeout(ctx, 5*time.Second)
	defer stopTimer()
	for {
		select {
		case res := <-control.completed:
			if res.Ref != replica {
				continue
			}
			if res.Outcome != contract.OutcomePlanned || res.ExitCode == nil || *res.ExitCode != 42 {
				t.Fatalf("resident did not exit through its SIGTERM handler: %+v", res)
			}
		case <-stopDeadline.Done():
			t.Fatal("stuck item prevented delivery of the planned SIGTERM")
		}
		break
	}
	waitFor("replica tree deletion", func() bool {
		return slices.Equal(readTask("warm").WorkerDataDeletions[1].Removed, []string{"replica_tree", "replica_custody_payload"})
	})
	if _, err := os.Stat(tree); !os.IsNotExist(err) {
		t.Fatalf("replica receipt left the tree behind: %v", err)
	}
	if stuck := readTask("stuck"); stuck.State != contract.StateQueued || stuck.Losses != 0 || !stuck.WorkerDataDeletions[1].Verified {
		t.Fatalf("stopped lease did not requeue with deletion evidence: %+v", stuck)
	}
	if task := readTask("on-term"); task.State != contract.StateSucceeded || task.Attempt != 1 || !task.WorkerDataDeletions[1].Verified {
		t.Fatalf("result pending at replica exit was lost: state %s, attempt %d", task.State, task.Attempt)
	}
}

func nativePipelineWorker(t *testing.T, devices []probe.FakeDevice) (context.Context, *QueueNode, *client.Client, *nativePipelineControl, string) {
	t.Helper()
	const token = "local-pipeline-test"
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	root := t.TempDir()
	clock := contract.SystemClock{}
	n, err := NewQueue(QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: clock, API: api.Options{Token: token}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close() })
	server := httptest.NewServer(n.Handler)
	t.Cleanup(server.Close)
	c, err := client.New(client.Config{Queue: server.URL, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	control := &nativePipelineControl{Client: c, completed: make(chan contract.AttemptResult, 8), exited: make(chan struct{})}
	state := filepath.Join(root, "state")
	bound := make(chan struct{})
	workerCtx, stopWorker := context.WithCancel(ctx)
	workerDone := make(chan error, 1)
	go func() {
		workerDone <- RunWorker(workerCtx, WorkerConfig{API: control, Clock: clock,
			Node:   contract.NodeConfig{Host: "test-worker", StateRoot: state, CacheRoot: filepath.Join(root, "cache")},
			Prober: probe.Fake(4, 16, devices), Runner: runtime.New(runtime.Config{StateRoot: state}),
			Transfer: files.NewTransfer(server.URL, token, nil), Bound: func() { close(bound) }})
	}()
	t.Cleanup(func() { stopWorker(); <-workerDone })
	select {
	case <-bound:
	case <-ctx.Done():
		t.Fatal("worker did not join the local queue")
	}
	return ctx, n, c, control, state
}

func TestNativePipelineXPUSidecarExitDuringDrainKeepsQueuedTasks(t *testing.T) {
	ctx, n, c, control, _ := nativePipelineWorker(t, []probe.FakeDevice{
		{Platform: "xpu", MemoryGB: 24}, {Platform: "fake", MemoryGB: 24},
	})
	if _, err := n.Queue.SetHostOff(ctx, contract.HostOff{Machine: "test-worker", Device: "fake:1", Off: true}); err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	job, err := c.Submit(ctx, contract.Spec{Name: "XPU pipeline", Project: "test", Class: "test", SubmissionKey: "pipeline",
		Pipeline: &contract.PipelineSpec{
			Stages: []contract.PipelineStage{
				{Name: "first", Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 1}, Job: contract.Spec{
					Run: contract.RunSpec{Command: []string{exe, "-test.run=^TestNativePipelineApplication$", "--", "pipeline-xpu-drain"},
						Sidecars: []contract.Sidecar{{Name: "helper", Command: []string{"/bin/sh", "-c", "exec sleep 20"}}}},
					Needs:      contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"xpu"}}, MemoryGB: 4},
					WorkerData: contract.WorkerDataEphemeral, Outputs: map[string]string{"out": "file"},
				}},
				{Name: "next", QueueLimit: 1, From: map[string]string{"upstream": "out"},
					Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 1}, Job: contract.Spec{
						Run: contract.RunSpec{Command: []string{"/bin/true"}},
						// The downstream card is off, so the upstream result keeps the buffer full.
						Needs:      contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"fake"}}, MemoryGB: 4},
						WorkerData: contract.WorkerDataEphemeral,
						Outputs:    map[string]string{"out": "file"},
					}},
			},
			Tasks: []contract.PipelineTask{{Key: "first"}, {Key: "second"}},
		}}, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := n.Queue.Tick(ctx); err != nil {
		t.Fatal(err)
	}
	var replica contract.AttemptResult
	for replica.Ref.Job == "" {
		select {
		case r := <-control.completed:
			if r.Ref.Job != job.PipelineTasks["first"]["first"] && r.Ref.Job != job.PipelineTasks["second"]["first"] {
				replica = r
			}
		case <-ctx.Done():
			t.Fatal("XPU drain did not settle")
		}
	}
	var succeeded, queued int
	for _, task := range job.PipelineTasks {
		got, err := c.Job(ctx, task["first"], "")
		if err != nil {
			t.Fatal(err)
		}
		switch got.State {
		case contract.StateSucceeded:
			succeeded++
		case contract.StateQueued:
			queued++
		default:
			t.Errorf("drain changed task state to %s (%s)", got.State, got.DiagnosticCode)
		}
	}
	if succeeded != 1 || queued != 1 {
		t.Errorf("upstream task states after drain: %d succeeded, %d queued", succeeded, queued)
	}
	if replica.Outcome != contract.OutcomePlanned || replica.ExitCode == nil || *replica.ExitCode != 42 {
		t.Fatalf("drain did not settle as the planned SIGTERM: outcome %s, cause %+v, exit %v", replica.Outcome, replica.Cause, replica.ExitCode)
	}
}

type nativePipelineControl struct {
	*client.Client
	completed chan contract.AttemptResult
	exitTask  atomic.Pointer[string]
	exited    chan struct{}
	exitOnce  sync.Once
}

func (c *nativePipelineControl) Checkin(ctx context.Context, report contract.Checkin) (contract.CheckinReply, error) {
	reply, err := c.Client.Checkin(ctx, report)
	if err == nil && slices.ContainsFunc(report.Attempts, func(a contract.AttemptReport) bool {
		return a.Phase == contract.PhaseExited
	}) {
		c.exitOnce.Do(func() { close(c.exited) })
	}
	return reply, err
}

func (c *nativePipelineControl) Complete(ctx context.Context, r contract.AttemptResult) error {
	if id := c.exitTask.Load(); id != nil && r.Ref.Job == *id {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.exited:
		}
	}
	if err := c.Client.Complete(ctx, r); err != nil {
		return err
	}
	c.completed <- r
	return nil
}

func TestNativePipelineApplication(t *testing.T) {
	mode := os.Args[len(os.Args)-1]
	if mode != "pipeline-app" && mode != "pipeline-xpu-drain" {
		return
	}
	term := make(chan os.Signal, 1)
	signal.Notify(term, syscall.SIGTERM)
	defer signal.Stop(term)
	mailbox := filepath.Join(os.Getenv(contract.EnvScratch), "pipeline")
	write := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path+".tmp", data, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(path+".tmp", path); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(mailbox, "ready.json"), []byte(`{"protocol":1,"max_items":4}`))
	publish := func(task contract.PipelineRequestTask) {
		dir := filepath.Join(mailbox, task.Dir)
		write(filepath.Join(dir, "outputs", "out"), []byte(task.Key))
		result, err := json.Marshal(contract.PipelineTaskResult{Ref: task.Ref})
		if err != nil {
			t.Fatal(err)
		}
		write(filepath.Join(dir, "result.json"), result)
	}
	seen := map[contract.AttemptRef]bool{}
	var onTerm *contract.PipelineRequestTask
	watchdog := time.NewTimer(20 * time.Second)
	defer watchdog.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-term:
			if mode == "pipeline-xpu-drain" {
				// Give the launcher time to reap the sidecar before main exits.
				time.Sleep(350 * time.Millisecond)
			}
			if onTerm != nil {
				publish(*onTerm)
			}
			os.Exit(42)
		case <-watchdog.C:
			t.Fatal("test resident outlived its supervisor")
		case <-tick.C:
		}
		data, err := os.ReadFile(filepath.Join(mailbox, "request.json"))
		if os.IsNotExist(err) {
			continue
		}
		var req contract.PipelineRequest
		if err != nil || json.Unmarshal(data, &req) != nil {
			t.Fatalf("read request: %v", err)
		}
		for _, task := range req.Tasks {
			if seen[task.Ref] {
				continue
			}
			seen[task.Ref] = true
			dir := filepath.Join(mailbox, task.Dir)
			if task.Key == "on-term" {
				onTerm = &task
			}
			if task.Scratch != task.Dir+"/scratch" || task.Tmp != task.Dir+"/tmp" {
				t.Fatalf("missing per-item scratch and temp: %+v", task)
			}
			write(filepath.Join(mailbox, task.Scratch, "item"), []byte(task.Key))
			write(filepath.Join(mailbox, task.Tmp, "item"), []byte(task.Key))
			switch task.Key {
			case "warm":
				write(filepath.Join(os.Getenv("TMPDIR"), "shared-copy"), []byte(task.Key))
			case "bad":
				write(filepath.Join(dir, "result.json"), []byte(`{broken`))
				continue
			case "valid":
				if _, err := os.Stat(filepath.Join(os.Getenv("TMPDIR"), "shared-copy")); err != nil {
					t.Fatal("the fixture needs the warm task's shared copy to survive into the next batch")
				}
			case "on-term", "stuck":
				continue
			}
			publish(task)
		}
	}
}
