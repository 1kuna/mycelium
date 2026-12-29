//go:build darwin || linux

package dev

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/cli"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/internal/testhost"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
)

// Simulate space disappearing between the queue sample and the second
// download in a warm batch. The worker must use the staged prefix first.
type pipelineTransfer struct {
	contract.Transfer
	audio atomic.Int32
}

func (p *pipelineTransfer) Get(ctx context.Context, ref contract.FileRef, dest string) error {
	if filepath.Base(dest) == "audio" && p.audio.Add(1) == 3 {
		return syscall.ENOSPC
	}
	return p.Transfer.Get(ctx, ref, dest)
}

func TestNativeResidentPipeline(t *testing.T) {
	ctx, stop := testhost.Context(t)
	defer stop()
	root := disposableWorkerDir(t)
	token := "synthetic-pipeline"
	node, err := NewQueue(QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: contract.SystemClock{}, API: api.Options{Token: token}})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	queueCtx, stopQueue := context.WithCancel(ctx)
	queueDone := make(chan error, 1)
	go func() { queueDone <- node.Run(queueCtx) }()
	defer func() {
		stopQueue()
		if err := <-queueDone; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	srv := httptest.NewServer(node.Handler)
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: token})
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, stopWorker := context.WithCancel(ctx)
	done, bound := make(chan error, 1), make(chan struct{})
	state := filepath.Join(root, "worker")
	transfer := &pipelineTransfer{Transfer: files.NewTransfer(srv.URL, token, nil)}
	go func() {
		done <- RunWorker(workerCtx, WorkerConfig{
			API: c, Clock: contract.SystemClock{},
			Node:     contract.NodeConfig{Host: "fixture", StateRoot: state, CacheRoot: filepath.Join(root, "cache")},
			Prober:   probe.Fake(4, 16, []probe.FakeDevice{{Platform: "fake", MemoryGB: 16}}),
			Runner:   runtime.New(runtime.Config{StateRoot: state, Disposable: true}),
			Transfer: transfer, Bound: func() { close(bound) }, disposable: true,
		})
	}()
	defer func() {
		stopWorker()
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
	}()
	select {
	case <-bound:
	case <-ctx.Done():
		t.Fatal("worker did not bind")
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	upload := func(text string) contract.FileRef {
		t.Helper()
		p := filepath.Join(root, "upload")
		if err := os.WriteFile(p, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		ref, err := c.PutPath(ctx, p)
		if err != nil {
			t.Fatal(err)
		}
		return ref
	}
	stage := func(name, platform string) contract.PipelineStage {
		return contract.PipelineStage{Name: name, Batch: contract.PipelineBatch{Protocol: 1, MaxItems: 30},
			Job: contract.Spec{Run: contract.RunSpec{Command: []string{exe, "-test.run=^TestResidentPipelinePayload$", "--", "pipeline-payload", name}},
				Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{platform}}, MemoryGB: 1, HostMemoryGB: 1, CPUCores: 1}, Outputs: map[string]string{"out": "file"}}}
	}
	infer, format := stage("infer", "fake"), stage("format", "cpu")
	infer.Job.Files = contract.FileManifest{"weights": upload("model-v1")}
	format.From = map[string]string{"upstream": "out"}
	p := contract.Spec{Name: "synthetic inference", Project: "fixture", SubmissionKey: "v1", JobPriority: "low",
		Pipeline: &contract.PipelineSpec{Stages: []contract.PipelineStage{infer, format}}}
	for i := range 30 {
		key, input := fmt.Sprintf("item-%02d", i), fmt.Sprintf("audio-frame-%02d", i)
		switch i {
		case 0, 2:
			input = "a"
		case 1:
			input = "hold-until-cancelled"
		}
		p.Pipeline.Tasks = append(p.Pipeline.Tasks, contract.PipelineTask{Key: key, Inputs: []contract.PipelineInput{
			{Stage: "infer", Name: "audio", File: upload(input)},
		}})
	}
	// The task commit lets a low-priority resident yield. Its parent never
	// runs a command and cannot tell us whether the accelerator stage fits.
	var preview env.ResolveReport
	if err := c.Call(ctx, http.MethodPost, "/api/resolve", map[string]any{"spec": p}, &preview); err != nil {
		t.Fatal(err)
	}
	if len(preview.Findings) != 0 || len(preview.Targets) != 2 ||
		preview.Targets[0].Stage != "infer" || preview.Targets[0].Target.Platform != "fake" || !preview.Targets[0].Eligible ||
		preview.Targets[1].Stage != "format" || preview.Targets[1].Target.Platform != "cpu" || !preview.Targets[1].Eligible {
		t.Errorf("resident preview: %+v", preview)
	}
	// A supported downstream stage must not hide an impossible first one.
	path := filepath.Join(root, "batch.yaml")
	const batch = `name: mixed
project: fixture
submission_key: no-gpu
job_priority: low
pipeline:
  stages:
    - name: infer
      job: {run: {command: [app]}, needs: {platform: [cuda]}, outputs: {out: file}}
      batch: {protocol: 1, max_items: 1}
    - name: format
      job: {run: {command: [app]}, needs: {platform: [cpu]}}
      from: {upstream: out}
      batch: {protocol: 1, max_items: 1}
  tasks: [{key: item}]
`
	if err := os.WriteFile(path, []byte(batch), 0600); err != nil {
		t.Fatal(err)
	}
	var diagnostics, body strings.Builder
	check := []string{"spec", "check", "--resolve", "--queue", srv.URL, "--token", token, path}
	if code := cli.Main(check, strings.NewReader(""), &body, &diagnostics); code == 0 ||
		!strings.Contains(diagnostics.String(), "infer") || !strings.Contains(body.String(), `"stage": "format"`) {
		t.Fatalf("missing stage: %s %s", diagnostics.String(), body.String())
	}
	job, err := c.Submit(ctx, p, "")
	if err != nil {
		t.Fatal(err)
	}
	repeat, err := c.Submit(ctx, p, "")
	if err != nil || repeat.ID != job.ID {
		t.Fatalf("keyed repeat %v %v", repeat.ID, err)
	}
	type lookupFunc func(int, string) contract.Job
	lookup := func(parent contract.Job) lookupFunc {
		return func(i int, stage string) contract.Job {
			t.Helper()
			id := parent.PipelineTasks[fmt.Sprintf("item-%02d", i)][stage]
			j, err := c.Job(ctx, id, "")
			if err != nil {
				t.Fatal(err)
			}
			return j
		}
	}
	read := lookup(job)
	await := func(label string, f func() bool) {
		t.Helper()
		tick := time.NewTicker(40 * time.Millisecond)
		defer tick.Stop()
		for !f() {
			select {
			case <-ctx.Done():
				v, _ := node.Queue.View(context.Background())
				for _, j := range v.Jobs {
					if j.Pipeline == nil || j.Pipeline.Task == "" || j.Pipeline.Task == "item-00" || j.Pipeline.Task == "item-01" {
						t.Logf("%s %s %s attempt %d: %s", j.ID, j.Spec.Name, j.State, j.Attempt, j.Reason)
					}
				}
				t.Fatalf("waiting for %s: %v", label, ctx.Err())
			case <-tick.C:
			}
		}
	}
	await("first downstream result while B is still running", func() bool {
		return read(0, "format").State == contract.StateSucceeded && read(1, "infer").State == contract.StateRunning
	})
	a, b := read(0, "infer"), read(1, "infer")
	var health contract.HealthReport
	if err := c.Call(ctx, http.MethodGet, "/api/health", nil, &health); err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(health.Pipelines, func(row contract.PipelineStageStatus) bool {
		return row.Pipeline == job.ID && row.Stage == "infer" && row.Workers == 1 && row.Active > 0 && row.PerMinute > 0
	}) {
		t.Fatalf("health did not expose the loaded model, active work and throughput: %+v", health.Pipelines)
	}
	replica := a.Pipeline.Attempts[0].Replica
	if got := b.Pipeline.Attempts[0].Replica; got != replica {
		t.Fatalf("B used %v, A used %v", got, replica)
	}
	cancel, err := c.CancelInProject(ctx, b.ID, p.Project)
	if err != nil || cancel.Release == nil || *cancel.Release != "pending" {
		t.Fatalf("cancel before scoped cleanup: %+v %v", cancel, err)
	}
	await("cancel acknowledgement and pipeline settlement", func() bool {
		got, err := c.Job(ctx, job.ID, "")
		return err == nil && got.State.Terminal()
	})
	if x, y := read(1, "infer"), read(1, "format"); x.State != contract.StateCancelled || y.State != contract.StateCancelled || x.Pipeline.Attempts[0].DeletedAt == nil {
		t.Fatalf("cancellation did not settle cleanly: %s %s %+v", x.State, y.State, x.Pipeline.Attempts)
	}
	for i := range 30 {
		if i == 1 {
			continue
		}
		x, y := read(i, "infer"), read(i, "format")
		if x.State != contract.StateSucceeded || y.State != contract.StateSucceeded ||
			x.Pipeline.TaskID != y.Pipeline.TaskID || len(x.Pipeline.Attempts) != 1 ||
			x.Pipeline.Attempts[0].Replica != replica || x.Pipeline.Attempts[0].DeletedAt == nil ||
			y.Pipeline.Attempts[0].DeletedAt == nil {
			first, _ := c.Job(ctx, x.Pipeline.Attempts[0].Replica.Job, "")
			t.Fatalf("item %d: %s %s %+v %+v; its first resident: %s %s", i, x.State, y.State, x.Pipeline, y.Pipeline, first.State, first.Reason)
		}
	}
	if got := transfer.audio.Load(); got != 31 {
		t.Fatalf("expected 30 successful audio transfers and one disk refusal, got %d calls", got)
	}
	if x, y := read(0, "format"), read(2, "format"); x.OutputRefs["out"] != y.OutputRefs["out"] {
		t.Fatalf("warm A differs from cold A: %+v %+v", x.OutputRefs, y.OutputRefs)
	}
	assertBytes := func(ref contract.FileRef, want string) {
		t.Helper()
		path := filepath.Join(root, "result")
		if err := c.Get(ctx, ref, path); err != nil {
			t.Fatal(err)
		}
		b, err := os.ReadFile(path)
		if err != nil || string(b) != want {
			t.Fatalf("result = %q, want %q: %v", b, want, err)
		}
	}
	assertBytes(read(2, "format").OutputRefs["out"], "formatted:model-v1:a")
	p.SubmissionKey = "v2"
	p.Pipeline.Stages[0].Job.Files = contract.FileManifest{"weights": upload("model-v2")}
	p.Pipeline.Tasks = slices.Clone(p.Pipeline.Tasks[:1])
	changed, err := c.Submit(ctx, p, "")
	if err != nil {
		t.Fatal(err)
	}
	newItem := lookup(changed)
	await("changed model result", func() bool { return newItem(0, "format").State.Terminal() })
	if x := newItem(0, "infer"); x.State != contract.StateSucceeded || x.Pipeline.Attempts[0].Replica == replica {
		t.Fatalf("changed model used the old resident or failed: %+v", x)
	}
	// Fetch both stages from the parent just as an agent would.
	out := filepath.Join(root, "download")
	var report strings.Builder
	args := []string{"wait", "--queue", srv.URL, "--token", token, "--timeout", "10s", "--out", out, changed.ID}
	if code := cli.Main(args, strings.NewReader(""), &report, &report); code != 0 {
		t.Fatalf("pipeline wait exited %d: %s", code, report.String())
	}
	for stage, want := range map[string]string{"infer": "model-v2:a", "format": "formatted:model-v2:a"} {
		got, err := os.ReadFile(filepath.Join(out, "item-00", stage, "out"))
		if err != nil || string(got) != want {
			t.Fatalf("downloaded %s = %q, want %q: %v", stage, got, want, err)
		}
	}

	p.SubmissionKey = "reset-failure"
	p.Pipeline.Stages = p.Pipeline.Stages[:1]
	p.Pipeline.Tasks = append(p.Pipeline.Tasks,
		contract.PipelineTask{Key: "item-01", Inputs: []contract.PipelineInput{
			{Stage: "infer", Name: "audio", File: upload("reset-failure")},
		}},
		contract.PipelineTask{Key: "item-02", Inputs: []contract.PipelineInput{
			{Stage: "infer", Name: "audio", File: upload("a")},
		}},
		contract.PipelineTask{Key: "item-03", Inputs: []contract.PipelineInput{
			{Stage: "infer", Name: "audio", File: upload("invalid-frame")},
		}})
	resetJob, err := c.Submit(ctx, p, "")
	if err != nil {
		t.Fatal(err)
	}
	resetItem := lookup(resetJob)
	await("reset failure and replacement", func() bool { return resetItem(2, "infer").State.Terminal() })
	warm, bad, good := resetItem(0, "infer"), resetItem(1, "infer"), resetItem(2, "infer")
	if warm.State != contract.StateSucceeded || bad.State != contract.StateFailed || good.State != contract.StateSucceeded ||
		bad.Pipeline.Attempts[0].DeletedAt == nil || len(good.Pipeline.Attempts) != 2 ||
		good.Pipeline.Attempts[0].DeletedAt == nil || good.Pipeline.Attempts[0].Replica != bad.Pipeline.Attempts[0].Replica ||
		good.Pipeline.Attempts[0].Replica == good.Pipeline.Attempts[1].Replica {
		t.Fatalf("reset failure did not retire the resident and requeue its unfinished sibling: %s %s %+v %+v", bad.State, good.State, bad.Pipeline, good.Pipeline)
	}
	report.Reset()
	if code := cli.Main([]string{"wait", "--queue", srv.URL, "--token", token, "--summary", "--timeout", "10s", resetJob.ID},
		strings.NewReader(""), &report, &report); code != 1 {
		t.Fatalf("failed batch wait exited %d: %s", code, report.String())
	}
	for _, want := range []string{
		"item-01/infer: pipeline_task_failed: publish a valid result",
		"item-03/infer: pipeline_task_failed: replace the invalid frame",
		"myce logs " + bad.Pipeline.Attempts[0].Replica.Job,
		"myce logs " + good.Pipeline.Attempts[1].Replica.Job,
	} {
		if !strings.Contains(report.String(), want) {
			t.Fatalf("missing %q in parent wait: %s", want, report.String())
		}
	}
}

func TestResidentPipelinePayload(t *testing.T) {
	index := slices.Index(os.Args, "pipeline-payload")
	if index < 0 {
		return
	}
	if err := runResidentFixture(os.Args[index+1]); err != nil {
		t.Fatal(err)
	}
}

func runResidentFixture(stage string) error {
	mailbox := filepath.Join(os.Getenv("MYCE_SCRATCH_DIR"), "pipeline")
	var model string
	if stage == "infer" {
		// The payload takes the load cost once for its exact stage inputs.
		body, err := os.ReadFile("weights")
		if err != nil {
			return err
		}
		model = string(body)
		time.Sleep(75 * time.Millisecond)
	}
	write := func(path string, value any) error {
		b, err := json.Marshal(value)
		if err != nil {
			return err
		}
		if err := os.WriteFile(path+".part", b, 0o600); err != nil {
			return err
		}
		return os.Rename(path+".part", path)
	}
	if err := write(filepath.Join(mailbox, "ready.json"), contract.PipelineReady{Protocol: 1, MaxItems: 30}); err != nil {
		return err
	}
	stops := make(chan os.Signal, 1)
	signal.Notify(stops, syscall.SIGTERM)
	defer signal.Stop(stops)
	seen := map[contract.AttemptRef]bool{}
	var requestState string
	for {
		select {
		case <-stops:
			return nil
		default:
		}
		body, err := os.ReadFile(filepath.Join(mailbox, "request.json"))
		if errors.Is(err, os.ErrNotExist) {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		var r contract.PipelineRequest
		if err != nil {
			return err
		}
		if err := json.Unmarshal(body, &r); err != nil {
			return err
		}
		for _, task := range r.Tasks {
			if seen[task.Ref] {
				continue
			}
			seen[task.Ref] = true
			if requestState != "" {
				return errors.New("request state survived reset")
			}
			dir := filepath.Join(mailbox, task.Dir)
			scratch := filepath.Join(mailbox, task.Scratch, "request-state")
			tmp := filepath.Join(mailbox, task.Tmp, "request-tmp")
			for _, path := range []string{scratch, tmp} {
				f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
				if err != nil {
					return err
				}
				f.Close()
			}
			started := time.Now().UTC()
			content, err := os.ReadFile(filepath.Join(dir, "inputs", task.Names[0]))
			if err != nil {
				return err
			}
			requestState = string(content)
			result := contract.PipelineTaskResult{Ref: task.Ref, Reset: true, StartedAt: &started}
			if requestState == "hold-until-cancelled" {
				for {
					if _, err := os.Stat(filepath.Join(dir, "cancel.json")); err == nil {
						break
					}
					select {
					case <-stops:
						return nil
					case <-time.After(10 * time.Millisecond):
					}
				}
				result.Error = "cancelled by the caller"
			} else if requestState == "reset-failure" {
				result.Reset = false
			} else if requestState == "invalid-frame" {
				result.Error = "replace the invalid frame"
			} else {
				prefix := "formatted:"
				if stage == "infer" {
					prefix = model + ":"
				}
				out := prefix + strings.TrimSpace(requestState)
				if err := os.WriteFile(filepath.Join(dir, "outputs", "out"), []byte(out), 0o600); err != nil {
					return err
				}
			}
			requestState = ""
			finished := time.Now().UTC()
			result.FinishedAt = &finished
			if err := write(filepath.Join(dir, "result.json"), result); err != nil {
				return err
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}
