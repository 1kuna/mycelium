//go:build linux || darwin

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
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/cli"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/files"
	"mycelium/v7/localfs"
	"mycelium/v7/probe"
)

// Give the dev worker a real volume identity so it uses its reservation ledger.
type sharedDiskProbe struct {
	contract.Prober
	volume contract.DiskVolume
}

func TestDevCanSubmitAnUploadAfterIdleDemotionAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	root, share, work := t.TempDir(), t.TempDir(), t.TempDir()
	clock := &Clock{}
	opts := api.Options{Token: "test"}
	cfg := QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: clock, API: opts, Retention: core.DefaultFileRetention}
	open := func() (*QueueNode, *client.Client, func()) {
		t.Helper()
		n, err := NewQueue(cfg)
		must(err)
		files.WithDiskUsage(func(string) (uint64, uint64, error) { return 150 << 30, 200 << 30, nil })(n.store)
		n.cold = n.store.WithColdTier(share, "", 1, n.Queue, clock, nil)
		srv := httptest.NewServer(n.Handler)
		c, err := client.New(client.Config{Queue: srv.URL, Token: opts.Token})
		must(err)
		return n, c, func() {
			srv.Close()
			must(n.Close())
		}
	}
	const payload = "content uploaded ahead of a submission"
	input := filepath.Join(work, "upload")
	must(os.WriteFile(input, []byte(payload), 0600))
	ref := func() contract.FileRef {
		n, c, closeQueue := open()
		defer closeQueue()
		ref, err := c.PutPath(ctx, input)
		must(err)
		run, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { defer close(done); n.cold.Run(run, func() bool { return false }) }()
		defer func() { stop(); <-done }()
		wait := func(predicate func(*contract.FileCopyCounts) bool) {
			t.Helper()
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			for {
				if counts := n.cold.Health().Counts; counts != nil && predicate(counts) {
					return
				}
				select {
				case <-ctx.Done():
					t.Fatalf("cold tier did not reach expected state: %+v", n.cold.Health())
				case <-ticker.C:
				}
			}
		}
		wait(func(c *contract.FileCopyCounts) bool { return c.Files == 1 && c.OneCopy == 0 })
		clock.Advance(time.Hour)
		wait(func(c *contract.FileCopyCounts) bool { return c.NASOnly == 1 })
		return ref
	}()
	_, c, stop := open()
	defer stop()
	_, err := c.Submit(ctx, contract.Spec{
		Name: "consume upload", Project: "test", Run: contract.RunSpec{Command: []string{"true"}},
		Files: contract.FileManifest{"input": ref},
	}, "")
	must(err)
	must(os.Rename(share, filepath.Join(t.TempDir(), "offline")))
	out := filepath.Join(work, "download")
	must(c.Get(ctx, ref, out))
	got, err := os.ReadFile(out)
	must(err)
	if string(got) != payload {
		t.Fatalf("downloaded %q", got)
	}
}

func TestDevLateResultAndDependentSubmissionAfterDemotion(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	root, share, work := t.TempDir(), t.TempDir(), t.TempDir()
	clock, coldClock := &Clock{}, &Clock{}
	opts := api.Options{Token: "test"}
	n, err := NewQueue(QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: clock, API: opts})
	must(err)
	defer n.Close()
	files.WithDiskUsage(func(string) (uint64, uint64, error) { return 150 << 30, 200 << 30, nil })(n.store)
	cold := n.store.WithColdTier(share, "", 1, n.Queue, coldClock, nil)
	queueCtx, stopQueue := context.WithCancel(ctx)
	queueDone := make(chan error, 1)
	go func() { queueDone <- n.Run(queueCtx) }()
	defer func() { stopQueue(); must(<-queueDone) }()
	srv := httptest.NewServer(n.Handler)
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: opts.Token})
	must(err)

	producer, err := c.Submit(ctx, contract.Spec{Name: "producer", Project: "test",
		Run: contract.RunSpec{Command: []string{"true"}}, Outputs: map[string]string{"result": "result"}}, "")
	must(err)
	worker := restoreWorker{t: t, clock: clock, session: "worker-session"}
	launch := worker.start(c, producer.ID)
	const payload = "late result contents"
	path := filepath.Join(work, "result")
	must(os.WriteFile(path, []byte(payload), 0600))
	ref, err := c.PutPath(ctx, path)
	must(err)
	must(c.Complete(ctx, contract.AttemptResult{Ref: launch.Ref, Machine: "worker", Session: worker.session,
		Success: true, Released: true, Outputs: contract.FileManifest{"result": ref}}))
	job, err := c.Job(ctx, producer.ID, "")
	must(err)
	if job.State != contract.StateSucceeded || job.OutputRefs["result"] != ref {
		t.Fatalf("result publication: state %s, refs %v", job.State, job.OutputRefs)
	}

	run, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); cold.Run(run, func() bool { return false }) }()
	defer func() { stop(); <-done }()
	wait := func(want func(*contract.FileCopyCounts) bool) {
		t.Helper()
		for {
			if counts := cold.Health().Counts; counts != nil && want(counts) {
				return
			}
			select {
			case <-ctx.Done():
				t.Fatalf("cold tier did not reach expected state: %+v", cold.Health())
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	wait(func(c *contract.FileCopyCounts) bool { return c.Files == 1 && c.OneCopy == 0 })
	coldClock.Advance(2 * time.Hour)
	wait(func(c *contract.FileCopyCounts) bool { return c.NASOnly == 1 })
	stop()
	<-done

	spec := contract.Spec{Name: "consumer", Project: "test",
		Run:   contract.RunSpec{Command: []string{"true"}},
		Files: contract.FileManifest{"input": ref}}

	raw := func(t *testing.T, method, route string, body io.Reader) {
		t.Helper()
		r, err := http.NewRequestWithContext(ctx, method, srv.URL+route, body)
		must(err)
		r.Header.Set("Authorization", "Bearer "+opts.Token)
		r.Header.Set("Content-Type", "application/json")
		res, err := srv.Client().Do(r)
		must(err)
		defer res.Body.Close()
		var reply struct{ Code string }
		must(json.NewDecoder(res.Body).Decode(&reply))
		if res.StatusCode != http.StatusServiceUnavailable || reply.Code != contract.CodeFileStoreUnavailable {
			t.Fatalf("%s %s returned %d %q", method, route, res.StatusCode, reply.Code)
		}
	}
	encoded, err := json.Marshal(spec)
	must(err)
	route := "/api/files/blobs/" + ref.SHA256
	moved := filepath.Join(t.TempDir(), "detached")
	must(os.Rename(share, moved))
	for _, mode := range []string{"unmounted", "empty"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "empty" {
				must(os.Mkdir(share, 0700))
				defer func() { must(os.Remove(share)) }()
			}
			raw(t, http.MethodGet, route, nil) // the late result
			raw(t, http.MethodPost, "/api/jobs", bytes.NewReader(encoded))
		})
	}
	workerWait := make(chan struct{}, 1)
	downloadCtx := files.WithFileStoreWait(ctx, func() {
		select {
		case workerWait <- struct{}{}:
		default:
		}
	})
	download := make(chan error, 1)
	go func() {
		download <- files.NewTransfer(srv.URL, opts.Token, nil).Get(downloadCtx, ref, filepath.Join(work, "input"))
	}()
	select {
	case <-workerWait:
	case err := <-download:
		t.Fatalf("worker download ended during outage: %v", err)
	case <-ctx.Done():
		t.Fatal("worker did not receive a retryable storage outage")
	}
	must(os.Rename(moved, share))
	must(<-download)
	consumer, err := c.Submit(ctx, spec, "")
	must(err)
	if consumer.ID == "" {
		t.Fatal("consumer was not admitted")
	}
	input := worker.start(c, consumer.ID).Inputs["input"]
	if input != ref {
		t.Fatalf("worker received input %v, want %v", input, ref)
	}
	out := t.TempDir()
	var notices bytes.Buffer
	code := cli.Main([]string{"result", producer.ID, "--out", out, "--queue", srv.URL,
		"--token", opts.Token, "--joining-file", ""}, strings.NewReader(""), io.Discard, &notices)
	if code != 0 {
		t.Fatalf("late result exited %d: %s", code, &notices)
	}
	for _, path := range []string{filepath.Join(out, "result"), filepath.Join(work, "input")} {
		got, err := os.ReadFile(path)
		must(err)
		if string(got) != payload {
			t.Fatalf("downloaded %q", got)
		}
	}
}

func (p sharedDiskProbe) Sample(ctx context.Context, a []contract.Process, memory func(contract.Sample)) (contract.Sample, error) {
	s, err := p.Prober.Sample(ctx, a, memory)
	s.Disk = []contract.DiskVolume{p.volume}
	return s, err
}

func TestDevWaitingJobMakesRoomOnQueueDisk(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	root, share, work := t.TempDir(), t.TempDir(), disposableWorkerDir(t)
	clock := &Clock{}
	coldClock := &Clock{}
	host := workerName(0)
	opts := api.Options{Token: "test", Local: &contract.CompactLocal{Host: host}}
	n, err := NewQueue(QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: clock, Retention: core.DefaultFileRetention, API: opts})
	must(err)
	defer n.Close()
	data := strings.Repeat("a", 4<<20)
	ref := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), SizeBytes: int64(len(data))}
	idleData := strings.Repeat("b", len(data))
	idle := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(idleData))), SizeBytes: int64(len(idleData))}
	idleBlob := filepath.Join("blobs", idle.SHA256[:2], idle.SHA256)
	const total = 200 << 30
	disk := func(string) (uint64, uint64, error) {
		free := files.Floor(total) + (64 << 20)
		if _, err := os.Stat(filepath.Join(root, idleBlob)); os.IsNotExist(err) {
			free += uint64(len(data))
		}
		return free, total, nil
	}
	files.WithDiskUsage(disk)(n.store)
	n.cold = n.store.WithColdTier(share, "", 1, n.Queue, coldClock, nil)
	n.cold.WorkerTarget = n.Queue.ColdTarget
	must(n.Blobs.Put(ctx, strings.NewReader(data), ref))
	must(n.Blobs.Put(ctx, strings.NewReader(idleData), idle))
	srv := httptest.NewServer(n.HandlerWith(opts))
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: opts.Token})
	must(err)
	id, err := localfs.Volume(work)
	must(err)
	node := contract.NodeConfig{Host: host, Roles: []string{"worker"}, Queue: srv.URL, Role: "node", StateRoot: filepath.Join(work, "state"), CacheRoot: filepath.Join(work, "cache")}
	prober := sharedDiskProbe{probe.Fake(4, 16, nil), contract.DiskVolume{ID: id, StateRoot: true, CacheRoot: true, Roots: []string{node.StateRoot, node.CacheRoot}}}
	done := make(chan error, 3)
	go func() { done <- n.Run(ctx) }()
	go func() { n.cold.Run(ctx, func() bool { return false }); done <- nil }()
	go func() {
		done <- RunWorker(ctx, WorkerConfig{Node: node, API: c, Transfer: files.NewTransfer(srv.URL, opts.Token, nil), Prober: prober, Disk: disk, Clock: clock, Version: Version, disposable: true})
	}()
	defer func() {
		cancel()
		for range 3 {
			<-done
		}
	}()
	// Two 4 MiB staging copies plus scratch require 66 MiB. Ephemeral
	// staging means the worker needs both copies while the input stays local.
	job, err := c.Submit(ctx, contract.Spec{
		Name: "scratch", Project: "test", WorkerData: contract.WorkerDataEphemeral,
		Files: contract.FileManifest{"input": ref},
		Run:   contract.RunSpec{Command: []string{"sh", "-c", `test "$(wc -c < input)" -eq 4194304`}},
		Disk:  &contract.DiskNeeds{MinScratchBytes: 58 << 20},
	}, "")
	must(err)
	for n.Queue.ColdTarget() == 0 || n.cold.Health().State != "ready" {
		select {
		case <-ctx.Done():
			t.Fatalf("no disk wait: %+v, copies %+v", job.Reason, n.cold.Health())
		case <-time.After(100 * time.Millisecond):
		}
		job, err = c.Job(ctx, job.ID, "")
		must(err)
		if job.State.Terminal() {
			t.Fatalf("ended before demotion: %+v", job)
		}
	}
	if got, want := n.Queue.ColdTarget(), files.Floor(total)+(66<<20); got != want {
		t.Fatalf("physical target = %d, want %d", got, want)
	}
	if job.State != contract.StateQueued {
		t.Fatalf("expected queued, got %s", job.State)
	}
	t.Logf("waiting above ordinary headroom: %+v, target %d", job.Reason, n.Queue.ColdTarget())
	coldClock.Advance(time.Hour)
	for !job.State.Terminal() {
		_, err := c.Wait(ctx, contract.WaitRequest{IDs: []string{job.ID}, After: map[string]uint64{job.ID: job.Revision}, Seconds: 5})
		must(err)
		job, err = c.Job(ctx, job.ID, "")
		must(err)
	}
	if job.State != contract.StateSucceeded || n.Queue.ColdTarget() != 0 {
		t.Fatalf("after demotion: state %s, reason %s, target %d", job.State, job.Reason, n.Queue.ColdTarget())
	}
	if _, err := os.Stat(filepath.Join(root, idleBlob)); !os.IsNotExist(err) {
		t.Fatalf("idle copy: %v", err)
	}
	must(c.Get(ctx, idle, filepath.Join(work, "read-back")))
	t.Log("command succeeded and the retained file read back from the share")
}

func TestDevLegacyKeptFileMakesWayForJob(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	root, share, work := t.TempDir(), t.TempDir(), disposableWorkerDir(t)
	clock := &Clock{}
	host := workerName(0)
	opts := api.Options{Token: "test"}
	cfg := QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: clock, API: opts}
	const mib = 1 << 20
	disk := func(string) (uint64, uint64, error) { return 150 << 30, 200 << 30, nil }
	data := strings.Repeat("a", 8*mib)
	ref := contract.FileRef{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(data))), SizeBytes: int64(len(data))}
	before, err := NewQueue(cfg)
	must(err)
	files.WithDiskUsage(disk)(before.store)
	err = before.Blobs.Put(ctx, strings.NewReader(data), ref)
	must(errors.Join(err, before.Close()))
	n, err := NewQueue(cfg)
	must(err)
	defer n.Close()
	files.WithDiskUsage(disk)(n.store)
	cold := n.store.WithColdTier(share, "", 1, n.Queue, clock, nil)
	srv := httptest.NewServer(n.Handler)
	defer srv.Close()
	c, err := client.New(client.Config{Queue: srv.URL, Token: opts.Token})
	must(err)
	node := contract.NodeConfig{Host: host, Roles: []string{"worker"}, Queue: srv.URL, Role: "node",
		StateRoot: filepath.Join(work, "state"), CacheRoot: filepath.Join(work, "cache"), StorageGB: 32.0 / 1024}
	inputs := filepath.Join(node.CacheRoot, "inputs")
	kept := filepath.Join(inputs, "kept", ref.SHA256)
	cached := filepath.Join(inputs, "files", ref.SHA256)
	must(os.MkdirAll(filepath.Dir(kept), 0700))
	must(os.MkdirAll(filepath.Dir(cached), 0700))
	must(os.WriteFile(cached, []byte(data), 0600))
	must(os.Link(cached, kept))
	id, err := localfs.Volume(work)
	must(err)
	prober := sharedDiskProbe{probe.Fake(4, 16, nil), contract.DiskVolume{ID: id, StateRoot: true, CacheRoot: true, Roots: []string{node.StateRoot, node.CacheRoot}}}
	done := make(chan error, 2)
	go func() { done <- n.Run(ctx) }()
	go func() {
		done <- RunWorker(ctx, WorkerConfig{Node: node, API: c, Transfer: files.NewTransfer(srv.URL, opts.Token, nil),
			Prober: prober, Disk: disk, Clock: clock, Version: Version, disposable: true})
	}()
	defer func() {
		cancel()
		for range 2 {
			if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}
	}()
	job, err := c.Submit(ctx, contract.Spec{Name: "needs room", Project: "test",
		Run: contract.RunSpec{Command: []string{"true"}}, Disk: &contract.DiskNeeds{MinScratchBytes: 28 * mib}}, "")
	must(err)
	wait := func(condition func() bool) {
		t.Helper()
		for !condition() {
			select {
			case <-ctx.Done():
				t.Fatalf("job %s, reason %+v, holdings %+v", job.State, job.Reason, n.store.Holdings())
			case <-time.After(100 * time.Millisecond):
			}
			job, err = c.Job(ctx, job.ID, "")
			must(err)
		}
	}
	wait(func() bool {
		h := n.store.Holdings()
		return job.State == contract.StateQueued && job.Hold != nil && job.Hold.Code == contract.ReasonDiskHeadroom &&
			len(h.Machines) == 1 && h.Machines[0].Kept == 1
	})
	if got := n.store.Holdings().Machines[0].Room; got != 0 {
		t.Fatalf("a limit alone offered %d bytes for kept files", got)
	}
	copied := make(chan struct{})
	go func() { cold.Run(ctx, func() bool { return false }); close(copied) }()
	defer func() { cancel(); <-copied }()
	wait(func() bool {
		_, err := os.Stat(kept)
		return os.IsNotExist(err)
	})
	clock.Advance(time.Minute)
	wait(func() bool { return job.State.Terminal() })
	if job.State != contract.StateSucceeded {
		t.Fatalf("job after release: %+v", job)
	}
	for _, dir := range []string{root, share} {
		got, err := os.ReadFile(filepath.Join(dir, "blobs", ref.SHA256[:2], ref.SHA256))
		must(err)
		if string(got) != data {
			t.Fatal("queue's verified copies changed")
		}
	}
}

func TestDevCheckpointReusesDemotedPart(t *testing.T) {
	for _, outage := range []string{"after acceptance", "NAS-only while offline", "local while offline"} {
		t.Run(outage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
			defer cancel()
			must := func(err error) {
				t.Helper()
				if err != nil {
					t.Fatal(err)
				}
			}
			root, work := t.TempDir(), t.TempDir()
			shareDir := t.TempDir()
			share, offline := filepath.Join(shareDir, "share"), filepath.Join(shareDir, "offline")
			must(os.Mkdir(share, 0700))
			clock, coldClock := &Clock{}, &Clock{}
			opts := api.Options{Token: "test"}
			n, err := NewQueue(QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: clock, API: opts})
			must(err)
			defer n.Close()
			files.WithDiskUsage(func(string) (uint64, uint64, error) { return 150 << 30, 200 << 30, nil })(n.store)
			cold := n.store.WithColdTier(share, "", 1, n.Queue, coldClock, nil)
			srv := httptest.NewServer(n.Handler)
			defer srv.Close()
			c, err := client.New(client.Config{Queue: srv.URL, Token: opts.Token})
			must(err)

			put := func(data string) contract.FileRef {
				t.Helper()
				path := filepath.Join(work, "source")
				must(os.WriteFile(path, []byte(data), 0600))
				ref, err := c.PutPath(ctx, path)
				must(err)
				return ref
			}
			reused := put(strings.Repeat("x", 10240))
			run, stop := context.WithCancel(ctx)
			done := make(chan struct{})
			go func() { defer close(done); cold.Run(run, func() bool { return false }) }()
			defer func() { stop(); <-done }()
			wait := func(want func(*contract.FileCopyCounts) bool) {
				t.Helper()
				for {
					if counts := cold.Health().Counts; counts != nil && want(counts) {
						return
					}
					select {
					case <-ctx.Done():
						t.Fatalf("cold tier did not reach expected state: %+v", cold.Health())
					case <-time.After(20 * time.Millisecond):
					}
				}
			}
			wait(func(c *contract.FileCopyCounts) bool { return c.Files == 1 && c.OneCopy == 0 })
			coldClock.Advance(time.Hour)
			wait(func(c *contract.FileCopyCounts) bool { return c.NASOnly == 1 })

			queueDone := make(chan error, 1)
			go func() { queueDone <- n.Run(run) }()
			defer func() { stop(); must(<-queueDone) }()
			job, err := c.Submit(ctx, contract.Spec{Name: "save", Project: "test", Run: contract.RunSpec{Command: []string{"true"}},
				Resumable: true, CheckpointPolicy: "local_files"}, "")
			must(err)
			w := restoreWorker{t: t, clock: clock, session: "first"}
			at := w.start(c, job.ID)
			checkpoint := func(generation int64, part contract.FileRef) contract.CheckpointPublication {
				return contract.CheckpointPublication{Ref: at.Ref, Machine: "worker", Session: w.session,
					Marker: put(fmt.Sprintf("marker %d", generation)),
					Checkpoint: contract.FileCheckpoint{Generation: generation,
						Files: contract.FileManifest{fmt.Sprintf("generation-%d/state", generation): part}}}
			}
			previous := checkpoint(1, put("previous state"))
			ack, err := c.PublishCheckpoint(ctx, previous)
			must(err)
			if !ack.Accepted {
				t.Fatalf("previous save: %+v", ack)
			}
			if outage != "after acceptance" {
				must(os.Rename(share, offline))
			}
			part := reused
			if outage == "local while offline" {
				part = put("new local state")
			}
			next := checkpoint(2, part)
			want := int64(2)
			ack, err = c.PublishCheckpoint(ctx, next)
			if outage == "NAS-only while offline" {
				var refusal *contract.APIError
				if ack.Accepted || !errors.As(err, &refusal) || refusal.Status != http.StatusServiceUnavailable {
					t.Fatalf("NAS-only save during outage: %+v %v", ack, err)
				}
				want = 1
			} else {
				must(err)
				if !ack.Accepted {
					t.Fatalf("new save: %+v", ack)
				}
				if outage == "after acceptance" {
					must(os.Rename(share, offline))
				}
			}
			must(c.Complete(ctx, contract.AttemptResult{Ref: at.Ref, Machine: "worker", Session: w.session,
				Released: true, Outcome: contract.OutcomeHostFault,
				Cause: &contract.Cause{Operation: "follow", Class: "host", Code: "worker_lost"}}))
			clock.Advance(time.Hour)
			w.previous, w.session = w.session, "second"
			resumed := w.start(c, job.ID)
			if resumed.Resume == nil || resumed.Resume.Generation != want {
				t.Fatalf("relaunched with %+v, want generation %d", resumed.Resume, want)
			}
			dir := filepath.Join(work, "restored")
			pub := files.NewPublisher(files.NewTransfer(srv.URL, opts.Token, nil), nil, "", "", dir, resumed.Ref)
			restoreCtx, stopRestore := context.WithTimeout(ctx, 2*time.Second)
			defer stopRestore()
			must(pub.Restore(restoreCtx, resumed))
		})
	}
}
