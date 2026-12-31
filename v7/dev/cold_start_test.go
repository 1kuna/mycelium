//go:build linux || darwin

package dev

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/api"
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
	out := filepath.Join(work, "download")
	must(c.Get(ctx, ref, out))
	got, err := os.ReadFile(out)
	must(err)
	if string(got) != payload {
		t.Fatalf("downloaded %q", got)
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
	blob := filepath.Join("blobs", ref.SHA256[:2], ref.SHA256)
	const total = 200 << 30
	disk := func(string) (uint64, uint64, error) {
		free := files.Floor(total) + (64 << 20)
		if _, err := os.Stat(filepath.Join(root, blob)); os.IsNotExist(err) {
			free += uint64(len(data))
		}
		return free, total, nil
	}
	files.WithDiskUsage(disk)(n.store)
	n.cold = n.store.WithColdTier(share, "", 1, n.Queue, coldClock, nil)
	n.cold.WorkerTarget = n.Queue.ColdTarget
	must(n.Blobs.Put(ctx, strings.NewReader(data), ref))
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
	// staging means the worker must fetch the input after demotion.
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
	if _, err := os.Stat(filepath.Join(root, blob)); !os.IsNotExist(err) {
		t.Fatalf("hot copy: %v", err)
	}
	must(c.Get(ctx, ref, filepath.Join(work, "read-back")))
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
