package dev

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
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

// Copy this test alone into the release checkout and build both dev test
// binaries. The release runs the worker until it receives the upgrade,
// then execs the current binary with the same ledger and live children.
type upgradeClient struct {
	*client.Client
	old   bool
	state string
}

func (c *upgradeClient) Checkin(ctx context.Context, in contract.Checkin) (contract.CheckinReply, error) {
	reply, err := c.Client.Checkin(ctx, in)
	if err != nil || len(in.Attempts) != 2 {
		return reply, err
	}
	for _, a := range in.Attempts {
		if !a.Started || a.Phase != contract.PhaseRunning || a.Ref.Attempt != 1 {
			return reply, nil
		}
		if !c.old && (!a.LiveTree || a.Cause != nil) {
			return reply, fmt.Errorf("missing supervision after upgrade for %v: %+v", a.Ref, a.Cause)
		}
	}
	if c.old {
		reply.Release = &contract.ReleaseTarget{Version: "v7-next"}
		return reply, nil
	}
	for _, a := range in.Attempts {
		if a.Ref.Job == os.Getenv("MYCE_FIXTURE_JOB") {
			dir := filepath.Join(c.state, "attempts", a.Ref.Job+"-1", "work")
			err = os.WriteFile(filepath.Join(dir, "finish"), nil, 0600)
		}
	}
	return reply, err
}

func runUpgradeWorker(t *testing.T, root string) {
	url := os.Getenv("MYCE_FIXTURE_QUEUE")
	c, err := client.New(client.Config{Queue: url, Token: "fixture"})
	if err != nil {
		t.Fatal(err)
	}
	if err := runtime.ReapInheritedChildren(); err != nil {
		t.Fatal(err)
	}
	state := filepath.Join(root, "state")
	node := contract.NodeConfig{Host: "scratch", Role: "node", Roles: []string{"worker"}, Queue: url,
		StateRoot: state, CacheRoot: filepath.Join(root, "cache"), Slice: os.Getenv("MYCE_FIXTURE_SLICE")}
	next := os.Getenv("MYCE_FIXTURE_HEAD")
	old := next != ""
	version := "v7-next"
	if old {
		version = "v7-release"
	}
	ctx, cancel := context.WithTimeout(t.Context(), 85*time.Second)
	defer cancel()
	err = RunWorker(ctx, WorkerConfig{Node: node, Version: version, Clock: contract.SystemClock{},
		API:    &upgradeClient{Client: c, old: old, state: state},
		Prober: probe.Fake(4, 16, nil), Transfer: files.NewTransfer(url, "fixture", nil),
		Upgrade: func(context.Context, contract.ReleaseTarget) error { return nil },
		Restart: func() error {
			if err := os.Unsetenv("MYCE_FIXTURE_HEAD"); err != nil {
				return err
			}
			return syscall.Exec(next, []string{next, "-test.run=^TestWorkerReleaseUpgrade$"}, os.Environ())
		}})
	if err != nil {
		t.Fatal(err)
	}
}

func TestWorkerReleaseUpgrade(t *testing.T) {
	if root := os.Getenv("MYCE_FIXTURE_ROOT"); root != "" {
		runUpgradeWorker(t, root)
		return
	}
	release := os.Getenv("MYCE_RELEASE_DEV_TEST")
	if release == "" {
		t.Skip("set MYCE_RELEASE_DEV_TEST to the release dev test binary containing this fixture")
	}
	root := t.TempDir()
	n, err := NewQueue(QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: contract.SystemClock{}, API: api.Options{Token: "fixture"}})
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	server := httptest.NewServer(n.Handler)
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	queueDone := make(chan error, 1)
	go func() { queueDone <- n.Run(ctx) }()
	defer func() {
		cancel()
		<-queueDone
	}()
	submit := func(name, script string, outputs map[string]string) string {
		t.Helper()
		j, err := n.Queue.Submit(ctx, contract.SubmitRequest{Spec: contract.Spec{Name: name, Project: "upgrade",
			Needs: contract.ResourceNeeds{Platform: contract.Platform{Required: []string{"cpu"}}, HostMemoryGB: 1, CPUCores: 1},
			Run:   contract.RunSpec{Command: []string{"sh", "-c", script}}, Outputs: outputs}})
		if err != nil {
			t.Fatal(err)
		}
		return j.ID
	}
	job := submit("completing", "for i in $(seq 1 900); do if test -e finish; then echo delivered > result.txt; exit 0; fi; sleep .1; done; exit 1", map[string]string{"result.txt": "result.txt"})
	service := submit("persistent", "trap '' TERM; exec sleep 90", nil)
	head, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	workerCtx, stopWorker := context.WithCancel(ctx)
	defer stopWorker()
	cmd := exec.CommandContext(workerCtx, release, "-test.run=^TestWorkerReleaseUpgrade$")
	cmd.Env = append(os.Environ(), "MYCE_FIXTURE_ROOT="+root, "MYCE_FIXTURE_QUEUE="+server.URL,
		"MYCE_FIXTURE_HEAD="+head, "MYCE_FIXTURE_JOB="+job)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		stopWorker()
		_ = cmd.Wait()
	}()
	await := func(id string, want contract.JobState) contract.Job {
		t.Helper()
		for {
			j, err := n.Queue.Job(ctx, id)
			if err != nil {
				t.Fatal(err)
			}
			if j.Losses != 0 || j.Starts > 1 || j.InfrastructureRetries != 0 || len(j.CustodyIssues) > 0 || j.State == contract.StateFailed {
				t.Fatalf("%s failed to survive upgrade: %s, %s, %+v, %+v", id, j.State, j.Reason, j.ExecutionCause, j.CustodyIssues)
			}
			if j.State == want && j.ReleaseConfirmed && j.Starts == 1 {
				t.Logf("%s %s, one start, no losses, release confirmed", id, j.State)
				return j
			}
			select {
			case <-ctx.Done():
				t.Fatalf("%s waiting for %s: %s %s", id, want, j.State, j.Reason)
			case <-time.After(100 * time.Millisecond):
			}
		}
	}
	result := await(job, contract.StateSucceeded)
	dest := filepath.Join(root, "result.txt")
	if err := files.NewTransfer(server.URL, "fixture", nil).Get(ctx, result.OutputRefs["result.txt"], dest); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(dest); err != nil || string(data) != "delivered\n" {
		t.Fatalf("result delivery: %q, %v", data, err)
	}
	if _, err := n.Queue.Cancel(ctx, service); err != nil {
		t.Fatal(err)
	}
	await(service, contract.StateCancelled)
}
