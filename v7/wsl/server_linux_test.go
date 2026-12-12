package wsl

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/rpc"
	"net/rpc/jsonrpc"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/files"
	"mycelium/v7/probe"
)

type testRunner struct {
	contract.Runner
	starts                            int
	prepareErr, releaseErr, recordErr error
}

type testProcess struct{ contract.Process }

func (r *testRunner) Start(_ context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if r.prepareErr != nil {
		return nil, r.prepareErr
	}
	if err := s.Record(contract.Custody{Ref: s.Ref, Dirs: s.Dirs}); err != nil {
		r.recordErr = err
		return nil, err
	}
	if r.releaseErr != nil {
		return nil, r.releaseErr
	}
	r.starts++
	return &testProcess{}, nil
}

// Exercise net/rpc's actual JSON codec. A direct Server call would preserve
// Go error types even if the wire lost every field of a refusal.
func bridge(t *testing.T, r *testRunner) guestCall {
	t.Helper()
	b := &Server{runner: r, decisions: map[string]*decision{}, processes: map[string]contract.Process{}}
	server := rpc.NewServer()
	if err := server.RegisterName("Guest", b); err != nil {
		t.Fatal(err)
	}
	clientEnd, serverEnd := net.Pipe()
	go server.ServeCodec(jsonrpc.NewServerCodec(serverEnd))
	client := jsonrpc.NewClient(clientEnd)
	t.Cleanup(func() { client.Close() })
	return func(_ context.Context, method string, in, out any) error {
		return client.Call("Guest."+method, in, out)
	}
}

type guestRunner struct {
	contract.Runner
	call guestCall
}

func (r guestRunner) Start(ctx context.Context, local contract.ProcessSpec) (contract.Process, error) {
	guest := local
	guest.Dirs = contract.AttemptDirs{Root: Mount + "/attempt"}
	guest.Logs, guest.Record = nil, nil
	_, err := startGuest(ctx, r.call, Begin{ID: "attempt", Spec: guest}, local)
	return nil, err
}

type settlement struct {
	contract.Queue
	released chan contract.AttemptReport
}

func (s settlement) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	reply, err := s.Queue.Checkin(ctx, c)
	if err != nil {
		return reply, err
	}
	for _, d := range reply.Directives {
		for _, a := range c.Attempts {
			if d.Action == contract.ActRelease && d.Ref == a.Ref && a.Phase == contract.PhaseRefused {
				select {
				case s.released <- a:
				case <-ctx.Done():
				}
			}
		}
	}
	return reply, nil
}

func TestGuestRefusalReachesSettlement(t *testing.T) {
	clock := contract.SystemClock{}
	root := t.TempDir()
	node, err := dev.NewQueue(dev.QueueConfig{DB: filepath.Join(root, "queue.db"), Clock: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer node.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	job, err := node.Queue.Submit(ctx, contract.SubmitRequest{Spec: contract.Spec{
		Name: "guest", Project: "test", Run: contract.RunSpec{Command: []string{"true"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	want := contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseDiskHeadroom, Reason: "worker disk is full"}
	call := bridge(t, &testRunner{prepareErr: &contract.CauseError{Cause: want, Err: errors.New("private path")}})
	api := settlement{Queue: node.Queue, released: make(chan contract.AttemptReport, 1)}
	done := make(chan error, 1)
	go func() {
		done <- dev.RunWorker(ctx, dev.WorkerConfig{
			Node: contract.NodeConfig{Host: "worker", StateRoot: filepath.Join(root, "state"), CacheRoot: filepath.Join(root, "cache")},
			API:  api, Clock: clock, Runner: guestRunner{call: call}, Prober: probe.Fake(4, 8, nil),
			Transfer: files.NewTransfer("", "", nil),
			Bound: func() {
				if err := node.Queue.Tick(ctx); err != nil {
					t.Error(err)
				}
			},
		})
	}()
	select {
	case a := <-api.released:
		cancel()
		<-done
		if a.Ref.Job != job.ID || a.Started || a.Cause == nil || *a.Cause != want {
			t.Fatalf("queue settled a different refusal: %+v, cause %+v", a, a.Cause)
		}
	case err := <-done:
		t.Fatalf("worker stopped before the queue settled the refusal: %v", err)
	}
}

func TestLaunchCauseOverBridge(t *testing.T) {
	ctx := t.Context()
	req := Begin{ID: "attempt", Spec: contract.ProcessSpec{
		Ref:  contract.AttemptRef{Job: "job", Attempt: 1},
		Dirs: contract.AttemptDirs{Root: Mount + "/attempts/job-1"},
	}}
	want := contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseDiskHeadroom, Reason: "the worker ran out of disk space during launch"}
	failure := fmt.Errorf("private wrapper: %w", &contract.CauseError{Cause: want, Err: errors.New("private path")})
	check := func(t *testing.T, err error) {
		t.Helper()
		var refusal *contract.CauseError
		if !errors.As(err, &refusal) || refusal.Cause != want || strings.Contains(err.Error(), "private") {
			t.Fatalf("bridge lost the public cause or exposed private text: %v", err)
		}
	}
	t.Run("guest preparation", func(t *testing.T) {
		call := bridge(t, &testRunner{prepareErr: failure})
		local := contract.ProcessSpec{Record: func(contract.Custody) error {
			t.Fatal("attempted to record a refused launch")
			return nil
		}}
		_, err := startGuest(ctx, call, req, local)
		check(t, err)
		// A worker from before cause reporting must see an RPC failure.
		var legacy contract.Custody
		if err := call(ctx, "Begin", req, &legacy); err == nil || strings.Contains(err.Error(), "private") {
			t.Fatalf("legacy refusal: %v", err)
		}
	})
	t.Run("worker custody", func(t *testing.T) {
		r := &testRunner{}
		call := bridge(t, r)
		local := contract.ProcessSpec{Record: func(contract.Custody) error { return failure }}
		if _, err := startGuest(ctx, call, req, local); err != failure || r.starts != 0 {
			t.Fatalf("record returned %v, starts=%d", err, r.starts)
		}
		check(t, r.recordErr)
	})
	t.Run("guest release after commit", func(t *testing.T) {
		r := &testRunner{releaseErr: failure}
		call := bridge(t, r)
		var recorded contract.Custody
		local := contract.ProcessSpec{Record: func(c contract.Custody) error { recorded = c; return nil }}
		c, err := startGuest(ctx, call, req, local)
		if err != nil || c.Ref != req.Spec.Ref || c != recorded || r.starts != 0 {
			t.Fatalf("committed custody lost: %+v, %v, starts=%d", c, err, r.starts)
		}
		for range 2 {
			var exit contract.Exit
			if err := call(ctx, "Wait", req.ID, &exit); err != nil || exit.Cause == nil || *exit.Cause != want || exit.Code != 125 {
				t.Fatalf("settled exit %+v, %v", exit, err)
			}
		}
		if err := call(ctx, "Forget", req.ID, new(bool)); err != nil {
			t.Fatal(err)
		}
		if err := call(ctx, "Wait", req.ID, new(contract.Exit)); err == nil {
			t.Fatal("collected launch still present")
		}
	})
}

func TestConfirmReplayRetainsExactProcess(t *testing.T) {
	r := &testRunner{}
	b := &Server{runner: r, decisions: map[string]*decision{}, processes: map[string]contract.Process{}}
	s := contract.ProcessSpec{Ref: contract.AttemptRef{Job: "job", Attempt: 1}, Dirs: contract.AttemptDirs{Root: Mount + "/attempts/job-1"}}
	var custody Prepared
	if err := b.Begin(Begin{ID: "start", Spec: s}, &custody); err != nil || custody.Ref != s.Ref {
		t.Fatalf("begin returned custody %+v and error %v", custody, err)
	}
	if r.starts != 0 {
		t.Fatal("process started before confirmation")
	}
	for range 2 {
		var committed bool
		if err := b.Confirm(Confirm{ID: "start", Commit: true}, &committed); err != nil || !committed {
			t.Fatalf("confirmation returned %v and error %v", committed, err)
		}
	}
	if r.starts != 1 {
		t.Fatalf("replayed confirmation launched %d processes", r.starts)
	}
	if err := b.Begin(Begin{ID: "aborted", Spec: s}, &custody); err != nil {
		t.Fatal(err)
	}
	if err := b.Confirm(Confirm{ID: "aborted"}, new(bool)); err == nil {
		t.Fatal("aborted start succeeded")
	}
	if _, err := b.process("aborted"); err == nil || r.starts != 1 {
		t.Fatalf("aborted start changed custody: starts=%d, err=%v", r.starts, err)
	}
}
