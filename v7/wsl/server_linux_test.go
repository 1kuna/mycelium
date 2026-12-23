package wsl

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/rpc"
	"net/rpc/jsonrpc"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"mycelium/v7/contract"
	"mycelium/v7/dev"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/probe"
	"mycelium/v7/worker"
)

type testRunner struct {
	contract.Runner
	starts                            int
	prepareErr, releaseErr, recordErr error
}

type testProcess struct {
	contract.Process
	custody contract.Custody
	done    chan contract.Exit
}

func (p *testProcess) Ref() contract.AttemptRef   { return p.custody.Ref }
func (p *testProcess) Custody() contract.Custody  { return p.custody }
func (p *testProcess) Started() (time.Time, bool) { return time.Time{}, false }
func (p *testProcess) Done() <-chan contract.Exit { return p.done }
func (p *testProcess) Thaw(bool) error            { return nil }
func (p *testProcess) Reading() (contract.AttemptReading, error) {
	return contract.AttemptReading{Ref: p.Ref(), Footprint: map[string]uint64{"ram": 1 << 26}, Clean: true}, nil
}

func (r *testRunner) Start(_ context.Context, s contract.ProcessSpec) (contract.Process, error) {
	if r.prepareErr != nil {
		return nil, r.prepareErr
	}
	p := &testProcess{custody: contract.Custody{Ref: s.Ref, Dirs: s.Dirs}}
	if s.Observe != nil {
		s.Observe(p)
	}
	if err := s.Record(p.Custody()); err != nil {
		r.recordErr = err
		return nil, err
	}
	if r.releaseErr != nil {
		return nil, r.releaseErr
	}
	r.starts++
	return p, nil
}

func (*testRunner) EmptyContainer(context.Context, contract.Container, bool) error { return nil }

func (r *testRunner) Adopt(context.Context, contract.Custody, io.Writer, int64) (contract.Process, error) {
	return nil, errors.New("no live process to adopt")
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
	return connectBridge(t, server)
}

func connectBridge(t *testing.T, server *rpc.Server) guestCall {
	t.Helper()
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
	call          guestCall
	stopAfterWait context.CancelFunc
	collected     context.CancelFunc
}

func (r guestRunner) Start(ctx context.Context, local contract.ProcessSpec) (contract.Process, error) {
	guest := local
	guest.Dirs = contract.AttemptDirs{Root: Mount + "/attempt"}
	guest.Logs, guest.Record = nil, nil
	c, err := startGuest(ctx, r.call, Begin{ID: "attempt", Spec: guest}, local)
	if err != nil {
		return nil, err
	}
	if r.stopAfterWait != nil {
		p := newProcess(ctx, r.call, contract.SystemClock{}, "attempt", c)
		p.watch(nil, 0)
		r.stopAfterWait()
	}
	// The worker stops after the watch has observed the refusal but before
	// the worker's attempt goroutine can journal it.
	return &testProcess{custody: c}, nil
}

func (guestRunner) EmptyContainer(context.Context, contract.Container, bool) error { return nil }

func (r guestRunner) Adopt(ctx context.Context, c contract.Custody, _ io.Writer, _ int64) (contract.Process, error) {
	guest := c
	guest.Group = strings.TrimPrefix(c.Group, groupPrefix)
	guest.Dirs = contract.AttemptDirs{Root: Mount + "/attempt"}
	if err := r.call(ctx, "Adopt", Resume{"restart", guest}, new(bool)); err != nil {
		return nil, err
	}
	p := newProcess(ctx, r.call, contract.SystemClock{}, "restart", c)
	p.watch(nil, 0)
	return p, nil
}

func (r guestRunner) AcknowledgeExit(ctx context.Context, id string) error {
	err := r.call(ctx, "Forget", id, new(bool))
	if err == nil && r.collected != nil {
		r.collected()
	}
	return err
}

type settlement struct {
	contract.Queue
	released  chan contract.AttemptReport
	completed chan contract.AttemptResult
}

func (s settlement) Complete(ctx context.Context, res contract.AttemptResult) error {
	err := s.Queue.Complete(ctx, res)
	if err == nil && s.completed != nil {
		select {
		case s.completed <- res:
		case <-ctx.Done():
		}
	}
	return err
}

func (s settlement) Checkin(ctx context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	reply, err := s.Queue.Checkin(ctx, c)
	if err != nil {
		return reply, err
	}
	for _, d := range reply.Directives {
		for _, a := range c.Attempts {
			if s.released != nil && d.Action == contract.ActRelease && d.Ref == a.Ref && a.Phase == contract.PhaseRefused {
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

// Hold local custody open until a heartbeat pairs a real bridge reading
// with the increase in host or guest memory use during preparation.
type preparingGuest struct {
	guestRunner
	paired chan struct{}
	ctx    context.Context
}

func (g preparingGuest) Start(ctx context.Context, s contract.ProcessSpec) (contract.Process, error) {
	record := s.Record
	s.Record = func(c contract.Custody) error {
		select {
		case <-g.paired:
			return record(c)
		case <-g.ctx.Done():
			return g.ctx.Err()
		}
	}
	return g.guestRunner.Start(ctx, s)
}

type guestProbe struct {
	contract.Prober
	short string
}

func (p guestProbe) Inventory(ctx context.Context) (contract.Inventory, error) {
	inv, err := p.Prober.Inventory(ctx)
	inv.Lanes = []contract.ExecutionLane{{Kind: inv.Kind, RAMPool: RAMPool}}
	return inv, err
}

func (p guestProbe) Sample(ctx context.Context, procs []contract.Process, memory func(contract.Sample)) (contract.Sample, error) {
	return p.Prober.Sample(ctx, procs, func(s contract.Sample) { memory(p.withGuest(s, procs)) })
}

func (p guestProbe) withGuest(s contract.Sample, procs []contract.Process) contract.Sample {
	s.Pools = append(s.Pools, contract.Pool{Name: RAMPool, CapacityBytes: 4 << 30, FreeBytes: 4 << 30})
	if len(procs) > 0 {
		for i, pool := range s.Pools {
			if pool.Name == p.short {
				s.Pools[i].FreeBytes = 1<<30 - 1<<26 - 1
			}
		}
	}
	return s
}

type guestAdmission struct {
	contract.WorkerAPI
	paired  chan struct{}
	cancel  context.CancelFunc
	offered bool
	refusal contract.AttemptReport
}

func (a *guestAdmission) Checkin(_ context.Context, c contract.Checkin) (contract.CheckinReply, error) {
	r := contract.CheckinReply{CustodyProofs: true, Period: 100 * time.Millisecond, Binding: &contract.CheckinBinding{
		Cluster: "test", Term: 1, Machine: c.Machine, Session: c.Session, Round: c.Round, Ledger: c.Ledger,
	}}
	if !a.offered && c.Sample.Sequence > 0 && !c.Sample.MemoryStale {
		a.offered = true
		ref := contract.AttemptRef{Job: "guest", Attempt: 1}
		r.Directives = []contract.Directive{{Action: contract.ActStart, Ref: ref, Launch: &contract.Launch{
			Ref: ref, Project: "test", Command: []string{"true"}, Logs: "none", Cores: 1,
			Variant:   contract.Variant{Target: contract.ExecutionTarget{OS: "linux", Platform: "cpu"}},
			PlannedOn: contract.PlanSample{Session: c.Session, Sequence: c.Sample.Sequence},
			Expected:  map[string]uint64{"ram": 1 << 30, RAMPool: 1 << 30},
		}}}
	}
	for _, reading := range c.Sample.Attempts {
		if reading.Footprint["ram"] == 1<<26 && reading.Footprint[RAMPool] == 1<<26 {
			select {
			case <-a.paired:
			default:
				close(a.paired)
			}
		}
	}
	for _, attempt := range c.Attempts {
		if attempt.Phase == contract.PhaseRefused {
			a.refusal = attempt
			a.cancel()
		}
	}
	return r, nil
}

func TestGuestReservationDuringPrepare(t *testing.T) {
	for _, short := range []string{"ram", RAMPool} {
		t.Run(short, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			server := &testRunner{}
			api := &guestAdmission{paired: make(chan struct{}), cancel: cancel}
			runner := preparingGuest{guestRunner: guestRunner{call: bridge(t, server), stopAfterWait: cancel}, paired: api.paired, ctx: ctx}
			sweep := files.NewSweeper(0)
			transfer := files.NewTransfer("", "", nil)
			cache := t.TempDir()
			err := worker.Run(ctx, worker.Config{
				Cluster: "test", Node: contract.NodeConfig{Host: "worker", StateRoot: t.TempDir(), CacheRoot: cache},
				API: api, Runner: runner, Clock: contract.SystemClock{}, Prober: guestProbe{probe.Fake(4, 8, nil), short},
				Envs: env.New(filepath.Join(cache, "env"), sweep, runner), Sweeper: sweep, Transfer: transfer,
				Stager: files.NewStager(filepath.Join(cache, "inputs"), "", transfer, sweep), Collect: files.Collect,
				Publish: func(contract.AttemptRef, string, string) worker.Publisher { return nil },
			})
			if err != nil || server.starts != 0 || !api.refusal.Cause.ReservationSuperseded() || api.refusal.RefusedSequence == 0 {
				t.Fatalf("guest missed newer %s reading before release: err=%v starts=%d report=%+v", short, err, server.starts, api.refusal)
			}
		})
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
		guest := recorded
		guest.Group = strings.TrimPrefix(guest.Group, groupPrefix)
		guest.Dirs = req.Spec.Dirs
		other := guest
		other.Birth = "different"
		if err := call(ctx, "Adopt", Resume{"wrong", other}, new(bool)); err == nil {
			t.Fatal("a different process inherited the failure")
		}
		for _, id := range []string{"new", "latest"} {
			if err := call(ctx, "Adopt", Resume{id, guest}, new(bool)); err != nil {
				t.Fatal(err)
			}
		}
		if err := call(ctx, "Forget", "latest", new(bool)); err != nil {
			t.Fatal(err)
		}
		for _, id := range []string{req.ID, "new", "latest"} {
			if err := call(ctx, "Wait", id, new(contract.Exit)); err == nil {
				t.Fatalf("collected failure still present under %s", id)
			}
		}
	})
}

func TestWorkerRestartBeforeGuestFailureCollection(t *testing.T) {
	want := contract.Cause{Operation: "launch", Class: "host", Code: contract.CauseMemoryHeadroom, Reason: "worker memory is full"}
	r := &testRunner{releaseErr: &contract.CauseError{Cause: want}}
	b := &Server{runner: r, decisions: map[string]*decision{}, processes: map[string]contract.Process{}}
	server := rpc.NewServer()
	if err := server.RegisterName("Guest", b); err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	clock := contract.SystemClock{}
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
	first, stop := context.WithCancel(ctx)
	defer stop()
	cfg := dev.WorkerConfig{
		Node:  contract.NodeConfig{Host: "worker", StateRoot: filepath.Join(root, "state"), CacheRoot: filepath.Join(root, "cache")},
		Clock: clock, Prober: probe.Fake(4, 8, nil), Transfer: files.NewTransfer("", "", nil),
		API: node.Queue, Runner: guestRunner{call: connectBridge(t, server), stopAfterWait: stop},
		Bound: func() {
			if err := node.Queue.Tick(ctx); err != nil {
				t.Error(err)
			}
		},
	}
	if err := dev.RunWorker(first, cfg); err != nil {
		t.Fatal(err)
	}
	restarted, settled := context.WithCancel(ctx)
	defer settled()
	restartCall := connectBridge(t, server)
	checkJournal := func(ctx context.Context, method string, in, out any) error {
		if method == "Forget" {
			data, err := os.ReadFile(filepath.Join(cfg.Node.StateRoot, "custody", job.ID+"-1.json"))
			if err != nil {
				return err
			}
			var journal struct {
				Result      *contract.AttemptResult `json:"result"`
				ExitReceipt string                  `json:"exit_receipt"`
			}
			if err := json.Unmarshal(data, &journal); err != nil {
				return err
			}
			if journal.ExitReceipt != in || journal.Result == nil || journal.Result.Cause == nil || *journal.Result.Cause != want {
				return errors.New("bridge collection preceded the exact durable refusal")
			}
		}
		return restartCall(ctx, method, in, out)
	}
	completed := make(chan contract.AttemptResult, 1)
	cfg.API = settlement{Queue: node.Queue, completed: completed}
	cfg.Runner = guestRunner{call: checkJournal, collected: settled}
	cfg.Bound = nil
	if err := dev.RunWorker(restarted, cfg); err != nil {
		t.Fatal(err)
	}
	select {
	case res := <-completed:
		if res.Ref.Job != job.ID || res.Cause == nil || *res.Cause != want || res.StartedAt != nil {
			t.Fatalf("settlement after restart: %+v, cause %+v", res, res.Cause)
		}
	default:
		t.Fatal("the queue did not settle the recovered refusal")
	}
	if err := restartCall(ctx, "Wait", "restart", new(contract.Exit)); err == nil {
		t.Fatal("the guest retained the journaled refusal")
	}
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

func TestMissingGuestConfirmRetainsExactExit(t *testing.T) {
	for _, ownerDeadline := range []bool{true, false} {
		t.Run(fmt.Sprintf("owner_deadline=%t", ownerDeadline), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx := t.Context()
				want := "launch_unavailable"
				if ownerDeadline {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, time.Minute/2)
					defer cancel()
					want = "start_deadline_exceeded"
				}
				r := &testRunner{}
				b := &Server{runner: r, decisions: map[string]*decision{}, processes: map[string]contract.Process{}}
				req := Begin{ID: "start", Spec: contract.ProcessSpec{
					Ref: contract.AttemptRef{Job: "job", Attempt: 1}, Dirs: contract.AttemptDirs{Root: Mount + "/attempts/job-1"},
				}}
				call := func(ctx context.Context, method string, in, out any) error {
					switch method {
					case "Begin":
						return b.Begin(in.(Begin), out.(*Prepared))
					case "Confirm":
						// The bridge reconnects after the owner's deadline, or
						// the host loses the pipe. Neither Confirm is delivered.
						if ownerDeadline {
							<-ctx.Done()
							return ctx.Err()
						}
						return io.EOF
					default:
						t.Fatalf("unexpected call: %s", method)
						return nil
					}
				}
				var recorded contract.Custody
				local := contract.ProcessSpec{Record: func(c contract.Custody) error { recorded = c; return nil }}
				c, err := startGuest(ctx, call, req, local)
				if err != nil || c != recorded || c.Ref != req.Spec.Ref {
					t.Fatalf("lost local custody: %+v, %v", c, err)
				}
				var first, adopted contract.Exit
				if err := b.Wait(req.ID, &first); err != nil || first.Cause == nil || first.Cause.Code != want || r.starts != 0 {
					t.Fatalf("missing guest refusal %s: %+v, %v, starts=%d", want, first, err, r.starts)
				}
				c.Dirs, c.Group = req.Spec.Dirs, strings.TrimPrefix(c.Group, groupPrefix)
				if err := b.Adopt(Resume{"restart", c}, new(bool)); err != nil {
					t.Fatal(err)
				}
				if err := b.Wait("restart", &adopted); err != nil || adopted != first {
					t.Fatalf("restart lost the exact guest exit: %+v, %v", adopted, err)
				}
				if err := b.Forget("restart", new(bool)); err != nil {
					t.Fatal(err)
				}
				if err := b.Wait("restart", new(contract.Exit)); err == nil {
					t.Fatal("collected guest exit is still retained")
				}
			})
		})
	}
}
