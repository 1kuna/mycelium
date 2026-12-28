//go:build darwin || linux

// Package dev is `myce dev -- CMD`: a disposable queue on a loopback port
// with fake-device workers, the real API, worker and command runner, and a
// clock that tests can advance. The command runs with MYCE_QUEUE and
// MYCE_TOKEN pointing at it; everything is removed when it exits.
package dev

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/client"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/files"
	"mycelium/v7/install"
	"mycelium/v7/localfs"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
)

// Options is one dev session's queue and workers.
type Options struct {
	Root     string // disposable state directory
	Token    string
	Clock    *Clock
	Workers  int
	Cards    int     // per fake worker
	MemoryGB float64 // per fake worker, and per card
	Unified  bool    // fake unified memory on one worker
	Dev      http.Handler
	Joining  string // TLS fingerprint; empty without app invitations
}

// Running is a started dev queue: the handler to serve, the workers to run
// against its address until ctx ends, and the queue's close.
type Running struct {
	Handler http.Handler
	Workers func(ctx context.Context, queue string) error
	Close   func() error
}

// start builds the queue, API and workers from the shared assemblies
// (NewQueue, RunWorker) with fake inventory and the dev clock.
func start(o Options) (Running, error) {
	return startWithWorker(o, RunWorker)
}

func startWithWorker(o Options, runWorker func(context.Context, WorkerConfig) error) (Running, error) {
	// A test can lose a machine: its worker and commands end unreported.
	lose := make([]context.CancelFunc, o.Workers)
	dev := http.NewServeMux()
	if o.Dev != nil {
		dev.Handle("/", o.Dev)
	}
	dev.HandleFunc("POST /api/dev/workers/{name}/lose", func(w http.ResponseWriter, r *http.Request) {
		for i := range lose {
			if r.PathValue("name") == workerName(i) {
				lose[i]()
				fmt.Fprintln(w, "{}")
				return
			}
		}
		http.NotFound(w, r)
	})
	options := api.Options{Token: o.Token, Dev: dev, Release: Version, Fingerprint: o.Joining}
	cfg := QueueConfig{DB: filepath.Join(o.Root, "queue", "queue.db"), Clock: o.Clock, Retention: core.DefaultFileRetention,
		NotifyAllow: []string{"127.0.0.0/8", "::1"}, API: options}
	n, err := NewQueue(cfg)
	if err != nil {
		return Running{}, err
	}
	if o.Joining != "" {
		options.Join, options.Fleet = install.Handlers(n.Queue, o.Joining, o.Token, nil)
		n.Handler = n.HandlerWith(options)
	}
	runCtx, stop := context.WithCancel(context.Background())
	ran := make(chan error, 1)
	go func() { ran <- n.Run(runCtx) }()
	contexts := make([]context.Context, o.Workers)
	workCtx, stopWorkers := context.WithCancel(context.Background())
	for i := range contexts {
		contexts[i], lose[i] = context.WithCancel(workCtx)
	}
	workers := func(ctx context.Context, queue string) error {
		defer stopWorkers()
		defer context.AfterFunc(ctx, stopWorkers)()
		c, err := client.New(client.Config{Queue: queue, Token: o.Token})
		if err != nil {
			return err
		}
		errs := make(chan error, o.Workers)
		for i := range o.Workers {
			name := workerName(i)
			ctx := contexts[i]
			root := filepath.Join(o.Root, "workers", name)
			node := contract.NodeConfig{Host: name, Roles: []string{"worker"}, Queue: queue, Role: "node",
				StateRoot: filepath.Join(root, "state"), CacheRoot: filepath.Join(root, "cache")}
			devices := slices.Repeat([]probe.FakeDevice{{Platform: "fake", MemoryGB: o.MemoryGB, Unified: o.Unified && i == 0}}, max(1, o.Cards))
			prober := probe.Fake(goruntime.NumCPU(), o.MemoryGB, devices)
			go func() {
				// Each worker has its own transfer, as each machine's process does.
				err := runWorker(ctx, WorkerConfig{Node: node, API: c, Transfer: files.NewTransfer(queue, o.Token, nil), Prober: prober,
					Clock: o.Clock, Version: Version, disposable: true})
				if err != nil {
					if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
						// Explicitly losing one fake machine must leave its siblings running.
						err = nil
					} else {
						err = fmt.Errorf("%s: %w", name, err)
						stopWorkers()
					}
				}
				errs <- err
			}()
		}
		var all []error
		for range o.Workers {
			all = append(all, <-errs)
		}
		return errors.Join(all...)
	}
	closeAll := func() error {
		stop()
		return errors.Join(<-ran, n.Close())
	}
	return Running{Handler: n.Handler, Workers: workers, Close: closeAll}, nil
}

func workerName(i int) string { return fmt.Sprintf("fake-%d", i+1) }

// Version is this binary's release, shown as the dev queue's release.
var Version = "dev"

// Session runs one dev command and returns its exit code: the command's
// own, 130 when interrupted.
func Session(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	code, err := session(ctx, args, stdin, stdout, stderr)
	if err != nil {
		fmt.Fprintln(stderr, err)
	}
	return code
}

func session(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	return sessionWithStart(ctx, args, stdin, stdout, stderr, start)
}

func sessionWithStart(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, start func(Options) (Running, error)) (code int, returned error) {
	return sessionWithListener(ctx, args, stdin, stdout, stderr, start, net.Listen)
}

func sessionWithListener(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, start func(Options) (Running, error), listen func(string, string) (net.Listener, error)) (code int, returned error) {
	const usage = "usage: myce dev [--workers N] [--fake-cards N] [--fake-memory-gb GB] [--fake-unified-memory] [--joining] -- COMMAND [ARG...]"
	f := flag.NewFlagSet("dev", flag.ContinueOnError)
	f.SetOutput(stderr)
	o := Options{Clock: &Clock{}}
	f.IntVar(&o.Workers, "workers", 2, "fake workers")
	f.IntVar(&o.Cards, "fake-cards", 1, "cards per fake worker")
	f.Float64Var(&o.MemoryGB, "fake-memory-gb", 8, "memory per fake worker, and per card, in GiB")
	f.BoolVar(&o.Unified, "fake-unified-memory", false, "simulate unified GPU memory on one fake worker")
	withJoining := f.Bool("joining", false, "serve pinned TLS invites for testing the personal app")
	if err := f.Parse(args); err != nil {
		return 2, err
	}
	cmdArgs := f.Args()
	if dash := len(args) - len(cmdArgs); dash == 0 || args[dash-1] != "--" || len(cmdArgs) == 0 || o.Workers < 1 || o.Cards < 1 || o.MemoryGB <= 0 {
		return 2, errors.New(usage)
	}
	root, err := os.MkdirTemp("", "myce-dev-")
	if err != nil {
		return 1, err
	}
	defer func() {
		// A disposable worker can stop with an unconfirmed private result.
		// Its overlay work directory may have no owner permissions.
		if err := localfs.RemoveTree(root); err != nil {
			returned = errors.Join(returned, fmt.Errorf("remove the temporary dev session: %w", err))
			if code == 0 {
				code = 1
			}
		}
	}()
	o.Root, o.Token, o.Dev = root, rand.Text(), o.Clock.Handler()
	var cert tls.Certificate
	if *withJoining {
		cert, o.Joining, err = install.TemporaryIdentity(root)
		if err != nil {
			return 1, err
		}
	}
	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()
	running, err := start(o)
	if err != nil {
		return 1, fmt.Errorf("dev queue: %w", err)
	}
	ln, err := listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 1, errors.Join(err, running.Close())
	}
	queue := "http://" + ln.Addr().String()
	server := &http.Server{Handler: running.Handler}
	commandCtx, stopCommand := context.WithCancelCause(ctx)
	defer stopCommand(nil)
	serve := func(ln net.Listener) {
		go func() {
			if err := server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				stopCommand(fmt.Errorf("dev listener: %w", err))
			}
		}()
	}
	serve(ln)
	joining := ""
	if *withJoining {
		tlsLn, err := listen("tcp", "127.0.0.1:0")
		if err != nil {
			return 1, errors.Join(err, server.Close(), running.Close())
		}
		joining = "https://" + tlsLn.Addr().String()
		serve(tls.NewListener(tlsLn, &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{cert}}))
	}
	workCtx, stopWork := context.WithCancel(context.Background())
	workDone := make(chan error, 1)
	go func() {
		defer close(workDone)
		err := running.Workers(workCtx, queue)
		if err != nil {
			stopCommand(fmt.Errorf("dev workers stopped: %w", err))
		}
		workDone <- err
	}()
	defer func() {
		stopWork()
		<-workDone
		returned = errors.Join(returned, server.Close(), running.Close())
		if returned != nil && code == 0 {
			code = 1
		}
	}()
	if err := ready(commandCtx, queue, o.Token, o.Workers, workDone); err != nil {
		if ctx.Err() != nil {
			return 130, nil
		}
		if cause := context.Cause(commandCtx); cause != nil {
			return 1, cause
		}
		return 1, fmt.Errorf("dev workers did not become ready: %w", err)
	}
	fmt.Fprintf(stdout, "Mycelium dev: temporary local queue · %d fake workers · stops when the command exits\n", o.Workers)
	childCode, err := runChild(commandCtx, cmdArgs, queue, joining, o, stdin, stdout, stderr)
	if cause := context.Cause(commandCtx); cause != nil && ctx.Err() == nil {
		return 1, cause
	}
	return childCode, err
}

// ready waits until every fake worker has checked in.
func ready(ctx context.Context, queue, token string, workers int, done <-chan error) error {
	c, err := client.New(client.Config{Queue: queue, Token: token, RetryOutput: io.Discard})
	if err != nil {
		return err
	}
	for {
		var st contract.CompactStatus
		if err := c.Call(ctx, http.MethodGet, "/api/status?sections=machines", nil, &st); err != nil {
			return err
		}
		if len(st.Machines) >= workers {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-done:
			if err == nil {
				return errors.New("workers stopped before checking in")
			}
			return fmt.Errorf("workers stopped: %w", err)
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// runChild runs the command in its own process group, in the terminal's
// foreground when it has one. Only this dev session supplies MYCE_* variables.
func runChild(ctx context.Context, args []string, queue, joining string, o Options, stdin io.Reader, stdout, stderr io.Writer) (int, error) {
	cmd, err := runtime.DevCommand(args)
	if err != nil {
		return 127, err
	}
	cmd.Stdin, cmd.Stdout, cmd.Stderr = stdin, stdout, stderr
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "MYCE_") {
			cmd.Env = append(cmd.Env, kv)
		}
	}
	cmd.Env = append(cmd.Env, contract.EnvQueue+"="+queue, contract.EnvToken+"="+o.Token, contract.EnvDevSessionRoot+"="+o.Root)
	if joining != "" {
		cmd.Env = append(cmd.Env, "MYCE_DEV_JOINING="+joining)
	}
	// The command supervisor owns the group. Cancellation and harness
	// death both close its control pipe, independent of command stdin.
	control, lifetime, err := os.Pipe()
	if err != nil {
		return 1, err
	}
	defer control.Close()
	defer lifetime.Close()
	cmd.ExtraFiles = []*os.File{control}
	cmd.WaitDelay = time.Second // bound inherited pipes after a killed helper
	stop := context.AfterFunc(ctx, func() { lifetime.Close() })
	defer stop()
	err = cmd.Run()
	if ctx.Err() != nil {
		return 130, nil
	}
	var exited *exec.ExitError
	switch {
	case err == nil:
		return 0, nil
	case errors.As(err, &exited) && exited.ExitCode() > 0:
		return exited.ExitCode(), nil
	case errors.As(err, &exited):
		if ws, ok := exited.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			return 128 + int(ws.Signal()), nil
		}
	}
	return 1, err
}

// Clock is the dev clock: real elapsed time plus an advance-only offset, so
// a dev session runs at normal speed and a test can jump past a deadline.
type Clock struct {
	mu     sync.Mutex
	offset time.Duration
	timers map[*timer]struct{}
}

type timer struct {
	at   time.Time
	ch   chan time.Time
	real *time.Timer
}

var _ contract.Clock = (*Clock)(nil)

func (c *Clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return time.Now().Add(c.offset)
}

// After fires after d of real time, or sooner when an advance passes it.
func (c *Clock) After(d time.Duration) <-chan time.Time {
	t := &timer{ch: make(chan time.Time, 1)}
	c.mu.Lock()
	defer c.mu.Unlock()
	t.at = time.Now().Add(c.offset).Add(d)
	if c.timers == nil {
		c.timers = make(map[*timer]struct{})
	}
	c.timers[t] = struct{}{}
	t.real = time.AfterFunc(max(d, 0), func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		if _, pending := c.timers[t]; pending {
			delete(c.timers, t)
			t.ch <- time.Now().Add(c.offset)
		}
	})
	return t.ch
}

// Advance moves the clock forward and fires every timer it passes.
func (c *Clock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.offset += d
	now := time.Now().Add(c.offset)
	for t := range c.timers {
		if !t.at.After(now) {
			delete(c.timers, t)
			t.real.Stop()
			t.ch <- now
		}
	}
	return now
}

// maxAdvance bounds one request so repeated advances cannot overflow.
const maxAdvance = 90 * 24 * time.Hour

// Handler serves POST /api/dev/clock/advance {"seconds": S} -> {"now": T}.
func (c *Clock) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /api/dev/clock/advance", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Seconds float64 `json:"seconds"`
		}
		w.Header().Set("Content-Type", "application/json")
		if json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<10)).Decode(&req) != nil || math.IsNaN(req.Seconds) || req.Seconds <= 0 || req.Seconds > maxAdvance.Seconds() {
			w.WriteHeader(http.StatusBadRequest)
			json.NewEncoder(w).Encode(contract.APIError{Code: contract.CodeRequestInvalid, Message: "seconds must be positive and at most 90 days"})
			return
		}
		json.NewEncoder(w).Encode(map[string]time.Time{"now": c.Advance(time.Duration(req.Seconds * float64(time.Second)))})
	})
	return m
}
