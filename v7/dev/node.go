//go:build darwin || linux

package dev

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/author"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/learn"
	"mycelium/v7/plan"
	"mycelium/v7/runtime"
	"mycelium/v7/worker"
)

// The queue and worker assemblies. `myce queue`, `myce join` and `myce dev`
// all build from these, so a dev session runs exactly the pieces the fleet
// runs; only the clock, the inventory and the listener differ.

// QueueConfig is one queue node.
type QueueConfig struct {
	DB          string // the queue database; the file store sits beside it
	Clock       contract.Clock
	Retention   time.Duration // file retention, MY-47's 72 h by default; 0 keeps everything
	NASRoot     string        // accepted checkpoints are mirrored here, when set
	Hook        string        // health hook executable
	NotifyAllow []string      // receivers besides public HTTPS
	API         api.Options
}

// QueueNode is a running queue authority and its HTTP surface.
type QueueNode struct {
	Queue   *core.Queue
	Blobs   contract.Blobs
	Handler http.Handler
	cfg     QueueConfig
}

// NewQueue opens the queue database at cfg.DB and the file store beside it.
func NewQueue(cfg QueueConfig) (*QueueNode, error) {
	root := filepath.Dir(cfg.DB)
	if err := os.MkdirAll(root, 0o700); err != nil {
		return nil, err
	}
	n := &QueueNode{cfg: cfg}
	ctx := context.Background()
	// Placed bytes are indexed so an upload no job names is condemned too.
	blobs, err := files.OpenStore(root, 0, files.OnStored(func(ref contract.FileRef) {
		if n.Queue != nil {
			n.Queue.FileStored(ctx, ref)
		}
	}))
	if err != nil {
		return nil, err
	}
	q, err := core.Open(core.Config{
		DB: cfg.DB, Clock: cfg.Clock, Blobs: blobs,
		Planner: plan.New(), Learn: learn.Build, Variants: env.Variants, Register: env.Register,
		LegacyFingerprint: author.LegacyFingerprint,
		FileRetention:     cfg.Retention,
	})
	if err != nil {
		return nil, err
	}
	n.Queue, n.Blobs = q, blobs
	n.Handler = n.HandlerWith(cfg.API)
	return n, nil
}

// HandlerWith is the queue's HTTP surface with o's options, the advice
// functions and the notify allow-list filled in. The queue role uses it to
// add the install handlers, which need the open queue.
func (n *QueueNode) HandlerWith(o api.Options) http.Handler {
	o.Resolve, o.Portability, o.NotifyAllow = env.Resolve, env.Portability, n.cfg.NotifyAllow
	return api.Handler(n.Queue, n.Blobs, o)
}

// tickEvery is the driver's period for clocked decisions (loss after a
// machine's allowance, give_up_at, start windows): the queue's own busy
// check-in period, so none is decided more than a period late.
const tickEvery = time.Second

// sweepEvery spaces retention passes. Files are kept 72 hours; freeing
// their bytes up to an hour late costs nothing.
const sweepEvery = time.Hour

// Run drives the queue until ctx ends: the tick loop, the retention sweep
// and checkpoint mirror beside it, and completion and health delivery.
func (n *QueueNode) Run(ctx context.Context) error {
	// The mirror has its own loop: a NAS write can block in the kernel for
	// as long as the mount hangs, and that must not stop retention. Its
	// error is buffered, and shutdown waits only for the other two.
	errs := make(chan error, 3)
	go func() { errs <- api.Deliver(ctx, n.Queue, n.cfg.Hook, n.cfg.NotifyAllow, n.cfg.Clock) }()
	go func() { errs <- n.sweep(ctx) }()
	go func() { errs <- n.mirror(ctx) }()
	clock := n.cfg.Clock
	for {
		select {
		case <-ctx.Done():
			return errors.Join(<-errs, <-errs)
		case err := <-errs:
			if ctx.Err() == nil && err != nil {
				return err
			}
		case <-clock.After(tickEvery):
			if err := n.Queue.Tick(ctx); err != nil && ctx.Err() == nil {
				return err
			}
		}
	}
}

// sweep runs the retention sweep outside the queue lock.
func (n *QueueNode) sweep(ctx context.Context) error {
	for next := n.cfg.Clock.After(0); ; {
		select {
		case <-ctx.Done():
			return nil
		case <-next:
			if err := files.Sweep(ctx, n.Queue, n.Blobs, n.cfg.Retention, n.cfg.Clock); err != nil && ctx.Err() == nil {
				return err
			}
			next = n.cfg.Clock.After(sweepEvery)
		}
	}
}

// mirror copies accepted checkpoints to the NAS after each committed job
// change, outside the queue lock. A mirror failure never stops the queue.
func (n *QueueNode) mirror(ctx context.Context) error {
	if n.cfg.NASRoot == "" {
		return nil
	}
	mirror := files.NewMirror(n.Blobs, n.cfg.NASRoot)
	v, err := n.Queue.View(ctx)
	if err != nil {
		return err
	}
	events, err := n.Queue.Events(ctx, v.Seq)
	if err != nil {
		return err
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case e, ok := <-events:
			if !ok {
				return nil
			}
			if e.Kind != "job" {
				continue
			}
			for drained := false; !drained; { // one pass for a burst of changes
				select {
				case _, ok = <-events:
					drained = !ok
				default:
					drained = true
				}
			}
			v, err := n.Queue.View(ctx)
			if err != nil && ctx.Err() == nil {
				return err
			}
			// The store is the authority and the NAS a second copy: a full
			// or read-only mount is reported, and the next job change retries.
			if err := mirror.Pass(ctx, v); err != nil && ctx.Err() == nil {
				log.Printf("queue: checkpoint mirror: %v", err)
			}
		}
	}
}

// Hidden is what attempts never read: what every installed role keeps (its
// config, credentials, joining file and identity, a co-installed queue's
// database), the operator's fleet secrets (MY-23), and every credential file
// an installed role names, wherever it lives: this worker's, a co-installed
// role's, and those an earlier install of either used (r6.77's fleet
// environment file, credentials, joining file, secret root and shared
// authority password). This worker's own state root stays theirs.
func Hidden(home string, n contract.NodeConfig) []string {
	root := filepath.Join(home, ".local", "share", "mycelium")
	hide := append([]string{root, filepath.Join(home, ".config", "myce"), n.Credentials, n.JoiningFile}, n.Hidden...)
	configs, _ := filepath.Glob(filepath.Join(root, "*", "config.json"))
	for _, path := range configs {
		var c struct { // v7's keys and r6.77's
			Credentials string   `json:"credentials"`
			JoiningFile string   `json:"joining_file"`
			Environment string   `json:"environment_file"`
			SecretRoot  string   `json:"secret_root"`
			SharedPass  string   `json:"shared_authority_password_file"`
			Hidden      []string `json:"hidden_credentials"`
		}
		if data, err := os.ReadFile(path); err == nil && json.Unmarshal(data, &c) == nil {
			hide = append(append(hide, c.Credentials, c.JoiningFile, c.Environment, c.SecretRoot, c.SharedPass), c.Hidden...)
		}
	}
	return slices.Compact(slices.Sorted(slices.Values(slices.DeleteFunc(hide, func(p string) bool { return p == "" }))))
}

// Close closes the queue database.
func (n *QueueNode) Close() error { return n.Queue.Close() }

// WorkerConfig is one machine's worker.
type WorkerConfig struct {
	Node     contract.NodeConfig
	API      contract.WorkerAPI
	Transfer contract.Transfer
	Prober   contract.Prober // probe.Local, or probe.Fake in myce dev
	Clock    contract.Clock
	Version  string
	Upgrade  func(ctx context.Context, t contract.ReleaseTarget) error
}

// RunWorker builds the runner, environments, file cache and sweep for one
// machine and runs its worker loop until ctx ends.
func RunWorker(ctx context.Context, cfg WorkerConfig) error {
	n := cfg.Node
	for _, dir := range []string{n.StateRoot, n.CacheRoot} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return err
		}
	}
	home, _ := os.UserHomeDir()
	runner := runtime.New(runtime.Config{StateRoot: n.StateRoot, Slice: n.Slice, Hide: Hidden(home, n)})
	sweeper := files.NewSweeper()
	stager := files.NewStager(filepath.Join(n.CacheRoot, "inputs"), n.NASRoot, cfg.Transfer, sweeper,
		files.WithHub("", filepath.Join(home, ".config", "myce", "secrets", "hf_token"), nil)) // r6.77's worker-local secret
	return worker.Run(ctx, worker.Config{
		Node: n, API: cfg.API, Runner: runner, Prober: cfg.Prober,
		Envs:     env.New(filepath.Join(n.CacheRoot, "environments"), sweeper, runner),
		Stager:   stager,
		Transfer: cfg.Transfer, Sweeper: sweeper, Collect: files.Collect,
		Publish: func(ref contract.AttemptRef, dir, session string) worker.Publisher {
			return files.NewPublisher(cfg.Transfer, cfg.API, n.Host, session, dir, ref)
		},
		Clock: cfg.Clock, Version: cfg.Version, Upgrade: cfg.Upgrade,
	})
}
