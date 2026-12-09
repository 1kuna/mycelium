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
	"sync"
	"time"

	"mycelium/v7/api"
	"mycelium/v7/author"
	"mycelium/v7/contract"
	"mycelium/v7/core"
	"mycelium/v7/env"
	"mycelium/v7/files"
	"mycelium/v7/learn"
	"mycelium/v7/plan"
	"mycelium/v7/probe"
	"mycelium/v7/runtime"
	"mycelium/v7/worker"
)

// The queue and worker assemblies. `myce queue`, `myce join` and `myce dev`
// all build from these, so a dev session runs exactly the pieces the fleet
// runs; only the clock, the inventory and the listener differ.

// QueueConfig is one queue node.
type QueueConfig struct {
	DB          string // the queue database
	FileStore   FileStoreConfig
	Clock       contract.Clock
	Retention   time.Duration // file retention, MY-47's 72 h by default; 0 keeps everything
	NASRoot     string        // accepted checkpoints are mirrored here, when set
	Hook        string        // health hook executable
	NotifyAllow []string      // receivers besides public HTTPS
	API         api.Options
}

// QueueNode is a running queue authority and its HTTP surface.
type QueueNode struct {
	Queue    *core.Queue
	Blobs    contract.Blobs
	Handler  http.Handler
	cfg      QueueConfig
	mirror   mirror // nil without a NAS root
	pressure <-chan struct{}
	migrate  *files.Store
}

// mirror is the checkpoint mirror as the node drives it (*files.Mirror).
type mirror interface {
	Run(ctx context.Context, q contract.Queue) error
	Alerts(now time.Time) []contract.Alert
}

// withHealth is the queue as status and health delivery read it: core's
// view plus the node's own alerts (the checkpoint mirror's).
type withHealth struct {
	*core.Queue
	mirror mirror
}

func (h withHealth) View(ctx context.Context) (contract.View, error) {
	v, err := h.Queue.View(ctx)
	if err == nil && h.mirror != nil {
		v.Alerts = append(v.Alerts, h.mirror.Alerts(v.At)...)
	}
	return v, err
}

func (n *QueueNode) health() contract.Queue { return withHealth{n.Queue, n.mirror} }

// NewQueue opens the queue database and its configured file store.
func NewQueue(cfg QueueConfig) (*QueueNode, error) {
	local := filepath.Dir(cfg.DB)
	if err := cfg.FileStore.validate(local); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(local, 0o700); err != nil {
		return nil, err
	}
	root := cfg.FileStore.Root
	if root == "" {
		root = local
	}
	var legacy string
	if cfg.FileStore.Migrate {
		legacy = local
	}
	n := &QueueNode{cfg: cfg}
	host := "queue"
	if cfg.API.Local != nil && cfg.API.Local.Host != "" {
		host = cfg.API.Local.Host
	}
	ctx := context.Background()
	// Placed bytes are indexed so an upload no job names is condemned too.
	// Reused bytes are named again, so retention keeps them for their sender.
	var serverSync func(context.Context) error
	if len(cfg.FileStore.ServerSync) > 0 {
		serverSync = cfg.FileStore.syncStore
	}
	blobs, err := files.OpenStore(root, cfg.FileStore.MinFreeBytes,
		files.WithStoreLocation(legacy, cfg.FileStore.Mount),
		files.WithDurableSync(serverSync),
		files.WithMigrationPause(func() bool { return fileMovePaused(cfg.DB) }),
		files.OnCapacityRefused(func(stage, remedy string, bytes uint64) {
			if err := n.Queue.RecordStoreRefusal(host, stage, remedy, bytes); err != nil {
				log.Printf("queue: could not record storage refusal: %v", err)
			}
		}), files.OnStored(func(ref contract.FileRef) {
			if n.Queue != nil {
				n.Queue.FileStored(ctx, ref)
			}
		}), files.OnReused(func(ctx context.Context, ref contract.FileRef) (bool, error) {
			return n.Queue.FileReused(ctx, ref)
		}))
	if err != nil {
		return nil, err
	}
	n.pressure = blobs.Pressure()
	var storeHost string
	var storeVolume func() string
	if cfg.API.Local != nil {
		storeHost = cfg.API.Local.Host
		if cfg.FileStore.Mount != "" {
			storeVolume = blobs.Volume
		} else if vol, err := probe.Volume(root); err == nil {
			storeVolume = func() string { return vol.ID }
		}
	}
	if cfg.FileStore.Migrate {
		n.migrate = blobs
	}
	q, err := core.Open(core.Config{
		DB: cfg.DB, Clock: cfg.Clock, Blobs: blobs,
		CheckInputs: files.CheckInputs(cfg.NASRoot),
		Planner:     plan.New(), Learn: learn.Build, Variants: env.Variants, Register: env.Register,
		LegacyFingerprint: author.LegacyFingerprint,
		FileRetention:     cfg.Retention,
		StoreHost:         storeHost, StoreVolume: storeVolume, StoreDemand: blobs.Demand,
	})
	if err != nil {
		return nil, err
	}
	n.Queue, n.Blobs = q, blobs
	if cfg.NASRoot != "" {
		n.mirror = files.NewMirror(blobs, cfg.NASRoot, cfg.Clock)
	}
	n.Handler = n.HandlerWith(cfg.API)
	return n, nil
}

// HandlerWith is the queue's HTTP surface with o's options, the advice
// functions and the notify allow-list filled in. The queue role uses it to
// add the install handlers, which need the open queue.
func (n *QueueNode) HandlerWith(o api.Options) http.Handler {
	o.Resolve, o.Portability, o.NotifyAllow = env.Resolve, env.Portability, n.cfg.NotifyAllow
	return api.Handler(n.health(), n.Blobs, o)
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
	// Shutdown joins delivery and the sweep, never the mirror: a NAS write
	// can block in the kernel for as long as the mount hangs. Each loop's
	// result has its own place, so no completion that races cancellation
	// can be taken for another's.
	failed := make(chan error, 3) // a loop that ended early; never blocks a sender
	var joined sync.WaitGroup
	var deliverErr, sweepErr error
	loop := func(dst *error, run func() error) {
		joined.Add(1)
		go func() {
			defer joined.Done()
			if *dst = run(); *dst != nil {
				failed <- *dst
			}
		}()
	}
	loop(&deliverErr, func() error { return api.Deliver(ctx, n.health(), n.cfg.Hook, n.cfg.NotifyAllow, n.cfg.Clock) })
	loop(&sweepErr, func() error { return n.sweep(ctx) })
	if n.migrate != nil {
		go n.moveFiles(ctx)
	}
	if n.mirror != nil {
		go func() {
			if err := n.mirror.Run(ctx, n.Queue); err != nil {
				failed <- err
			}
		}()
	}
	clock := n.cfg.Clock
	for {
		select {
		case <-ctx.Done():
			joined.Wait()
			return errors.Join(deliverErr, sweepErr)
		case err := <-failed:
			if ctx.Err() == nil {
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
			next = n.cfg.Clock.After(sweepEvery)
		case <-n.pressure:
		}
		if err := files.Sweep(ctx, n.Queue, n.Blobs, n.cfg.Retention, n.cfg.Clock); err != nil && ctx.Err() == nil {
			log.Printf("queue: file retention: %v", err)
		}
	}
}

// Check the pause on local storage, even if the share is offline.
func fileMovePaused(db string) bool {
	_, err := os.Stat(filepath.Join(filepath.Dir(db), "file-store.pause"))
	return !errors.Is(err, os.ErrNotExist)
}

// The migration has its own loop so a share interruption cannot hold queue
// work or the ordinary expiry pass.
func (n *QueueNode) moveFiles(ctx context.Context) {
	var total int64
	for ctx.Err() == nil {
		var reported int64
		var last files.Migration
		err := n.migrate.Migrate(ctx, nil, func(p files.Migration) {
			last = p
			if p.Bytes-reported >= 1<<30 {
				reported = p.Bytes
				log.Printf("queue: file-store migration verified and unlinked %d content bytes total", total+p.Bytes)
			}
		})
		total += last.Bytes
		if last.Files > 0 {
			log.Printf("queue: file-store migration moved %d entries, %d content bytes this pass, %d total", last.Files, last.Bytes, total)
		}
		if err != nil && ctx.Err() == nil {
			log.Printf("queue: file-store migration paused on error: %v", err)
		}
		// Recovery from a share outage or a pressure hold does not need
		// another deploy. Waiting a minute avoids hammering an absent mount.
		select {
		case <-ctx.Done():
			return
		case <-n.cfg.Clock.After(time.Minute):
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
	Runner   contract.Runner // optional platform assembly around the native runtime
	Clock    contract.Clock
	Version  string
	Bound    func()
	DiskTrim <-chan os.Signal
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
	runner := cfg.Runner
	if runner == nil {
		runner = runtime.New(runtime.Config{StateRoot: n.StateRoot, Slice: n.Slice, Hide: Hidden(home, n)})
	}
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
		Clock: cfg.Clock, Version: cfg.Version, Upgrade: cfg.Upgrade, Bound: cfg.Bound, DiskTrim: cfg.DiskTrim,
	})
}
